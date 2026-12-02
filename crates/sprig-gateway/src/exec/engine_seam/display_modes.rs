//! `SHOW CREATE TABLE` and `SHOW CREATE VIEW` under the `sql_mode` flags
//! that change how the servers print them (SE1178), observed black-box on
//! mysql:8.4 and mariadb:11.8:
//!
//! | Flag | Both ports, or the port named |
//! |---|---|
//! | `ANSI_QUOTES` | identifiers in `"` (MySQL leaves a generated column's expression in backticks) |
//! | `ANSI` (the combination's own name) | no key options; no table options; MariaDB also no `AUTO_INCREMENT`; MySQL's view without `ALGORITHM`, `DEFINER` and `SQL SECURITY` |
//! | `NO_KEY_OPTIONS` (3307) | no key options (`USING`, `COMMENT`, `KEY_BLOCK_SIZE`) |
//! | `NO_TABLE_OPTIONS` (3307) | nothing after the column list's `)` |
//! | `NO_FIELD_OPTIONS` (3307) | no `AUTO_INCREMENT`, no `ON UPDATE` |
//!
//! MariaDB's `POSTGRESQL`, `DB2` and `MSSQL` set the three `NO_*_OPTIONS`
//! members, so they print as those do. The text is edited after the
//! port's own spelling (the result mapper's), as the client gets it.

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::ColumnDef;
use sprig_proto_mysql::packets::OkPacket;

use crate::pipeline::{EndOfRows, ResultSink, RowFormat, RowValues, Wire};

/// What a `SHOW CREATE` text loses or changes under the session's
/// `sql_mode`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)] // one switch per flag's effect
pub(super) struct Display {
    quotes: bool,
    key_options: bool,
    table_options: bool,
    auto_increment: bool,
    on_update: bool,
    view_header: bool,
    mysql: bool,
}

impl Display {
    /// From the session's `sql_mode` value (members and combination names,
    /// as either port keeps them); `None` when nothing changes.
    pub(super) fn of(mode: &str, mysql: bool) -> Option<Self> {
        let has = |f: &str| mode.split(',').any(|x| x.trim().eq_ignore_ascii_case(f));
        let ansi = has("ANSI");
        let field = !mysql && has("NO_FIELD_OPTIONS");
        let d = Self {
            quotes: has("ANSI_QUOTES"),
            key_options: ansi || (!mysql && has("NO_KEY_OPTIONS")),
            table_options: ansi || (!mysql && has("NO_TABLE_OPTIONS")),
            auto_increment: field || (!mysql && ansi),
            on_update: field,
            view_header: mysql && ansi,
            mysql,
        };
        (d != Self {
            mysql,
            ..Self::default()
        })
        .then_some(d)
    }

    /// `text` (a `SHOW CREATE TABLE` or `SHOW CREATE VIEW` text) as the
    /// server prints it under these flags.
    pub(super) fn apply(self, text: &str) -> String {
        if text.starts_with("CREATE TABLE") || text.starts_with("CREATE TEMPORARY TABLE") {
            self.table(text)
        } else {
            self.view(text)
        }
    }

    fn table(self, text: &str) -> String {
        let lines: Vec<&str> = text.split('\n').collect();
        let n = lines.len();
        let mut out = Vec::with_capacity(n);
        for (i, line) in lines.iter().enumerate() {
            let mut l = (*line).to_owned();
            let last = i + 1 == n && i > 0 && l.starts_with(')');
            if last && self.table_options {
                ")".clone_into(&mut l);
            }
            let key = [
                "  PRIMARY KEY",
                "  UNIQUE KEY",
                "  KEY ",
                "  FULLTEXT KEY",
                "  SPATIAL KEY",
            ]
            .iter()
            .any(|p| l.starts_with(p));
            if key && self.key_options {
                l = key_without_options(&l);
            }
            let column = l.starts_with("  `") || l.starts_with("  \"");
            if column && self.auto_increment {
                l = remove_word(&l, " AUTO_INCREMENT");
            }
            if column && self.on_update {
                l = remove_on_update(&l);
            }
            if self.quotes {
                l = if column && self.mysql {
                    match l.find(" GENERATED ALWAYS AS (") {
                        Some(g) => format!("{}{}", requote(&l[..g]), &l[g..]),
                        None => requote(&l),
                    }
                } else {
                    requote(&l)
                };
            }
            out.push(l);
        }
        out.join("\n")
    }

    fn view(self, text: &str) -> String {
        let mut t = text.to_owned();
        if self.view_header
            && let Some(v) = t.find(" VIEW ")
        {
            t = format!("CREATE{}", &t[v..]);
        }
        if self.quotes { requote(&t) } else { t }
    }
}

/// A key line without what follows its column list (`USING ...`,
/// `COMMENT '...'`, `KEY_BLOCK_SIZE=n`), its trailing comma kept.
fn key_without_options(line: &str) -> String {
    let comma = line.ends_with(',');
    let b = line.as_bytes();
    let Some(open) = line.find(" (") else {
        return line.to_owned();
    };
    let mut depth = 0i32;
    let mut q: Option<u8> = None;
    for (i, &c) in b.iter().enumerate().skip(open + 1) {
        match (q, c) {
            (Some(x), _) if c == x => q = None,
            (None, b'`' | b'"' | b'\'') => q = Some(c),
            (None, b'(') => depth += 1,
            (None, b')') => {
                depth -= 1;
                if depth == 0 {
                    let mut s = line[..=i].to_owned();
                    if comma {
                        s.push(',');
                    }
                    return s;
                }
            }
            _ => {}
        }
    }
    line.to_owned()
}

/// `line` without the word `w` (with its space) outside quotes.
fn remove_word(line: &str, w: &str) -> String {
    match find_outside_quotes(line, w) {
        Some(i)
            if line[i + w.len()..]
                .chars()
                .next()
                .is_none_or(|c| c == ' ' || c == ',') =>
        {
            format!("{}{}", &line[..i], &line[i + w.len()..])
        }
        _ => line.to_owned(),
    }
}

/// `line` without ` ON UPDATE <function>[(<n>)]`.
fn remove_on_update(line: &str) -> String {
    let Some(i) = find_outside_quotes(line, " ON UPDATE ") else {
        return line.to_owned();
    };
    let rest = &line[i + " ON UPDATE ".len()..];
    let mut end = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(rest.len());
    if rest[end..].starts_with('(')
        && let Some(close) = rest[end..].find(')')
    {
        end += close + 1;
    }
    format!("{}{}", &line[..i], &rest[end..])
}

#[allow(clippy::many_single_char_names)] // bytes, indexes, characters
fn find_outside_quotes(s: &str, pat: &str) -> Option<usize> {
    let b = s.as_bytes();
    let mut q: Option<u8> = None;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match q {
            Some(x) if c == x => q = None,
            None if matches!(c, b'`' | b'"' | b'\'') => q = Some(c),
            None if s[i..].starts_with(pat) => return Some(i),
            _ => {}
        }
        i += 1;
    }
    None
}

/// Backtick-quoted identifiers as `"x"` (a `"` inside doubled, a doubled
/// backtick one); strings left as they are.
#[allow(clippy::many_single_char_names)] // bytes, indexes, characters
fn requote(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'\'' => {
                // A string: to its closing quote (`''` and `\'` inside).
                let start = i;
                i += 1;
                while i < b.len() {
                    if b[i] == b'\\' {
                        i += 2;
                        continue;
                    }
                    if b[i] == b'\'' {
                        if b.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                let end = (i + 1).min(b.len());
                out.push_str(&s[start..end]);
                i = end;
            }
            b'`' => {
                out.push('"');
                i += 1;
                while i < b.len() {
                    if b[i] == b'`' {
                        if b.get(i + 1) == Some(&b'`') {
                            out.push('`');
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    let ch = s[i..].chars().next().unwrap_or('?');
                    if ch == '"' {
                        out.push('"');
                    }
                    out.push(ch);
                    i += ch.len_utf8();
                }
                out.push('"');
                i += 1;
            }
            _ => {
                let ch = s[i..].chars().next().unwrap_or('?');
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    out
}

/// A sink that applies [`Display`] to the `Create Table` / `Create View`
/// column (the second) of the rows on their way to `inner`.
pub(super) struct DisplayEdit<'a> {
    pub inner: &'a mut dyn ResultSink,
    pub display: Display,
    pub columns: usize,
}

impl DisplayEdit<'_> {
    async fn send(&mut self, mut row: Vec<Option<Vec<u8>>>) -> Result<()> {
        if let Some(Some(v)) = row.get_mut(1)
            && let Ok(t) = std::str::from_utf8(v)
        {
            *v = self.display.apply(t).into_bytes();
        }
        let vals: Vec<Option<&[u8]>> = row.iter().map(|v| v.as_deref()).collect();
        self.inner.row(RowValues::Text(&vals)).await
    }
}

#[async_trait]
impl ResultSink for DisplayEdit<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.columns = columns.len();
        self.inner.begin_rows(columns, format).await
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        match values {
            RowValues::Text(v) => {
                let row = v.iter().map(|x| x.map(<[u8]>::to_vec)).collect();
                self.send(row).await
            }
            b @ RowValues::Binary(_) => self.inner.row(b).await,
        }
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        let row = sprig_proto_mysql::resultset::decode_text_row(&payload, self.columns)
            .map_err(|e| SprigError::internal(format!("SHOW CREATE row: {e}")))?
            .into_iter()
            .map(|x| x.map(<[u8]>::to_vec))
            .collect();
        self.send(row).await
    }

    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.inner.end_rows(end).await
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.inner.ok(ok).await
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.inner.error(err).await
    }

    async fn column_list(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.inner.column_list(columns, end).await
    }

    async fn local_infile_request(&mut self, file_name: &[u8]) -> Result<()> {
        self.inner.local_infile_request(file_name).await
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        self.inner.local_infile_read().await
    }

    async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }

    fn finished(&self) -> bool {
        self.inner.finished()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: &str = "CREATE TABLE `r` (\n  `id` int(11) NOT NULL AUTO_INCREMENT COMMENT 'pk',\n  `u` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),\n  `g` int(11) GENERATED ALWAYS AS (`id` + 1) VIRTUAL,\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `us` (`s`) COMMENT 'uk',\n  KEY `ku` (`u`) KEY_BLOCK_SIZE=8,\n  FULLTEXT KEY `ft` (`s`)\n) ENGINE=InnoDB AUTO_INCREMENT=5 DEFAULT CHARSET=utf8mb4 COMMENT='tc'";

    /// mariadb:11.8's `SHOW CREATE TABLE` of the same table under each flag.
    #[test]
    fn mariadb_flags_print_as_the_server_does() {
        let d = |m: &str| Display::of(m, false).unwrap().apply(T);
        assert_eq!(
            d("NO_TABLE_OPTIONS"),
            T.split("\n) ENGINE").next().unwrap().to_owned() + "\n)"
        );
        let k = d("NO_KEY_OPTIONS");
        assert!(
            k.contains("  UNIQUE KEY `us` (`s`),\n  KEY `ku` (`u`),\n"),
            "{k}"
        );
        assert!(k.contains("COMMENT 'pk'") && k.ends_with("COMMENT='tc'"));
        let f = d("NO_FIELD_OPTIONS");
        assert!(f.contains("`id` int(11) NOT NULL COMMENT 'pk',"), "{f}");
        assert!(f.contains("DEFAULT current_timestamp(),\n"), "{f}");
        let a = d("REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ANSI");
        assert!(a.contains("\"id\" int(11) NOT NULL COMMENT 'pk',"), "{a}");
        assert!(a.contains("ON UPDATE current_timestamp()"), "{a}");
        assert!(a.contains("GENERATED ALWAYS AS (\"id\" + 1)"), "{a}");
        assert!(a.ends_with("FULLTEXT KEY \"ft\" (\"s\")\n)"), "{a}");
        assert_eq!(Display::of("STRICT_TRANS_TABLES", false), None);
    }

    /// mysql:8.4: `ANSI` drops key and table options; quotes stay
    /// backticks in a generated column's expression.
    #[test]
    fn mysql_ansi_prints_as_the_server_does() {
        let a = Display::of(
            "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI",
            true,
        )
        .unwrap()
        .apply(T);
        assert!(
            a.contains("\"id\" int(11) NOT NULL AUTO_INCREMENT COMMENT 'pk',"),
            "{a}"
        );
        assert!(
            a.contains("\"g\" int(11) GENERATED ALWAYS AS (`id` + 1) VIRTUAL,"),
            "{a}"
        );
        assert!(a.ends_with("\n)"), "{a}");
        let v = Display::of("ANSI_QUOTES,ANSI", true).unwrap().apply(
            "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `t`.`vq` AS select `t`.`r`.`id` AS `x y` from `t`.`r`",
        );
        assert_eq!(
            v,
            "CREATE VIEW \"t\".\"vq\" AS select \"t\".\"r\".\"id\" AS \"x y\" from \"t\".\"r\""
        );
        assert_eq!(requote("`a\"b` 'x`y' `c``d`"), "\"a\"\"b\" 'x`y' \"c`d\"");
    }
}
