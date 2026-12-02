//! Executable comments: `/*!NNNNN ... */` and MariaDB's `/*M!NNNNNN ... */`
//! per persona.
//!
//! The rules:
//!
//! | Marker | MySQL 8.4 persona | MariaDB persona and backend |
//! |---|---|---|
//! | `/*! body */` | runs | runs |
//! | `/*!NNNNN body */` | runs when `NNNNN` ≤ version | runs when `NNNNN` ≤ version, except 50700–99999 (MySQL-only) |
//! | `/*M! body */`, `/*M!NNNNNN body */` | plain comment | runs when `NNNNNN` ≤ version |
//!
//! The version is five or six digits right after the `!`; fewer digits are
//! part of the body.
//!
//! The gateway forwards the client's text, so a comment the persona skips
//! but MariaDB would run is a hole: the gateway never looked inside it for
//! names. [`neutralize_edits`] finds such comments and turns each into a
//! plain comment by blanking its `!`. A comment the persona runs and the
//! backend skips is left alone here: the gateway did rewrite its body, and
//! whether MariaDB should run it is the translator's business.

use sprig_proto_mysql::packets::Persona;

use super::{Token, TokenKind};

/// A parsed executable-comment opening marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecMarker {
    /// `/*M!`: MariaDB only.
    pub mariadb_only: bool,
    /// The version gate, if digits follow the `!`.
    pub version: Option<u32>,
    /// Length of the marker in bytes, `/*!` plus `M` and the digits.
    pub len: usize,
}

impl ExecMarker {
    /// Parses the marker at the start of `text`, which must begin with
    /// `/*!` or `/*M!`.
    #[must_use]
    pub fn parse(text: &[u8]) -> Option<Self> {
        let (mariadb_only, at) = if text.starts_with(b"/*!") {
            (false, 3)
        } else if text.starts_with(b"/*M!") {
            (true, 4)
        } else {
            return None;
        };
        let ndig = text[at..]
            .iter()
            .take(6)
            .take_while(|c| c.is_ascii_digit())
            .count();
        let (version, len) = if ndig >= 5 {
            let v = text[at..at + ndig]
                .iter()
                .fold(0u32, |acc, d| acc * 10 + u32::from(d - b'0'));
            (Some(v), at + ndig)
        } else {
            (None, at)
        };
        Some(Self {
            mariadb_only,
            version,
            len,
        })
    }

    /// Whether the body runs on `persona` at `version`.
    #[must_use]
    pub fn runs_on(&self, persona: Persona, version: u32) -> bool {
        match persona {
            Persona::MySql84 => !self.mariadb_only && self.version.is_none_or(|v| v <= version),
            Persona::MariaDb => self.runs_on_mariadb(version),
        }
    }

    /// MariaDB's rule, which also decides what the backend runs.
    #[must_use]
    pub fn runs_on_mariadb(&self, version: u32) -> bool {
        match self.version {
            None => true,
            Some(v) if self.mariadb_only => v <= version,
            Some(v) => v <= version && !(50700..=99999).contains(&v),
        }
    }
}

/// The byte offsets of `!` characters to blank so the backend, a MariaDB
/// server at `backend_version`, skips every executable comment the persona
/// skipped. Each offset is replaced by a space.
#[must_use]
pub fn neutralize_edits(src: &[u8], tokens: &[Token], backend_version: u32) -> Vec<usize> {
    tokens
        .iter()
        .filter(|t| t.kind == TokenKind::InactiveExec)
        .filter_map(|t| {
            let text = t.bytes(src);
            let m = ExecMarker::parse(text)?;
            m.runs_on_mariadb(backend_version)
                .then(|| t.start as usize + if m.mariadb_only { 3 } else { 2 })
        })
        .collect()
}

/// A MySQL-only executable comment's body MariaDB understands, spelled
/// MariaDB's way (the core of the DDL rules):
/// `mysqldump` and `SHOW CREATE TABLE` on MySQL 8.4 write
/// `/*!80000 INVISIBLE */` after an invisible index (MariaDB's `IGNORED`),
/// `/*!80023 INVISIBLE */` after an invisible column (the same word on
/// MariaDB) and `/*!80003 SRID n */` after a spatial column. The last
/// becomes the plain `SRID n`: MariaDB takes its `REF_SYSTEM_ID=n` only right
/// after the type, and the comment usually follows `NOT NULL`, so
/// [`crate::compat::rewrite_srid_attribute`] (the next step of
/// `mysql_text_rewrites`) moves it there.
fn mariadb_body(version: u32, words: &[&[u8]]) -> Option<String> {
    let up: Vec<String> = words
        .iter()
        .map(|w| String::from_utf8_lossy(w).to_ascii_uppercase())
        .collect();
    match (version, up.as_slice()) {
        (80000..=80022, [w]) if w == "INVISIBLE" => Some("IGNORED".to_owned()),
        (80023.., [w]) if w == "INVISIBLE" => Some("INVISIBLE".to_owned()),
        (80003.., [srid, n]) if srid == "SRID" && n.bytes().all(|b| b.is_ascii_digit()) => {
            Some(format!("SRID {n}"))
        }
        _ => None,
    }
}

/// On the MySQL persona: rewrites each executable comment the persona runs but
/// MariaDB (at `backend_version`) would skip, when its body is one MariaDB
/// understands with the same meaning (see [`mariadb_body`]); the comment
/// becomes that text, so the backend applies it. Other such comments stay, and
/// MariaDB skips them, as before: other translator rules cover the rest
/// (`DEFAULT ENCRYPTION`, `SET` of MySQL-only variables). `None` when nothing
/// changes.
#[must_use]
pub fn expand_for_mariadb(src: &[u8], tokens: &[Token], backend_version: u32) -> Option<Vec<u8>> {
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        let t = tokens[i];
        if t.kind != TokenKind::ExecOpen {
            i += 1;
            continue;
        }
        let Some(close) = tokens[i + 1..]
            .iter()
            .position(|t| t.kind == TokenKind::ExecClose)
            .map(|p| i + 1 + p)
        else {
            break;
        };
        if let Some(m) = ExecMarker::parse(t.bytes(src))
            && let Some(v) = m.version
            && !m.mariadb_only
            && !m.runs_on_mariadb(backend_version)
        {
            let words: Vec<&[u8]> = tokens[i + 1..close]
                .iter()
                .filter(|t| !t.kind.is_trivia())
                .map(|t| t.bytes(src))
                .collect();
            let plain = tokens[i + 1..close]
                .iter()
                .filter(|t| !t.kind.is_trivia())
                .all(|t| matches!(t.kind, TokenKind::Word | TokenKind::Number));
            if plain && let Some(body) = mariadb_body(v, &words) {
                edits.push((t.start as usize, tokens[close].end as usize, body));
            }
        }
        i = close + 1;
    }
    if edits.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(src.len());
    let mut at = 0;
    for (start, end, body) in edits {
        out.extend_from_slice(&src[at..start]);
        out.extend_from_slice(body.as_bytes());
        at = end;
    }
    out.extend_from_slice(&src[at..]);
    Some(out)
}

/// [`expand_for_mariadb`] on statement text, lexed with `opts`; only the
/// MySQL persona expands. `None` when nothing changes.
#[must_use]
pub fn expand_text_for_mariadb(
    src: &[u8],
    opts: &super::LexOptions,
    backend_version: u32,
) -> Option<Vec<u8>> {
    if opts.persona != Persona::MySql84 || !src.windows(3).any(|w| w == b"/*!") {
        return None;
    }
    let tokens = super::lex(src, opts).ok()?;
    expand_for_mariadb(src, &tokens, backend_version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_only_bodies_mariadb_understands_are_expanded() {
        let opts = crate::lex::LexOptions::mysql84();
        let run = |s: &str| {
            let toks = crate::lex::lex(s.as_bytes(), &opts).unwrap();
            expand_for_mariadb(s.as_bytes(), &toks, 999_999).map(|v| String::from_utf8(v).unwrap())
        };
        assert_eq!(
            run("CREATE TABLE t (a int /*!80023 INVISIBLE */, KEY k (a) /*!80000 INVISIBLE */)")
                .as_deref(),
            Some("CREATE TABLE t (a int INVISIBLE, KEY k (a) IGNORED)")
        );
        assert_eq!(
            run("CREATE TABLE g (p point NOT NULL /*!80003 SRID 4326 */)").as_deref(),
            Some("CREATE TABLE g (p point NOT NULL SRID 4326)")
        );
        // Bodies MariaDB lacks stay comments (MariaDB skips them).
        assert_eq!(
            run("CREATE DATABASE d /*!80016 DEFAULT ENCRYPTION='N' */"),
            None
        );
        assert_eq!(
            run("/*!80000 SET SESSION information_schema_stats_expiry=0 */"),
            None
        );
        // Comments MariaDB runs anyway are left alone.
        assert_eq!(run("/*!40101 SET NAMES utf8mb4 */"), None);
        // Above the persona's version: a comment for both.
        assert_eq!(run("CREATE TABLE t (a int /*!90000 INVISIBLE */)"), None);
    }

    fn m(s: &str) -> ExecMarker {
        ExecMarker::parse(s.as_bytes()).unwrap()
    }

    #[test]
    fn markers_parse() {
        assert_eq!(m("/*!50001 x*/").version, Some(50001));
        assert_eq!(m("/*!50001 x*/").len, 8);
        assert_eq!(m("/*!100100 x*/").version, Some(100_100));
        assert_eq!(m("/*!1001001 x*/").version, Some(100_100));
        assert_eq!(m("/*!12 x*/").version, None);
        assert_eq!(m("/*!12 x*/").len, 3);
        assert!(m("/*M!100100 x*/").mariadb_only);
        assert_eq!(m("/*M! x*/").version, None);
        assert!(ExecMarker::parse(b"/* x */").is_none());
    }

    #[test]
    fn version_gates_follow_each_persona() {
        let my = Persona::MySql84;
        let ma = Persona::MariaDb;
        assert!(m("/*! x*/").runs_on(my, 80406));
        assert!(m("/*!50001 x*/").runs_on(my, 80406));
        assert!(m("/*!80016 x*/").runs_on(my, 80406));
        assert!(!m("/*!80500 x*/").runs_on(my, 80406));
        assert!(!m("/*M!100100 x*/").runs_on(my, 80406));
        assert!(!m("/*M! x*/").runs_on(my, 80406));
        assert!(m("/*!50001 x*/").runs_on(ma, 110_803));
        assert!(!m("/*!50700 x*/").runs_on(ma, 110_803));
        assert!(!m("/*!80016 x*/").runs_on(ma, 110_803));
        assert!(m("/*!100100 x*/").runs_on(ma, 110_803));
        assert!(m("/*M!100100 x*/").runs_on(ma, 110_803));
        assert!(!m("/*M!120000 x*/").runs_on(ma, 110_803));
        assert!(m("/*M! x*/").runs_on(ma, 110_803));
    }
}

/// The statement as the session read it, spelled as default-mode SQL (no
/// `sql_mode` but the persona's version), so that a parser that runs every
/// `/*! ... */` body and always takes `\` as an escape (the engine's,
/// sqlparser) reads exactly that: each executable comment the session
/// skips becomes spaces, the markers of each one it runs become spaces
/// (their bodies are plain text: the names in them were checked), under
/// `ANSI_QUOTES` a `"x"` identifier becomes `` `x` ``, and under
/// `NO_BACKSLASH_ESCAPES` each `\` in a string becomes `\\` (the same
/// value under the default rule). Every engine reader of the result reads
/// it with the default rule, and a definition stored from it (a view's,
/// routine's or trigger's body, a default) is default-mode text.
///
/// # Errors
/// [`EngineTextError::Unterminated`] for a statement with an unterminated
/// token, which no reading agrees on.
pub fn engine_text(src: &[u8], opts: &super::LexOptions) -> Result<Vec<u8>, EngineTextError> {
    engine_text_with(src, opts, EngineModes::default())
}

/// The `sql_mode` flags besides the lexer's that change how the engine
/// reads a statement (SE1176).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineModes {
    /// `PIPES_AS_CONCAT`: `||` is `CONCAT()`.
    pub pipes_as_concat: bool,
    /// `REAL_AS_FLOAT`: the type `REAL` is `FLOAT`.
    pub real_as_float: bool,
}

impl EngineModes {
    /// The flags `sql_mode` value `mode` sets (its member names: both ports
    /// list a combination mode's members).
    #[must_use]
    pub fn of(mode: &str) -> Self {
        let has = |f: &str| mode.split(',').any(|x| x.trim().eq_ignore_ascii_case(f));
        Self {
            pipes_as_concat: has("PIPES_AS_CONCAT"),
            real_as_float: has("REAL_AS_FLOAT"),
        }
    }
}

/// [`engine_text`] under `modes`: with `PIPES_AS_CONCAT` each `||` is
/// spelled `|/`, which the engine's dialect reads as `CONCAT()` at that
/// mode's precedence (`sprig_plan::dialect`); without it `||` stays, the
/// engine's `OR`. A `|` the client wrote right before a `/` gets a space
/// after it either way, so no text reads as that spelling. With
/// `REAL_AS_FLOAT` the reserved word `REAL` (a type, never a name unless
/// quoted or after a `.`) is written `FLOAT`.
///
/// # Errors
/// As [`engine_text`].
pub fn engine_text_with(
    src: &[u8],
    opts: &super::LexOptions,
    modes: EngineModes,
) -> Result<Vec<u8>, EngineTextError> {
    let pipes_as_concat = modes.pipes_as_concat;
    // `REAL_AS_FLOAT` changes a definition's types; elsewhere (MySQL's
    // `CAST(x AS REAL)`) it is refused.
    let ddl = {
        let tk = super::lex(src, opts).map_err(|_| EngineTextError::Unterminated)?;
        tk.iter().find(|t| !t.kind.is_trivia()).is_some_and(|t| {
            let w = t.bytes(src);
            w.eq_ignore_ascii_case(b"CREATE") || w.eq_ignore_ascii_case(b"ALTER")
        })
    };
    let tokens = super::lex(src, opts).map_err(|_| EngineTextError::Unterminated)?;
    // An unterminated token anywhere is the servers' syntax error, before
    // any backslash a string ahead of it holds.
    if tokens.iter().any(|t| t.kind == TokenKind::Unterminated) {
        return Err(EngineTextError::Unterminated);
    }
    let mut out = Vec::with_capacity(src.len() + 8);
    let mut prev: Option<&[u8]> = None;
    for t in &tokens {
        let b = t.bytes(src);
        let after_dot = prev == Some(b".");
        if !t.kind.is_trivia() {
            prev = Some(b);
        }
        match t.kind {
            TokenKind::InactiveExec | TokenKind::ExecOpen | TokenKind::ExecClose => {
                out.extend(std::iter::repeat_n(b' ', b.len()));
            }
            TokenKind::Word
                if modes.real_as_float && !after_dot && b.eq_ignore_ascii_case(b"REAL") =>
            {
                if !ddl {
                    return Err(EngineTextError::RealOutsideDdl);
                }
                out.extend_from_slice(b"FLOAT");
            }
            TokenKind::String | TokenKind::NationalString
                if opts.no_backslash_escapes && b.contains(&b'\\') =>
            {
                for &c in b {
                    if c == b'\\' {
                        out.push(b'\\');
                    }
                    out.push(c);
                }
            }
            TokenKind::Op if b == b"||" && pipes_as_concat => out.extend_from_slice(b"|/"),
            TokenKind::Op if b == b"|" && src.get(t.end as usize) == Some(&b'/') => {
                out.extend_from_slice(b"| ");
            }
            TokenKind::QuotedIdent if b.first() == Some(&b'"') => {
                // `"a""b"` is the identifier a"b: `` `a"b` ``.
                let inner = &b[1..b.len().saturating_sub(1)];
                out.push(b'`');
                let mut i = 0;
                while i < inner.len() {
                    match inner[i] {
                        b'"' if inner.get(i + 1) == Some(&b'"') => {
                            out.push(b'"');
                            i += 1;
                        }
                        b'`' => out.extend_from_slice(b"``"),
                        c => out.push(c),
                    }
                    i += 1;
                }
                out.push(b'`');
            }
            _ => out.extend_from_slice(b),
        }
    }
    Ok(out)
}

/// `src`, written for a session reading with `from` (a stored routine's or
/// trigger's `sql_mode`), spelled for one reading with `to` (the session
/// that runs it): each string re-written with the same value under `to`'s
/// backslash rule, and under `from`'s `ANSI_QUOTES` each `"x"` identifier
/// as `` `x` ``. `None` when nothing needs re-spelling (the same rules),
/// or the text can't be read (an unterminated token, a string that isn't
/// UTF-8): the text then runs as written.
#[must_use]
pub fn respell(src: &[u8], from: &super::LexOptions, to: &super::LexOptions) -> Option<Vec<u8>> {
    if from.no_backslash_escapes == to.no_backslash_escapes && from.ansi_quotes == to.ansi_quotes {
        return None;
    }
    let tokens = super::lex(src, from).ok()?;
    let mut out = Vec::with_capacity(src.len() + 8);
    for t in &tokens {
        let b = t.bytes(src);
        match t.kind {
            TokenKind::Unterminated => return None,
            TokenKind::String | TokenKind::NationalString => {
                let (prefix, quoted) = if t.kind == TokenKind::NationalString {
                    b.split_at(1)
                } else {
                    (&b[..0], b)
                };
                let v = super::string_value(quoted, from.no_backslash_escapes)?;
                let v = std::str::from_utf8(&v).ok()?;
                out.extend_from_slice(prefix);
                out.extend_from_slice(
                    crate::names::rewrite::sql_string(v, to.no_backslash_escapes).as_bytes(),
                );
            }
            TokenKind::QuotedIdent if b.first() == Some(&b'"') => {
                let inner = &b[1..b.len().saturating_sub(1)];
                out.push(b'`');
                let mut i = 0;
                while i < inner.len() {
                    match inner[i] {
                        b'"' if inner.get(i + 1) == Some(&b'"') => {
                            out.push(b'"');
                            i += 1;
                        }
                        b'`' => out.extend_from_slice(b"``"),
                        c => out.push(c),
                    }
                    i += 1;
                }
                out.push(b'`');
            }
            _ => out.extend_from_slice(b),
        }
    }
    Some(out)
}

/// Why [`engine_text`] gives no text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineTextError {
    /// An unterminated string, identifier or comment.
    Unterminated,
    /// `REAL` outside a definition under `REAL_AS_FLOAT` (`CAST(x AS
    /// REAL)`): the engine would name its column after the spelling it
    /// reads, so it is refused (SE1176).
    RealOutsideDdl,
}

/// A cut of an engine text (a select item's name) with `PIPES_AS_CONCAT`'s
/// `|/` spelled back as the client wrote it, `||` ([`engine_text_with`]
/// writes a `|` the client put right before a `/` with a space, so `|/`
/// is only ever that spelling).
#[must_use]
pub fn client_pipes(cut: &str) -> String {
    if !cut.contains("|/") {
        return cut.to_owned();
    }
    let src = cut.as_bytes();
    let Ok(tokens) = super::lex(src, &super::LexOptions::mysql84()) else {
        return cut.to_owned();
    };
    let mut out = Vec::with_capacity(src.len());
    let mut skip = false;
    for (i, t) in tokens.iter().enumerate() {
        let b = t.bytes(src);
        if skip {
            skip = false;
            continue;
        }
        if t.kind == TokenKind::Op
            && b == b"|"
            && tokens
                .get(i + 1)
                .is_some_and(|n| n.start == t.end && n.bytes(src) == b"/")
        {
            out.extend_from_slice(b"||");
            skip = true;
            continue;
        }
        out.extend_from_slice(b);
    }
    String::from_utf8(out).unwrap_or_else(|_| cut.to_owned())
}

#[cfg(test)]
mod engine_text_tests {
    use super::super::LexOptions;
    use super::engine_text;

    /// The engine's text with its whitespace runs made single spaces.
    fn et(s: &str, o: LexOptions) -> String {
        let t = String::from_utf8(engine_text(s.as_bytes(), &o).expect("terminated")).unwrap();
        t.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn pipes_as_concat_is_spelled_for_the_engine() {
        let o = LexOptions::mysql84();
        let t = |s: &str, p: bool| {
            let m = super::EngineModes {
                pipes_as_concat: p,
                real_as_float: false,
            };
            String::from_utf8(super::engine_text_with(s.as_bytes(), &o, m).unwrap()).unwrap()
        };
        assert_eq!(t("SELECT 'a'||'b', '||'", true), "SELECT 'a'|/'b', '||'");
        assert_eq!(t("SELECT 'a'||'b', '||'", false), "SELECT 'a'||'b', '||'");
        assert_eq!(t("SELECT 5|/2", false), "SELECT 5| /2");
        assert_eq!(t("SELECT a /* || */ || b", true), "SELECT a /* || */ |/ b");
        let m =
            super::EngineModes::of("REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ANSI");
        assert!(m.pipes_as_concat && m.real_as_float);
        assert_eq!(
            super::EngineModes::of("STRICT_TRANS_TABLES"),
            super::EngineModes::default()
        );
        let r = String::from_utf8(
            super::engine_text_with(
                b"CREATE TABLE t (a REAL, b real(10,2), `real` INT, c INT, d INT AS (t.real)) /* REAL */",
                &o,
                m,
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            r,
            "CREATE TABLE t (a FLOAT, b FLOAT(10,2), `real` INT, c INT, d INT AS (t.real)) /* REAL */"
        );
        assert_eq!(
            super::engine_text_with(b"SELECT CAST(1 AS REAL), t.real", &o, m),
            Err(super::EngineTextError::RealOutsideDdl)
        );
        assert!(super::engine_text_with(b"SELECT t.real", &o, m).is_ok());
        assert_eq!(
            super::client_pipes("'a' |/ 'b' = '|/'"),
            "'a' || 'b' = '|/'"
        );
        assert_eq!(super::client_pipes("5| /2"), "5| /2");
    }

    #[test]
    fn skipped_comments_go_and_run_ones_open() {
        let maria = LexOptions::mariadb();
        // MySQL-only versions: MariaDB skips them, so the engine must too.
        let s = "UPDATE t SET a = 1 /*!80000 , _sprig_h = 2 */ WHERE id = 1";
        assert_eq!(et(s, maria), "UPDATE t SET a = 1 WHERE id = 1");
        // A comment the session runs is plain text for the engine.
        assert_eq!(et("SELECT /*!50000 1 */ + 1", maria), "SELECT 1 + 1");
        assert_eq!(et("SELECT /*M!100100 2 */", maria), "SELECT 2");
        assert_eq!(et("SELECT /*! 3 */", maria), "SELECT 3");
        let my = LexOptions::mysql84();
        let s = "UPDATE t SET a = 1 /*!90000 , _sprig_h = 2 */";
        assert_eq!(et(s, my), "UPDATE t SET a = 1");
        assert_eq!(et("SELECT /*!80000 3 */", my), "SELECT 3");
        // MariaDB-only comments are plain comments on MySQL.
        assert_eq!(et("SELECT 1 /*M!100100 , 2 */", my), "SELECT 1");
        // Plain comments and hints stay as they were.
        assert_eq!(
            et("SELECT /* x */ /*+ BKA(t) */ 1", my),
            "SELECT /* x */ /*+ BKA(t) */ 1"
        );
    }

    #[test]
    fn a_stored_body_runs_with_its_own_rules() {
        use super::respell;
        let mut nbe = LexOptions::mariadb();
        nbe.no_backslash_escapes = true;
        let plain = LexOptions::mariadb();
        let r = |s: &str, f: &LexOptions, t: &LexOptions| {
            respell(s.as_bytes(), f, t).map(|v| String::from_utf8(v).unwrap())
        };
        // Written under NO_BACKSLASH_ESCAPES, run by a default session.
        assert_eq!(
            r(
                r"INSERT INTO t VALUES ('p\q', N'a\', 'it''s')",
                &nbe,
                &plain
            )
            .as_deref(),
            Some(r"INSERT INTO t VALUES ('p\\q', N'a\\', 'it''s')")
        );
        // The other way: escapes undone, the value kept.
        assert_eq!(
            r(r"SELECT 'a\\b', 'c\'d', 'n\%'", &plain, &nbe).as_deref(),
            Some(r"SELECT 'a\b', 'c''d', 'n\%'")
        );
        // The same rules: as written.
        assert_eq!(r(r"SELECT 'a\b'", &nbe, &nbe), None);
        // ANSI_QUOTES identifiers become backticks; strings stay strings.
        let mut ansi = LexOptions::mariadb();
        ansi.ansi_quotes = true;
        assert_eq!(
            r(r#"SELECT "c" FROM t WHERE x = 'y'"#, &ansi, &plain).as_deref(),
            Some("SELECT `c` FROM t WHERE x = 'y'")
        );
        // A double-quoted string becomes a single-quoted one.
        assert_eq!(
            r(r#"SELECT "s\z""#, &plain, &nbe).as_deref(),
            Some("SELECT 'sz'")
        );
    }

    #[test]
    fn strings_and_identifiers_keep_the_sessions_reading() {
        let mut o = LexOptions::mariadb();
        o.no_backslash_escapes = true;
        // 'a\' is the whole string a\ under NO_BACKSLASH_ESCAPES: spelled
        // 'a\\' for the default rule, the same value.
        assert_eq!(et(r"SELECT 'a\', b", o), r"SELECT 'a\\', b");
        assert_eq!(et(r"SELECT N'a\b'", o), r"SELECT N'a\\b'");
        assert_eq!(et(r"SELECT '\%' LIKE x", o), r"SELECT '\\%' LIKE x");
        // Without a backslash the string reads the same either way.
        assert_eq!(et("SELECT 'it''s', b", o), "SELECT 'it''s', b");
        // A backslash outside strings and in identifiers is no matter.
        assert_eq!(et(r"SELECT `a\b` FROM t", o), r"SELECT `a\b` FROM t");
        // The default rule: backslashes stay as written.
        assert_eq!(
            et(r"SELECT 'a\'b'", LexOptions::mariadb()),
            r"SELECT 'a\'b'"
        );
        let mut o = LexOptions::mariadb();
        o.ansi_quotes = true;
        assert_eq!(
            et(r#"SELECT "a""b`c" FROM t"#, o),
            "SELECT `a\"b``c` FROM t"
        );
        assert_eq!(
            engine_text(b"SELECT 'open", &LexOptions::mariadb()),
            Err(super::EngineTextError::Unterminated)
        );
    }
}
