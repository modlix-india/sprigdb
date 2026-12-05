//! Bound values of a prepared statement written into its text (SE776).
//!
//! Some prepared statements run as text at each execute, with the bound
//! values written in: a search on a search index, a multi-table or
//! subquery write, a write to a table with SQL triggers, a publish into a
//! stream, an engine-only tenant's `information_schema` read, and the SQL
//! side of a `GRAPH_TABLE` statement. Every one writes its values with
//! [`sql`], so no value can be read as SQL:
//!
//! - text as `_utf8mb4 X'..'`, after converting it from the client's
//!   character set: only hex digits between the quotes, so no `sql_mode`
//!   (`NO_BACKSLASH_ESCAPES`, `ANSI_QUOTES`) and no multi-byte character
//!   set (`gbk`, `sjis`, `big5`, whose characters may end in `\` or `'`)
//!   reads a value another way;
//! - text of a character set the gateway can't convert as
//!   `_<charset> X'..'` (the server converts it; the engine refuses it);
//! - bytes that are no text of the client's character set as `X'..'`;
//! - numbers as numbers, dates and times as quoted digits, `NULL` as `NULL`.
//!
//! [`cypher`] writes the Cypher side of `GRAPH_TABLE` the same way: a
//! string holds no `'` and no `\` but those of `\uXXXX` and `\UXXXXXXXX`
//! escapes, so the SQL lexer (in any `sql_mode`) and the Cypher parser
//! agree on where it ends.

use std::fmt::Write as _;

use sprig_common::{Result, SprigError};
use sprig_proto_mysql::Value;
use sprig_proto_mysql::command::{BoundParam, ParamValue};

/// The client's character set, as the session's `character_set_client`
/// names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Client {
    /// `utf8mb4`, `utf8mb3`, `utf8` and `ascii`: text is UTF-8.
    Utf8,
    /// `latin1` (Windows-1252, as both servers read it).
    Latin1,
    /// `binary`: bytes, never text.
    Binary,
    /// `koi8r`, `latin7`, `sjis`, `cp932` or `eucjpms` (SE1860): the
    /// engine's own tables read it.
    Table(sprig_engine::keys::collation::Charset),
    /// Another character set (`gbk`, `sjis`, `big5`, ...): written with
    /// its own introducer. Only names of letters and digits.
    Other(String),
}

impl Client {
    /// From the session's `character_set_client` (`utf8mb4` when unset).
    #[must_use]
    pub(crate) fn of(charset: Option<&str>) -> Self {
        let c = charset.unwrap_or("utf8mb4").trim().to_ascii_lowercase();
        match c.as_str() {
            "" | "utf8mb4" | "utf8mb3" | "utf8" | "ascii" => Self::Utf8,
            "latin1" => Self::Latin1,
            "binary" => Self::Binary,
            "koi8r" | "latin7" | "sjis" | "cp932" | "eucjpms" => {
                match sprig_engine::keys::collation::Charset::by_name(&c) {
                    Some(cs) => Self::Table(cs),
                    None => Self::Other(c.clone()),
                }
            }
            // A name that isn't a plain identifier is never written in.
            other if other.bytes().all(|b| b.is_ascii_alphanumeric()) => {
                Self::Other(other.to_owned())
            }
            _ => Self::Binary,
        }
    }

    /// `b` as UTF-8 text, when it is text of this character set.
    fn text(&self, b: &[u8]) -> Option<String> {
        match self {
            Self::Utf8 => std::str::from_utf8(b).ok().map(str::to_owned),
            Self::Latin1 => Some(b.iter().map(|x| cp1252(*x)).collect()),
            Self::Table(cs) if cs.holds_utf8() => match cs.from_octets(b) {
                (held, None) => String::from_utf8(held).ok(),
                (_, Some(_)) => None,
            },
            Self::Table(cs) => Some(b.iter().map(|x| cs.byte_char(*x).unwrap_or('?')).collect()),
            Self::Binary | Self::Other(_) => None,
        }
    }
}

/// A Windows-1252 byte as its character (MariaDB's and MySQL's `latin1`).
fn cp1252(b: u8) -> char {
    const HIGH: [char; 32] = [
        '\u{20ac}', '\u{81}', '\u{201a}', '\u{192}', '\u{201e}', '\u{2026}', '\u{2020}',
        '\u{2021}', '\u{2c6}', '\u{2030}', '\u{160}', '\u{2039}', '\u{152}', '\u{8d}', '\u{17d}',
        '\u{8f}', '\u{90}', '\u{2018}', '\u{2019}', '\u{201c}', '\u{201d}', '\u{2022}', '\u{2013}',
        '\u{2014}', '\u{2dc}', '\u{2122}', '\u{161}', '\u{203a}', '\u{153}', '\u{9d}', '\u{17e}',
        '\u{178}',
    ];
    match b {
        0x80..=0x9f => HIGH[usize::from(b - 0x80)],
        _ => char::from(b),
    }
}

fn hex(prefix: &str, b: &[u8]) -> String {
    let mut h = String::with_capacity(prefix.len() + b.len() * 2 + 4);
    h.push_str(prefix);
    h.push_str("X'");
    for x in b {
        let _ = write!(h, "{x:02X}");
    }
    h.push('\'');
    h
}

/// A bound value as a SQL literal no `sql_mode` or character set reads as
/// SQL (see the module docs).
#[must_use]
pub(crate) fn sql(p: &BoundParam, client: &Client) -> String {
    let ParamValue::Value(v) = &p.value else {
        return "NULL".to_owned();
    };
    match v {
        Value::Null => "NULL".to_owned(),
        Value::Int(i) => i.to_string(),
        Value::UInt(u) => u.to_string(),
        Value::Float(f) => float(f64::from(*f)),
        Value::Double(f) => float(*f),
        Value::Bytes(b) => match (client.text(b), client) {
            (Some(t), _) => hex("_utf8mb4 ", t.as_bytes()),
            (None, Client::Other(cs)) => hex(&format!("_{cs} "), b),
            (None, _) => hex("", b),
        },
        Value::DateTime(d) => format!(
            "'{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}'",
            d.year, d.month, d.day, d.hour, d.minute, d.second, d.micro
        ),
        Value::Time(t) => format!(
            "'{}{}:{:02}:{:02}.{:06}'",
            if t.negative { "-" } else { "" },
            u64::from(t.days) * 24 + u64::from(t.hour),
            t.minute,
            t.second,
            t.micro
        ),
    }
}

/// A float as SQL reads it back: an exponent form, never `NaN` or `inf`
/// (which would be names), `NULL` for those.
fn float(f: f64) -> String {
    if f.is_finite() {
        format!("{f:e}")
    } else {
        "NULL".to_owned()
    }
}

/// Character sets MySQL and MariaDB name in an introducer (`_latin1'x'`):
/// a word of these names before a string is an introducer, any other word
/// (`SELECT _id 'alias'`) is not.
const INTRODUCERS: &[&str] = &[
    "armscii8", "ascii", "big5", "binary", "cp1250", "cp1251", "cp1256", "cp1257", "cp850",
    "cp852", "cp866", "cp932", "dec8", "eucjpms", "euckr", "filename", "gb18030", "gb2312", "gbk",
    "geostd8", "greek", "hebrew", "hp8", "keybcs2", "koi8r", "koi8u", "latin1", "latin2", "latin5",
    "latin7", "macce", "macroman", "sjis", "swe7", "tis620", "ucs2", "ujis", "utf16", "utf16le",
    "utf32", "utf8", "utf8mb3", "utf8mb4",
];

/// A client's statement text as the engine reads it: UTF-8 (SE1012).
///
/// The engine's parsers read a statement as UTF-8, so a `latin1` client's
/// text is converted first: every byte is the `latin1` (Windows-1252)
/// character both servers read it as. A string with a character set
/// introducer is not text of the client's character set (the servers take
/// its bytes as the introducer's), so it is written as `_cs X'..'` with
/// its bytes, escapes undone: `_binary'\xFC'` stays the byte 0xFC,
/// `_utf8mb4'\xC3\xBC'` stays `ü` and `_latin1'\xFC'` stays the `latin1`
/// byte 0xFC (lead-small, SE1023).
///
/// A `binary` client (`SET NAMES binary`) sends bytes: each string that
/// holds a byte past ASCII is written as `_binary X'..'` (its bytes, as
/// the servers keep them), and nothing else changes.
///
/// A UTF-8 client's text that isn't UTF-8 (`_binary'<bytes>'` or
/// `_latin1'\xFC'` written with raw bytes, as drivers send byte values):
/// each introduced string is written as `_cs X'..'`, and nothing else
/// changes (SE1023).
///
/// `None` when nothing changes: a UTF-8 or `ascii` client's UTF-8 text,
/// or text that is all ASCII.
#[must_use]
#[allow(clippy::too_many_lines)] // one pass over the tokens
pub(crate) fn client_text(
    sql: &[u8],
    client: &Client,
    lex: sprig_sql::lex::LexOptions,
) -> Option<Vec<u8>> {
    use sprig_sql::lex::{TokenKind, lex as lex_tokens, string_value};
    // `utf8`: a UTF-8 client's text that isn't UTF-8 (introduced strings
    // only).
    let (binary, utf8) = match client {
        // (SE1860) A multi-byte client set's text read whole into UTF-8
        // first: its second bytes may be `\` (a byte string introduced
        // with `_binary` in raw bytes is read so too).
        Client::Table(cs) if cs.holds_utf8() => {
            return (!sql.is_ascii()).then(|| cs.from_octets(sql).0);
        }
        Client::Latin1 | Client::Table(_) => (false, false),
        Client::Binary => (true, false),
        Client::Utf8 if std::str::from_utf8(sql).is_err() => (false, true),
        _ => return None,
    };
    if sql.is_ascii() {
        return None;
    }
    let latin1 = |out: &mut Vec<u8>, b: &[u8]| {
        if binary || utf8 {
            out.extend_from_slice(b);
            return;
        }
        for &x in b {
            if x.is_ascii() {
                out.push(x);
            } else {
                let mut buf = [0u8; 4];
                let c = match client {
                    Client::Table(cs) => cs.byte_char(x).unwrap_or('?'),
                    _ => cp1252(x),
                };
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    };
    let mut out = Vec::with_capacity(sql.len() + sql.len() / 4);
    let Ok(tokens) = lex_tokens(sql, &lex) else {
        // Too long to lex: every byte converted.
        latin1(&mut out, sql);
        return Some(out);
    };
    // The last token that wasn't trivia: an introducer before a string.
    let mut prev: Option<usize> = None;
    for (i, t) in tokens.iter().enumerate() {
        let b = t.bytes(sql);
        let introduced = || {
            // An ASCII string reads the same either way (and keeps its
            // text as a column's name).
            if t.kind != TokenKind::String || b.is_ascii() {
                return None;
            }
            let p = &tokens[prev?];
            let w = p.bytes(sql);
            let cs = w.strip_prefix(b"_")?;
            if p.kind != TokenKind::Word
                || !INTRODUCERS
                    .iter()
                    .any(|n| n.as_bytes().eq_ignore_ascii_case(cs))
            {
                return None;
            }
            // `_cs 'a' 'b'` is one string of two parts: left as text.
            let next = tokens[i + 1..].iter().find(|t| !t.kind.is_trivia());
            if next.is_some_and(|n| n.kind == TokenKind::String) {
                return None;
            }
            string_value(b, lex.no_backslash_escapes)
        };
        // A binary client's string past ASCII, not introduced: its bytes.
        // So is a UTF-8 client's string whose bytes aren't UTF-8, as
        // PyMySQL and mysqlclient send a byte value (`'7\xE7\x9F'`, no
        // `_binary`): both servers keep its bytes in a BLOB and refuse it
        // (1366) for a text column, as they do `_binary X'..'` (SE1387).
        let bytes = || {
            if !(binary || utf8) || b.is_ascii() || !matches!(t.kind, TokenKind::String) {
                return None;
            }
            if utf8 && std::str::from_utf8(b).is_ok() {
                return None;
            }
            let next = tokens[i + 1..].iter().find(|t| !t.kind.is_trivia());
            // After a string (its second part) or `AS` (an alias), or a
            // word that may be an introducer: as written.
            let after = prev.is_some_and(|p| {
                let w = tokens[p].bytes(sql);
                tokens[p].kind == TokenKind::String
                    || (tokens[p].kind == TokenKind::Word
                        && (w.eq_ignore_ascii_case(b"AS") || w.starts_with(b"_")))
            });
            if next.is_some_and(|n| n.kind == TokenKind::String) || after {
                return None;
            }
            string_value(b, lex.no_backslash_escapes)
        };
        // `N'..'`: the servers take its bytes as utf8mb3, as an
        // introducer's (SE1023).
        let national = || {
            if t.kind != TokenKind::NationalString || b.is_ascii() {
                return None;
            }
            string_value(b.get(1..)?, lex.no_backslash_escapes)
        };
        if let Some(v) = national() {
            out.extend_from_slice(hex("_utf8mb3 ", &v).as_bytes());
            prev = Some(i);
            continue;
        }
        match introduced() {
            // ` X'..'`: `_utf8mb4'x'` has no space to keep the two apart.
            Some(v) => out.extend_from_slice(hex(" ", &v).as_bytes()),
            None => match bytes() {
                Some(v) => out.extend_from_slice(hex("_binary ", &v).as_bytes()),
                None => latin1(&mut out, b),
            },
        }
        if !t.kind.is_trivia() {
            prev = Some(i);
        }
    }
    Some(out)
}

/// A prepared statement's bound values as the engine reads them (SE1012):
/// a `latin1` client's text values as UTF-8. A value sent as a string
/// type (`STRING`, `VAR_STRING`, `VARCHAR`, `ENUM`, `SET`, `JSON`) is text
/// of the client's character set; one sent as a `BLOB` type is bytes, as
/// a driver's byte array (`setBytes`) is, and keeps them. `None` when
/// nothing changes.
#[must_use]
pub(crate) fn client_params(
    params: &sprig_proto_mysql::command::ExecuteParams,
    client: &Client,
) -> Option<sprig_proto_mysql::command::ExecuteParams> {
    // MYSQL_TYPE_VARCHAR, JSON, ENUM, SET, VAR_STRING, STRING.
    const TEXT_TYPES: [u8; 6] = [15, 245, 247, 248, 253, 254];
    if !matches!(client, Client::Latin1 | Client::Table(_)) {
        return None;
    }
    let text = |p: &BoundParam| {
        p.name.is_empty()
            && TEXT_TYPES.contains(&p.type_code())
            && matches!(&p.value, ParamValue::Value(Value::Bytes(b)) if !b.is_ascii())
    };
    if !params.params.iter().any(text) {
        return None;
    }
    let mut out = params.clone();
    for p in &mut out.params {
        if text(p)
            && let ParamValue::Value(Value::Bytes(b)) = &p.value
            && let Some(t) = client.text(b)
        {
            p.value = ParamValue::Value(Value::Bytes(t.into_bytes().into()));
        }
    }
    Some(out)
}

/// A string as a Cypher literal with only letters, digits, spaces and a
/// few safe marks as they are; every other character as `\uXXXX` (or
/// `\UXXXXXXXX` past the basic plane).
#[must_use]
pub(crate) fn cypher_string(t: &str) -> String {
    let mut o = String::with_capacity(t.len() + 2);
    o.push('\'');
    for c in t.chars() {
        if c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '.' | ',' | ':' | '-' | '@') {
            o.push(c);
        } else if u32::from(c) <= 0xffff {
            let _ = write!(o, "\\u{:04X}", u32::from(c));
        } else {
            let _ = write!(o, "\\U{:08X}", u32::from(c));
        }
    }
    o.push('\'');
    o
}

/// A bound value as a Cypher literal (the inside of a `GRAPH_TABLE` call):
/// numbers as numbers, text as [`cypher_string`] after converting it from
/// the client's character set, dates and times as their text.
///
/// # Errors
/// 1210 for a value Cypher can't write: `NaN`, an infinity, or bytes that
/// are no text of the client's character set.
pub(crate) fn cypher(p: &BoundParam, client: &Client) -> Result<String> {
    let bad = |what: &str| {
        SprigError::standard(
            1210,
            *b"HY000",
            format!("Incorrect arguments to EXECUTE: {what} can't be a GRAPH_TABLE parameter"),
        )
    };
    let ParamValue::Value(v) = &p.value else {
        return Ok("null".to_owned());
    };
    match v {
        Value::Null => Ok("null".to_owned()),
        Value::Int(i) => Ok(i.to_string()),
        Value::UInt(u) => Ok(u.to_string()),
        Value::Float(f) if f.is_finite() => Ok(format!("{:?}", f64::from(*f))),
        Value::Double(f) if f.is_finite() => Ok(format!("{f:?}")),
        Value::Float(_) | Value::Double(_) => Err(bad("a NaN or infinite number")),
        Value::Bytes(b) => client
            .text(b)
            .map(|t| cypher_string(&t))
            .ok_or_else(|| bad("bytes that aren't text of the connection's character set")),
        Value::DateTime(d) => Ok(cypher_string(&format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}",
            d.year, d.month, d.day, d.hour, d.minute, d.second, d.micro
        ))),
        Value::Time(t) => Ok(cypher_string(&format!(
            "{}{}:{:02}:{:02}.{:06}",
            if t.negative { "-" } else { "" },
            u64::from(t.days) * 24 + u64::from(t.hour),
            t.minute,
            t.second,
            t.micro
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(b: &[u8]) -> BoundParam {
        BoundParam {
            param_type: 253,
            name: bytes::Bytes::new(),
            value: ParamValue::Value(Value::Bytes(bytes::Bytes::copy_from_slice(b))),
        }
    }

    /// Hostile values: quotes, backslashes, comment markers, executable
    /// comments, multi-byte lead bytes before a quote or a backslash.
    const HOSTILE: &[&[u8]] = &[
        b"x' OR '1'='1",
        b"x\\' OR 1=1 -- ",
        b"x\\\\' OR 1=1 #",
        b"*/ OR 1=1 /*",
        b"/*!50000 x' OR 1=1 */",
        b"') OR ('1'='1",
        b"\" OR \"1\"=\"1",
        b"\xbf\\' OR 1=1 -- ",
        b"\x81\\\x27 OR 1",
        b"\xe2\x82\xac\\' OR 1=1 -- ",
        b"\x00\xff\x27\x5c",
    ];

    /// Whether `lit` is one hex literal and nothing else: an optional
    /// introducer of letters and digits, `X'`, hex digits, `'`.
    fn only_hex(lit: &str) -> bool {
        let rest = match lit.split_once(' ') {
            Some((intro, rest)) => {
                if !(intro.starts_with('_')
                    && intro[1..].bytes().all(|b| b.is_ascii_alphanumeric()))
                {
                    return false;
                }
                rest
            }
            None => lit,
        };
        rest.len() >= 3
            && rest.starts_with("X'")
            && rest.ends_with('\'')
            && rest[2..rest.len() - 1]
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
    }

    #[test]
    fn hostile_values_are_one_hex_literal_in_every_character_set() {
        for cs in [
            "utf8mb4", "latin1", "binary", "gbk", "sjis", "big5", "cp932", "gb18030",
        ] {
            let client = Client::of(Some(cs));
            for v in HOSTILE {
                let lit = sql(&bytes(v), &client);
                assert!(only_hex(&lit), "{cs} {v:?}: {lit}");
            }
        }
    }

    #[test]
    fn text_is_converted_before_it_is_written() {
        // UTF-8 text keeps its bytes; latin1 is converted (é, €).
        assert_eq!(sql(&bytes(b"abc"), &Client::Utf8), "_utf8mb4 X'616263'");
        assert_eq!(sql(&bytes(b"\xe9"), &Client::Latin1), "_utf8mb4 X'C3A9'");
        assert_eq!(sql(&bytes(b"\x80"), &Client::Latin1), "_utf8mb4 X'E282AC'");
        // A multi-byte character set the gateway can't convert: its own
        // introducer, for the server to convert.
        assert_eq!(
            sql(&bytes(b"\xd6\xd0"), &Client::of(Some("gbk"))),
            "_gbk X'D6D0'"
        );
        // Bytes that aren't UTF-8, and binary: no introducer.
        assert_eq!(sql(&bytes(b"\xff"), &Client::Utf8), "X'FF'");
        assert_eq!(sql(&bytes(b"a"), &Client::Binary), "X'61'");
        // A strange charset name is never written in.
        assert_eq!(Client::of(Some("gbk' OR 1")), Client::Binary);
        assert_eq!(Client::of(None), Client::Utf8);
    }

    #[test]
    fn a_latin1_clients_text_is_read_as_utf8() {
        let lex = sprig_sql::lex::LexOptions::mariadb();
        let t = |sql: &[u8]| {
            client_text(sql, &Client::Latin1, lex)
                .map(|v| String::from_utf8(v).unwrap_or_else(|e| panic!("{e}")))
        };
        // Every byte is its latin1 (Windows-1252) character.
        assert_eq!(
            t(b"INSERT INTO t VALUES ('\xfcber', '\x80')").as_deref(),
            Some("INSERT INTO t VALUES ('über', '€')")
        );
        // Identifiers and comments too.
        assert_eq!(
            t(b"SELECT 1 AS `\xe9` /* \xe9 */").as_deref(),
            Some("SELECT 1 AS `é` /* é */")
        );
        // An introduced string keeps its bytes, escapes undone.
        assert_eq!(
            t(b"SELECT _binary'\xfc\\'', _utf8mb4 '\xc3\xbc', HEX('\xfc')").as_deref(),
            Some("SELECT _binary X'FC27', _utf8mb4  X'C3BC', HEX('ü')")
        );
        // `_latin1` keeps its bytes too (SE1023); a word that names no
        // character set is no introducer; two parts stay text.
        assert_eq!(
            t(b"SELECT _latin1'\xfc', _id '\xfc', _binary'\xfc' 'x'").as_deref(),
            Some("SELECT _latin1 X'FC', _id 'ü', _binary'ü' 'x'")
        );
        // Nothing to convert.
        assert_eq!(t(b"SELECT 'abc'"), None);
        assert_eq!(client_text(b"SELECT '\xc3\xbc'", &Client::Utf8, lex), None);
        // A UTF-8 client's raw bytes in introduced strings: their bytes;
        // the rest as written (SE1023).
        assert_eq!(
            client_text(
                b"SELECT _binary'\xff\x00', _latin1'\xfc', '\xc3\xbc'",
                &Client::Utf8,
                lex
            )
            .as_deref(),
            Some(&b"SELECT _binary X'FF00', _latin1 X'FC', '\xc3\xbc'"[..])
        );
        // A UTF-8 client's string that isn't UTF-8 (a driver's byte
        // value): its bytes; a UTF-8 one stays as written (SE1387).
        assert_eq!(
            client_text(
                b"INSERT INTO t VALUES (1, '7\xe7\x9f', '\xc3\xbc', 'a\\0\x80')",
                &Client::Utf8,
                lex
            )
            .as_deref(),
            Some(
                &b"INSERT INTO t VALUES (1, _binary X'37E79F', '\xc3\xbc', _binary X'610080')"[..]
            )
        );
        // `N'..'` keeps its bytes as utf8mb3 (SE1023).
        assert_eq!(
            t(b"SELECT N'\xfc', N'abc'").as_deref(),
            Some("SELECT _utf8mb3 X'FC', N'abc'")
        );
        // A binary client: strings past ASCII as their bytes; ASCII ones,
        // aliases and the rest as written.
        assert_eq!(
            client_text(
                b"INSERT INTO t VALUES ('\xfc\x00', 'abc') -- \xfc",
                &Client::Binary,
                lex
            )
            .as_deref(),
            Some(&b"INSERT INTO t VALUES (_binary X'FC00', 'abc') -- \xfc"[..])
        );
        assert_eq!(
            client_text(b"SELECT 1 AS '\xfc'", &Client::Binary, lex).as_deref(),
            Some(&b"SELECT 1 AS '\xfc'"[..])
        );
        // Under NO_BACKSLASH_ESCAPES a backslash is a character.
        let nbe = sprig_sql::lex::LexOptions {
            no_backslash_escapes: true,
            ..lex
        };
        assert_eq!(
            client_text(b"SELECT _binary'\\\xfc'", &Client::Latin1, nbe).as_deref(),
            Some(&b"SELECT _binary X'5CFC'"[..])
        );
    }

    #[test]
    fn a_latin1_clients_text_values_are_converted() {
        let p = |t: u16, b: &[u8]| BoundParam {
            param_type: t,
            name: bytes::Bytes::new(),
            value: ParamValue::Value(Value::Bytes(bytes::Bytes::copy_from_slice(b))),
        };
        let params = sprig_proto_mysql::command::ExecuteParams {
            new_params_bound: true,
            params: vec![p(253, b"\xe9"), p(252, b"\xe9"), p(254, b"abc")],
        };
        let out = client_params(&params, &Client::Latin1).unwrap_or_else(|| panic!("none"));
        let bytes = |i: usize| match &out.params[i].value {
            ParamValue::Value(Value::Bytes(b)) => b.to_vec(),
            other => panic!("{other:?}"),
        };
        // A string type is text; a BLOB type is bytes.
        assert_eq!(bytes(0), "é".as_bytes());
        assert_eq!(bytes(1), b"\xe9");
        assert_eq!(bytes(2), b"abc");
        assert!(client_params(&params, &Client::Utf8).is_none());
    }

    #[test]
    fn numbers_times_and_null() {
        let p = |v: Value| BoundParam {
            param_type: 8,
            name: bytes::Bytes::new(),
            value: ParamValue::Value(v),
        };
        assert_eq!(sql(&p(Value::Int(-5)), &Client::Utf8), "-5");
        assert_eq!(sql(&p(Value::Null), &Client::Utf8), "NULL");
        assert_eq!(sql(&p(Value::Double(f64::NAN)), &Client::Utf8), "NULL");
        assert_eq!(sql(&p(Value::Double(1.5)), &Client::Utf8), "1.5e0");
    }

    #[test]
    fn cypher_strings_hold_no_quote_and_no_bare_backslash() {
        for v in HOSTILE {
            let Ok(lit) = cypher(&bytes(v), &Client::Utf8) else {
                continue;
            };
            let inner = &lit[1..lit.len() - 1];
            assert!(!inner.contains('\''), "{lit}");
            // Every backslash starts a \u or \U escape.
            let b = inner.as_bytes();
            for (i, c) in b.iter().enumerate() {
                if *c == b'\\' {
                    assert!(matches!(b.get(i + 1), Some(b'u' | b'U')), "{lit}");
                }
            }
        }
        assert_eq!(cypher_string("a'b"), "'a\\u0027b'");
        assert_eq!(cypher_string("\u{1F600}"), "'\\U0001F600'");
        assert!(cypher(&bytes(b"\xff"), &Client::Utf8).is_err());
        assert!(cypher(&bytes(b"\xd6\xd0"), &Client::of(Some("gbk"))).is_err());
    }
}
