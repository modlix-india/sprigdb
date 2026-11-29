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
