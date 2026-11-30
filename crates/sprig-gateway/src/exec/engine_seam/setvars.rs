//! `SET` of session variables when every database of the tenant is on the
//! engine: the gateway keeps the value, and MariaDB hears nothing.
//!
//! | Statement | Kept as |
//! |---|---|
//! | `SET [SESSION \| LOCAL] v = ON \| OFF \| TRUE \| FALSE \| 1 \| 0`, `SET @@[session.]v = ...` (a switch below) | `ON` / `OFF` |
//! | `SET [SESSION] transaction_isolation \| tx_isolation = 'READ-COMMITTED'` (and the other three) | both names, upper case |
//! | `SET [SESSION] transaction_read_only \| tx_read_only = ...` | both names, `ON` / `OFF` |
//! | `SET [SESSION] innodb_lock_wait_timeout = n` (1 to 1073741824; 0 too on 3307, where it fails a wait at once), `= DEFAULT` | the engine's lock wait |
//! | `SET SESSION TRANSACTION ISOLATION LEVEL ... \| READ ONLY \| READ WRITE` | the two variables above |
//! | `SET [SESSION] sql_mode = '...' \| DEFAULT` | 3306: MySQL 8.4's rules (the client's view, and the backend value); 3307: MariaDB's member names (combination modes such as `ANSI` stay MariaDB's); `DEFAULT`: the server's default, a new session's value |
//! | `SET [SESSION] time_zone = 'SYSTEM' \| '+HH:MM'` (-12:00 to +14:00) | as the servers show it |
//! | `SET sql_select_limit = DEFAULT` | as is |
//! | `SET wait_timeout \| interactive_timeout \| net_read_timeout \| net_write_timeout = n` | the gateway's own (backend connections keep theirs) |
//! | `SET group_concat_max_len = n`, `max_execution_time = n` (3306), `max_statement_time = x` (3307) | as is |
//! | `SET max_recursive_iterations = n \| DEFAULT` (3307; 3306's `cte_max_recursion_depth` arrives under this name) | as is (`WITH RECURSIVE`'s limit) |
//! | `SET [SESSION] default_storage_engine = e \| 'e' \| DEFAULT` | the port's server's name for it; an engine that server lacks: 1286 |
//! | `SET NAMES cs [COLLATE c]` (a character set the engine knows) | `character_set_client`, `_connection`, `_results`, `collation_connection` (without `COLLATE`: the session's `character_set_collations` entry, else the default) |
//! | `SET character_set_client \| character_set_results = cs` (a character set the engine knows; `_results` also `NULL`), `SET character_set_connection = cs` (with `collation_connection` as `SET NAMES cs` gives it), `SET collation_connection = c` (with its character set) (SE1015) | as is; `NULL` as `NULL` |
//!
//! Switches: `autocommit`, `foreign_key_checks`, `unique_checks`,
//! `sql_notes`, `sql_warnings`, `sql_safe_updates`, `sql_auto_is_null`,
//! `sql_big_selects`, `sql_quote_show_create`, `big_tables`,
//! `innodb_snapshot_isolation` (the next engine transaction's rule; the
//! inheritance and type layers turn it off around their plans).
//!
//! Anything else still goes to MariaDB as before: other variables, an
//! expression or a quoted switch value, a value the servers would refuse
//! or adjust with a warning (their exact errors and warnings stay theirs),
//! `GLOBAL`, user variables, `SET NAMES DEFAULT`. So do the isolation and
//! read-only variables inside a transaction, and with `@@` and no scope
//! (MySQL then sets the next transaction only).
//!
//! The value goes into the session's variables
//! ([`crate::backend::BackendSession::vars_mut`]), where the engine path
//! reads it and where state sync would replay it if a statement still
//! reached MariaDB. The OK reports each variable in session tracking, as
//! the relay reported MariaDB's.

use bytes::Bytes;
use sprig_catalog::TenantCatalog;
use sprig_common::Result;
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::packets::{OkPacket, SessionChange};
use sprig_sql::lex::{self, LexOptions, Token, TokenKind};

use super::super::PassSession;
use super::super::tenant::Step;
use crate::engine::catalog;
use crate::pipeline::{ExecCtx, ResultSink};

/// The switches kept by value.
const SWITCHES: &[&str] = &[
    "autocommit",
    "foreign_key_checks",
    "unique_checks",
    "sql_notes",
    "sql_warnings",
    "sql_safe_updates",
    "sql_auto_is_null",
    "sql_big_selects",
    "sql_quote_show_create",
    "big_tables",
    "innodb_snapshot_isolation",
];

/// Gateway-owned timeouts a client may set (whole seconds).
const GATEWAY_TIMEOUTS: &[&str] = &[
    "wait_timeout",
    "interactive_timeout",
    "net_read_timeout",
    "net_write_timeout",
];

/// MariaDB 11.8's `sql_mode` members, in the order it shows them. The
/// combination modes (`ANSI`, `TRADITIONAL`, `ORACLE`, ...) are left to
/// MariaDB.
const MARIADB_MODES: &[&str] = &[
    "REAL_AS_FLOAT",
    "PIPES_AS_CONCAT",
    "ANSI_QUOTES",
    "IGNORE_SPACE",
    "IGNORE_BAD_TABLE_OPTIONS",
    "ONLY_FULL_GROUP_BY",
    "NO_UNSIGNED_SUBTRACTION",
    "NO_DIR_IN_CREATE",
    "NO_KEY_OPTIONS",
    "NO_TABLE_OPTIONS",
    "NO_FIELD_OPTIONS",
    "NO_AUTO_VALUE_ON_ZERO",
    "NO_BACKSLASH_ESCAPES",
    "STRICT_TRANS_TABLES",
    "STRICT_ALL_TABLES",
    "NO_ZERO_IN_DATE",
    "NO_ZERO_DATE",
    "ALLOW_INVALID_DATES",
    "ERROR_FOR_DIVISION_BY_ZERO",
    "NO_AUTO_CREATE_USER",
    "HIGH_NOT_PRECEDENCE",
    "NO_ENGINE_SUBSTITUTION",
    "PAD_CHAR_TO_FULL_LENGTH",
    "EMPTY_STRING_IS_NULL",
    "SIMULTANEOUS_ASSIGNMENT",
    "TIME_ROUND_FRACTIONAL",
];

/// A MariaDB `sql_mode` value as MariaDB shows it: members only, in its
/// order, upper case; `None` for anything else (MariaDB answers).
fn mariadb_mode(v: &str) -> Option<String> {
    let mut set = Vec::new();
    for item in v.split(',') {
        if item.is_empty() {
            continue;
        }
        let i = MARIADB_MODES
            .iter()
            .position(|m| m.eq_ignore_ascii_case(item))?;
        set.push(i);
    }
    set.sort_unstable();
    set.dedup();
    Some(
        set.into_iter()
            .map(|i| MARIADB_MODES[i])
            .collect::<Vec<_>>()
            .join(","),
    )
}

/// A `time_zone` value both servers take without time zone tables:
/// `SYSTEM`, or an offset `+HH:MM` from -12:00 to +14:00; `None` for
/// anything else (the server answers).
fn time_zone(v: &str) -> Option<String> {
    if v.eq_ignore_ascii_case("SYSTEM") {
        return Some("SYSTEM".to_owned());
    }
    let (sign, rest) = match v.as_bytes().first()? {
        b'+' => ('+', &v[1..]),
        b'-' => ('-', &v[1..]),
        _ => return None,
    };
    let (h, m) = rest.split_once(':')?;
    if h.is_empty() || h.len() > 2 || m.len() != 2 {
        return None;
    }
    let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    let ok = m < 60
        && if sign == '+' {
            h < 14 || (h == 14 && m == 0)
        } else {
            h < 12 || (h == 12 && m == 0)
        };
    ok.then(|| format!("{sign}{h:02}:{m:02}"))
}

const ISOLATION: &[&str] = &["transaction_isolation", "tx_isolation"];
const READ_ONLY: &[&str] = &["transaction_read_only", "tx_read_only"];

/// `innodb_lock_wait_timeout`'s range on both servers.
const LOCK_WAIT_MAX: u64 = 1_073_741_824;

/// One assignment the gateway keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Assign {
    /// Variables kept by value (aliases share one), as MariaDB's session
    /// tracking reports it.
    Var {
        /// The names: the first is the one reported.
        names: Vec<&'static str>,
        /// The value.
        value: String,
    },
    /// `innodb_lock_wait_timeout`: seconds, or `None` for `DEFAULT`.
    LockWait(Option<u64>),
    /// `sql_mode`: the text written (each persona reads it its way).
    SqlMode(String),
    /// `sql_mode = DEFAULT` (SE766): the port's server's default.
    SqlModeDefault,
    /// A gateway-owned variable (a timeout the client may set): kept for
    /// the gateway to answer; backend connections keep the gateway's.
    Gateway {
        /// The variable.
        name: &'static str,
        /// Its value.
        value: String,
    },
    /// A variable only one persona has: kept when the session's persona
    /// is that one, else MariaDB answers (its error).
    PersonaVar {
        /// The variable.
        name: &'static str,
        /// Its value.
        value: String,
        /// The MySQL persona's (else MariaDB's).
        mysql: bool,
    },
    /// `default_storage_engine`: the engine as written (`DEFAULT`:
    /// `InnoDB`); each persona checks it against its own engines.
    Engine(String),
    /// `SET character_set_client | _connection | _results = cs`, `SET
    /// collation_connection = c` (SE1015): the variable, and the character
    /// set (`NULL` for `character_set_results`) or the collation and its
    /// character set.
    Charset {
        /// The variable.
        var: &'static str,
        /// The character set as the server names it, or `NULL`.
        charset: &'static str,
        /// `collation_connection`'s value.
        collation: Option<String>,
    },
    /// `SET NAMES cs [COLLATE c]`: the character set as the server names
    /// it, and the collation (checked to belong to it) when one is given.
    Names {
        /// The character set.
        charset: &'static str,
        /// The collation written, if any.
        collation: Option<String>,
    },
}

impl Assign {
    /// It sets the isolation level or the access mode.
    fn transactional(&self) -> bool {
        matches!(self, Assign::Var { names, .. }
            if names.iter().any(|n| ISOLATION.contains(n) || READ_ONLY.contains(n)))
    }

    /// The `autocommit` value it sets, if any.
    fn autocommit(&self) -> Option<bool> {
        match self {
            Assign::Var { names, value } if names.first() == Some(&"autocommit") => {
                Some(value == "ON")
            }
            _ => None,
        }
    }
}

/// The significant tokens of `sql`, a trailing `;` dropped.
fn tokens(sql: &[u8], opts: LexOptions) -> Option<Vec<Token>> {
    let mut t: Vec<Token> = lex::lex(sql, &opts)
        .ok()?
        .into_iter()
        .filter(|t| !t.kind.is_trivia())
        .collect();
    if t.last().is_some_and(|l| l.bytes(sql) == b";") {
        t.pop();
    }
    Some(t)
}

fn word(t: &Token, sql: &[u8]) -> Option<String> {
    (t.kind == TokenKind::Word).then(|| String::from_utf8_lossy(t.bytes(sql)).to_ascii_lowercase())
}

/// A switch's value: `ON`/`OFF`.
fn switch(t: &Token, sql: &[u8]) -> Option<&'static str> {
    let text = String::from_utf8_lossy(t.bytes(sql)).to_ascii_uppercase();
    match (t.kind, text.as_str()) {
        (TokenKind::Word, "ON" | "TRUE") | (TokenKind::Number, "1") => Some("ON"),
        (TokenKind::Word, "OFF" | "FALSE") | (TokenKind::Number, "0") => Some("OFF"),
        _ => None,
    }
}

/// An isolation level written as the variable's value: one of the four
/// names with hyphens, any case.
fn isolation_value(t: &Token, sql: &[u8], opts: LexOptions) -> Option<String> {
    if t.kind != TokenKind::String {
        return None;
    }
    let v = lex::string_value(t.bytes(sql), opts.no_backslash_escapes)?;
    let v = String::from_utf8(v).ok()?.to_ascii_uppercase();
    matches!(
        v.as_str(),
        "READ-UNCOMMITTED" | "READ-COMMITTED" | "REPEATABLE-READ" | "SERIALIZABLE"
    )
    .then_some(v)
}

/// The assignments of `sql` when it is a `SET` the gateway keeps whole
/// (see the module docs); `None` otherwise.
pub(super) fn parse(sql: &[u8], opts: LexOptions) -> Option<Vec<Assign>> {
    let t = tokens(sql, opts)?;
    if word(t.first()?, sql)? != "set" {
        return None;
    }
    let second = word(t.get(1)?, sql);
    let third = t.get(2).and_then(|x| word(x, sql));
    if matches!(second.as_deref(), Some("session" | "local"))
        && third.as_deref() == Some("transaction")
    {
        return transaction(&t[3..], sql);
    }
    if second.as_deref() == Some("names") {
        return names(&t[2..], sql, opts).map(|a| vec![a]);
    }
    let mut out = Vec::new();
    let mut i = 1;
    loop {
        let (name, plain_sysvar) = target(&t, sql, &mut i)?;
        let op = t.get(i)?;
        if !(op.kind == TokenKind::Op && matches!(op.bytes(sql), b"=" | b":=")) {
            return None;
        }
        let value = t.get(i + 1)?;
        i += 2;
        let a = assignment(&name, value, sql, opts)?;
        if plain_sysvar && a.transactional() {
            return None;
        }
        out.push(a);
        match t.get(i) {
            None => return Some(out),
            Some(c) if c.kind == TokenKind::Punct && c.bytes(sql) == b"," => i += 1,
            Some(_) => return None,
        }
    }
}

/// The variable an assignment names, lower case, and whether it was
/// written `@@name` (no scope).
fn target(t: &[Token], sql: &[u8], i: &mut usize) -> Option<(String, bool)> {
    let first = t.get(*i)?;
    if first.kind == TokenKind::SysVar {
        *i += 1;
        let text = String::from_utf8_lossy(first.bytes(sql)).to_ascii_lowercase();
        let rest = text.strip_prefix("@@")?;
        return match rest.split_once('.') {
            Some(("session" | "local", n)) => Some((n.to_owned(), false)),
            Some(_) => None,
            None => Some((rest.to_owned(), true)),
        };
    }
    let w = word(first, sql)?;
    *i += 1;
    match w.as_str() {
        "session" | "local" => {
            let n = word(t.get(*i)?, sql)?;
            *i += 1;
            Some((n, false))
        }
        _ => Some((w, false)),
    }
}

#[allow(clippy::too_many_lines)] // one arm per variable
fn assignment(name: &str, value: &Token, sql: &[u8], opts: LexOptions) -> Option<Assign> {
    if let Some(n) = SWITCHES.iter().find(|s| **s == name) {
        return Some(Assign::Var {
            names: vec![*n],
            value: switch(value, sql)?.to_owned(),
        });
    }
    if ISOLATION.contains(&name) {
        return Some(Assign::Var {
            names: if name == "tx_isolation" {
                vec!["tx_isolation", "transaction_isolation"]
            } else {
                ISOLATION.to_vec()
            },
            value: isolation_value(value, sql, opts)?,
        });
    }
    if READ_ONLY.contains(&name) {
        return Some(Assign::Var {
            names: if name == "tx_read_only" {
                vec!["tx_read_only", "transaction_read_only"]
            } else {
                READ_ONLY.to_vec()
            },
            value: switch(value, sql)?.to_owned(),
        });
    }
    if name == "sql_mode" {
        // `DEFAULT`: the server's global value, which is a new session's.
        if word(value, sql).as_deref() == Some("default") {
            return Some(Assign::SqlModeDefault);
        }
        if value.kind != TokenKind::String {
            return None;
        }
        let v = String::from_utf8(lex::string_value(
            value.bytes(sql),
            opts.no_backslash_escapes,
        )?)
        .ok()?;
        return Some(Assign::SqlMode(v));
    }
    if let Some(var) = [
        "character_set_client",
        "character_set_connection",
        "character_set_results",
        "collation_connection",
    ]
    .into_iter()
    .find(|v| *v == name)
    {
        return charset_var(var, value, sql, opts);
    }
    if name == "time_zone" {
        if value.kind != TokenKind::String {
            return None;
        }
        let v = String::from_utf8(lex::string_value(
            value.bytes(sql),
            opts.no_backslash_escapes,
        )?)
        .ok()?;
        return Some(Assign::Var {
            names: vec!["time_zone"],
            value: time_zone(&v)?,
        });
    }
    if name == "sql_select_limit" && word(value, sql).as_deref() == Some("default") {
        return Some(Assign::Var {
            names: vec!["sql_select_limit"],
            value: "18446744073709551615".to_owned(),
        });
    }
    let number = || -> Option<u64> {
        (value.kind == TokenKind::Number)
            .then(|| std::str::from_utf8(value.bytes(sql)).ok()?.parse().ok())
            .flatten()
    };
    if let Some(n) = GATEWAY_TIMEOUTS.iter().find(|g| **g == name) {
        let v = number().filter(|v| (1..=31_536_000).contains(v))?;
        return Some(Assign::Gateway {
            name: n,
            value: v.to_string(),
        });
    }
    if name == "group_concat_max_len" {
        let v = number().filter(|v| *v >= 4)?;
        return Some(Assign::Var {
            names: vec!["group_concat_max_len"],
            value: v.to_string(),
        });
    }
    // `WITH RECURSIVE`'s limit. The MySQL port's `cte_max_recursion_depth`
    // arrives here under MariaDB's name (the compatibility pass renames
    // it), so MariaDB's name is kept on both ports.
    if name == "max_recursive_iterations" || name == "cte_max_recursion_depth" {
        let value = if word(value, sql).as_deref() == Some("default") {
            "1000".to_owned()
        } else {
            number().filter(|v| u32::try_from(*v).is_ok())?.to_string()
        };
        return Some(Assign::Var {
            names: vec!["max_recursive_iterations"],
            value,
        });
    }
    if name == "max_execution_time" {
        return Some(Assign::PersonaVar {
            name: "max_execution_time",
            value: number().filter(|v| u32::try_from(*v).is_ok())?.to_string(),
            mysql: true,
        });
    }
    if name == "max_statement_time" {
        if value.kind != TokenKind::Number {
            return None;
        }
        let v: f64 = std::str::from_utf8(value.bytes(sql)).ok()?.parse().ok()?;
        if !(0.0..=31_536_000.0).contains(&v) {
            return None;
        }
        return Some(Assign::PersonaVar {
            name: "max_statement_time",
            value: format!("{v:.6}"),
            mysql: false,
        });
    }
    if name == "default_storage_engine" {
        let v = match value.kind {
            TokenKind::Word | TokenKind::QuotedIdent => {
                String::from_utf8_lossy(&lex::ident_value(value.bytes(sql))).into_owned()
            }
            TokenKind::String => String::from_utf8(lex::string_value(
                value.bytes(sql),
                opts.no_backslash_escapes,
            )?)
            .ok()?,
            _ => return None,
        };
        return Some(Assign::Engine(if v.eq_ignore_ascii_case("default") {
            "InnoDB".to_owned()
        } else {
            v
        }));
    }
    if name == "innodb_lock_wait_timeout" {
        if word(value, sql).as_deref() == Some("default") {
            return Some(Assign::LockWait(None));
        }
        if value.kind != TokenKind::Number {
            return None;
        }
        let n: u64 = std::str::from_utf8(value.bytes(sql)).ok()?.parse().ok()?;
        // 0 is MariaDB's (fail at once); MySQL raises it to 1 with a
        // warning, so the persona decides in `engine_set`.
        return (0..=LOCK_WAIT_MAX)
            .contains(&n)
            .then_some(Assign::LockWait(Some(n)));
    }
    None
}

/// `SET NAMES` (the tokens after `NAMES`): a character set the engine
/// knows, written as a word or a string, and perhaps `COLLATE` with one of
/// its collations. `DEFAULT`, anything else and a collation of another
/// character set stay MariaDB's (its errors).
fn names(t: &[Token], sql: &[u8], opts: LexOptions) -> Option<Assign> {
    let text = |x: &Token| -> Option<String> {
        match x.kind {
            TokenKind::Word | TokenKind::QuotedIdent => {
                Some(String::from_utf8_lossy(&lex::ident_value(x.bytes(sql))).into_owned())
            }
            TokenKind::String => {
                String::from_utf8(lex::string_value(x.bytes(sql), opts.no_backslash_escapes)?).ok()
            }
            _ => None,
        }
    };
    let cs = text(t.first()?)?;
    if cs.eq_ignore_ascii_case("default") {
        return None;
    }
    let charset = crate::engine::define::charset_name(&cs)?;
    let collation = match t.get(1..) {
        Some([]) | None => None,
        Some([k, c]) if word(k, sql).as_deref() == Some("collate") => {
            let (name, of) = crate::engine::define::collation(&text(c)?)?;
            if of != charset {
                return None;
            }
            Some(name)
        }
        _ => return None,
    };
    Some(Assign::Names { charset, collation })
}

/// `SET character_set_* = cs` or `collation_connection = c` (SE1015): a
/// character set (collation) the engine knows, as a word or a string;
/// `character_set_results` also takes `NULL`. Anything else (`DEFAULT`, a
/// set the engine lacks) stays MariaDB's.
fn charset_var(var: &'static str, value: &Token, sql: &[u8], opts: LexOptions) -> Option<Assign> {
    let text = match value.kind {
        TokenKind::Word | TokenKind::QuotedIdent => {
            String::from_utf8_lossy(&lex::ident_value(value.bytes(sql))).into_owned()
        }
        TokenKind::String => String::from_utf8(lex::string_value(
            value.bytes(sql),
            opts.no_backslash_escapes,
        )?)
        .ok()?,
        _ => return None,
    };
    if var == "collation_connection" {
        let (name, of) = crate::engine::define::collation(&text)?;
        if !matches!(of, "utf8mb4" | "utf8mb3" | "latin1" | "ascii" | "binary") {
            return None;
        }
        return Some(Assign::Charset {
            var,
            charset: of,
            collation: Some(name),
        });
    }
    if value.kind == TokenKind::Word && text.eq_ignore_ascii_case("null") {
        return (var == "character_set_results").then_some(Assign::Charset {
            var,
            charset: "NULL",
            collation: None,
        });
    }
    if text.eq_ignore_ascii_case("default") {
        return None;
    }
    // Only the sets the gateway reads and converts text of (SE1012,
    // SE1013); the servers refuse `ucs2`, `utf16` and `utf32` for a client.
    let charset = crate::engine::define::charset_name(&text)
        .filter(|c| matches!(*c, "utf8mb4" | "utf8mb3" | "latin1" | "ascii" | "binary"))?;
    Some(Assign::Charset {
        var,
        charset,
        collation: None,
    })
}

/// The collation `SET NAMES cs` gives without `COLLATE`: the session's
/// `character_set_collations` entry for `cs` (MariaDB 11.8 reads it),
/// else the character set's default.
fn names_collation(charset: &str, mapping: Option<&str>) -> String {
    mapping
        .into_iter()
        .flat_map(|m| m.split(','))
        .filter_map(|p| p.split_once('='))
        .find(|(c, _)| c.trim().eq_ignore_ascii_case(charset))
        .map_or_else(
            || crate::engine::define::default_collation(charset).to_owned(),
            |(_, coll)| coll.trim().to_ascii_lowercase(),
        )
}

/// `SET SESSION TRANSACTION` characteristics (the tokens after
/// `TRANSACTION`).
fn transaction(t: &[Token], sql: &[u8]) -> Option<Vec<Assign>> {
    let words: Vec<String> = t
        .iter()
        .map(|x| {
            if x.kind == TokenKind::Punct && x.bytes(sql) == b"," {
                Some(",".to_owned())
            } else {
                word(x, sql)
            }
        })
        .collect::<Option<_>>()?;
    let mut out = Vec::new();
    for part in words.split(|w| w == ",") {
        let p: Vec<&str> = part.iter().map(String::as_str).collect();
        let a = match p.as_slice() {
            ["isolation", "level", rest @ ..] => {
                let v = match rest {
                    ["read", "uncommitted"] => "READ-UNCOMMITTED",
                    ["read", "committed"] => "READ-COMMITTED",
                    ["repeatable", "read"] => "REPEATABLE-READ",
                    ["serializable"] => "SERIALIZABLE",
                    _ => return None,
                };
                Assign::Var {
                    names: ISOLATION.to_vec(),
                    value: v.to_owned(),
                }
            }
            ["read", "only"] => Assign::Var {
                names: READ_ONLY.to_vec(),
                value: "ON".to_owned(),
            },
            ["read", "write"] => Assign::Var {
                names: READ_ONLY.to_vec(),
                value: "OFF".to_owned(),
            },
            _ => return None,
        };
        out.push(a);
    }
    (!out.is_empty()).then_some(out)
}

/// Every database of the tenant is on the engine.
fn all_engine(cat: &TenantCatalog) -> bool {
    // A tenant with no database yet counts: every new database is an
    // engine database.
    let engine = catalog::of(cat);
    cat.databases
        .iter()
        .all(|d| engine.is_some_and(|e| e.dbs.contains(&d.db_id)))
}

/// The engine `SET default_storage_engine = <written>` names, as the
/// port's server names it; `None` for one it doesn't have (1286). Observed
/// on MariaDB 11.8 (`InnoDB`, `MyISAM`, `MEMORY` (`HEAP`), `Aria`, `CSV`)
/// and MySQL 8.4 (`InnoDB`, `MyISAM`, `MEMORY`, `CSV`, `ARCHIVE`,
/// `BLACKHOLE`, `MRG_MYISAM`). A table created under one is still made as
/// the engine substitution rules say.
pub(super) fn storage_engine(written: &str, mysql: bool) -> Option<&'static str> {
    let both: &[(&str, &'static str)] = &[
        ("innodb", "InnoDB"),
        ("myisam", "MyISAM"),
        ("memory", "MEMORY"),
        ("heap", "MEMORY"),
        ("csv", "CSV"),
    ];
    let maria: &[(&str, &'static str)] = &[("aria", "Aria")];
    let my: &[(&str, &'static str)] = &[
        ("archive", "ARCHIVE"),
        ("blackhole", "BLACKHOLE"),
        ("mrg_myisam", "MRG_MYISAM"),
        ("merge", "MRG_MYISAM"),
    ];
    let w = written.to_ascii_lowercase();
    both.iter()
        .chain(if mysql { my } else { maria })
        .find(|(n, _)| *n == w)
        .map(|(_, e)| *e)
}

impl PassSession {
    /// A `SET` the gateway keeps (see the module docs): `Some` once
    /// answered, `None` when MariaDB still answers it.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn engine_set(
        &mut self,
        cx: &mut ExecCtx<'_>,
        cat: &TenantCatalog,
        sql: &[u8],
        more: bool,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        if self.backend_in_txn() || !all_engine(cat) {
            return Ok(None);
        }
        let lex = self.reading_lex();
        let Some(assigns) = parse(sql, lex) else {
            return Ok(None);
        };
        let open = self.eng.txn.is_open();
        if open && assigns.iter().any(Assign::transactional) {
            return Ok(None);
        }
        if let Some(on) = assigns.iter().filter_map(Assign::autocommit).next_back() {
            if let Some(ph) = self.eng.txn.xa_phase() {
                // Inside an XA branch turning autocommit on (from off) would
                // commit: 1399 with the branch's state, as both servers
                // answer. Turning it off, or on while on, is kept.
                if on && self.engine_vars(cx).autocommit_off {
                    let e = crate::engine::session::xa_rmfail(ph.name());
                    return self.fail(out, &e).await.map(Some);
                }
            } else if on
                && open
                && self.engine_vars(cx).autocommit_off
                && let Err(e) = self.engine_implicit_commit().await
            {
                // Turning autocommit on (from off) commits.
                return self.fail(out, &e).await.map(Some);
            }
        }
        // Each persona's own variables, and `sql_mode` as each reads it.
        let on_mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
        if on_mysql && assigns.contains(&Assign::LockWait(Some(0))) {
            return Ok(None);
        }
        let mut new_sql_mode: Option<(Option<String>, String)> = None;
        let mut engine: Option<&'static str> = None;
        // 3306's rewrite turned the client's value (`DEFAULT`, a list) into
        // the backend's and noted the client's view: keep that view, which
        // the backend text can't give back (`ONLY_FULL_GROUP_BY`).
        let pending = if on_mysql {
            self.bs(cx).vars_mut().pending_sql_mode.take()
        } else {
            None
        };
        for a in &assigns {
            match a {
                Assign::Engine(written) => {
                    let Some(e) = storage_engine(written, on_mysql) else {
                        let e = sprig_common::SprigError::standard(
                            1286,
                            *b"42000",
                            format!("Unknown storage engine '{written}'"),
                        );
                        return self.fail(out, &e).await.map(Some);
                    };
                    engine = Some(e);
                }
                Assign::PersonaVar { mysql, .. } if *mysql != on_mysql => return Ok(None),
                Assign::SqlModeDefault => {
                    // What a new session starts with.
                    new_sql_mode = Some(if on_mysql {
                        let m = sprig_sql::compat::sqlmode::MYSQL84_DEFAULT;
                        (Some(m.render()), m.backend())
                    } else {
                        (None, super::sessvars::default_sql_mode(false).to_owned())
                    });
                }
                Assign::SqlMode(text) => {
                    new_sql_mode = Some(if on_mysql {
                        if let Some((view, backend)) = &pending
                            && sprig_sql::compat::sqlmode::same_modes(backend, text)
                        {
                            (Some(view.clone()), backend.clone())
                        } else {
                            match sprig_sql::compat::sqlmode::parse_mysql(text) {
                                Ok(m) => (Some(m.render()), m.backend()),
                                Err(_) => return Ok(None),
                            }
                        }
                    } else {
                        match mariadb_mode(text) {
                            Some(m) => (None, m),
                            None => return Ok(None),
                        }
                    });
                }
                _ => {}
            }
        }
        let mut changes = Vec::new();
        {
            let bs = self.bs(cx);
            if let Some((client, backend)) = &new_sql_mode {
                bs.vars_mut()
                    .vars
                    .insert("sql_mode".to_owned(), backend.clone());
                if on_mysql {
                    bs.vars_mut().client_sql_mode.clone_from(client);
                }
            }
            for a in &assigns {
                match a {
                    Assign::Var { names, value } => {
                        for n in names {
                            bs.vars_mut().vars.insert((*n).to_owned(), value.clone());
                        }
                        changes.push(SessionChange::SystemVariable {
                            name: Bytes::from_static(names[0].as_bytes()),
                            value: Bytes::from(value.clone()),
                        });
                    }
                    Assign::Names { charset, collation } => {
                        let coll = collation.clone().unwrap_or_else(|| {
                            names_collation(
                                charset,
                                bs.vars()
                                    .vars
                                    .get("character_set_collations")
                                    .map(String::as_str),
                            )
                        });
                        for (n, v) in [
                            ("character_set_client", (*charset).to_owned()),
                            ("character_set_connection", (*charset).to_owned()),
                            ("character_set_results", (*charset).to_owned()),
                            ("collation_connection", coll),
                        ] {
                            bs.vars_mut().vars.insert(n.to_owned(), v.clone());
                            changes.push(SessionChange::SystemVariable {
                                name: Bytes::from_static(n.as_bytes()),
                                value: Bytes::from(v),
                            });
                        }
                    }
                    Assign::Charset {
                        var,
                        charset,
                        collation,
                    } => {
                        let mut set = vec![(*var, (*charset).to_owned())];
                        match *var {
                            "character_set_connection" => set.push((
                                "collation_connection",
                                names_collation(
                                    charset,
                                    bs.vars()
                                        .vars
                                        .get("character_set_collations")
                                        .map(String::as_str),
                                ),
                            )),
                            "collation_connection" => {
                                set = vec![
                                    (
                                        "collation_connection",
                                        collation.clone().unwrap_or_default(),
                                    ),
                                    ("character_set_connection", (*charset).to_owned()),
                                ];
                            }
                            _ => {}
                        }
                        for (n, v) in set {
                            bs.vars_mut().vars.insert(n.to_owned(), v.clone());
                            changes.push(SessionChange::SystemVariable {
                                name: Bytes::from_static(n.as_bytes()),
                                value: Bytes::from(v),
                            });
                        }
                    }
                    Assign::Gateway { name, value } => {
                        bs.vars_mut()
                            .gateway_vars
                            .insert((*name).to_owned(), value.clone());
                    }
                    Assign::PersonaVar { name, value, .. } => {
                        bs.vars_mut().vars.insert((*name).to_owned(), value.clone());
                    }
                    Assign::Engine(_) => {
                        let v = engine.unwrap_or("InnoDB");
                        bs.vars_mut()
                            .vars
                            .insert("default_storage_engine".to_owned(), v.to_owned());
                        changes.push(SessionChange::SystemVariable {
                            name: Bytes::from_static(b"default_storage_engine"),
                            value: Bytes::from_static(v.as_bytes()),
                        });
                    }
                    Assign::SqlMode(_) | Assign::SqlModeDefault | Assign::LockWait(_) => {}
                }
            }
        }
        // From here on MySQL reports the results character set's
        // collation, not the handshake's.
        if assigns.iter().any(|a| {
            matches!(a, Assign::Names { .. })
                || matches!(a, Assign::Charset { var, .. } if *var == "character_set_results")
        }) {
            self.eng.results_set = true;
        }
        // The login's character set is settled: the session named its own
        // (with no MariaDB, nothing else settles it; SE1015).
        if assigns
            .iter()
            .any(|a| matches!(a, Assign::Names { .. } | Assign::Charset { .. }))
        {
            self.bs(cx).vars_mut().login_charset = None;
        }
        for a in &assigns {
            if let Assign::LockWait(n) = a {
                self.eng.lock_wait = *n;
                changes.push(SessionChange::SystemVariable {
                    name: Bytes::from_static(b"innodb_lock_wait_timeout"),
                    value: Bytes::from(n.map_or_else(|| "50".to_owned(), |n| n.to_string())),
                });
            }
        }
        // The engine path reads the variables again.
        self.eng.stale();
        let sv = self.engine_vars(cx);
        let mut status = self.engine_status(&sv);
        if more {
            status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        let mut ok = OkPacket::new(status);
        ok.set_session_changes(&changes);
        out.ok(ok).await?;
        Ok(Some(Step {
            errored: false,
            status: Some(status),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(sql: &str) -> Option<Vec<Assign>> {
        parse(sql.as_bytes(), LexOptions::mariadb())
    }

    fn var(names: &[&'static str], value: &str) -> Assign {
        Assign::Var {
            names: names.to_vec(),
            value: value.to_owned(),
        }
    }

    #[test]
    fn switches_and_scopes() {
        assert_eq!(
            p("SET autocommit=0"),
            Some(vec![var(&["autocommit"], "OFF")])
        );
        assert_eq!(
            p("set session foreign_key_checks = ON, @@session.unique_checks := false;"),
            Some(vec![
                var(&["foreign_key_checks"], "ON"),
                var(&["unique_checks"], "OFF")
            ])
        );
        assert_eq!(
            p("SET @@autocommit = 1"),
            Some(vec![var(&["autocommit"], "ON")])
        );
        assert_eq!(
            p("SET LOCAL sql_notes = TRUE"),
            Some(vec![var(&["sql_notes"], "ON")])
        );
    }

    #[test]
    fn default_storage_engine_as_each_server_names_it() {
        assert_eq!(
            p("SET default_storage_engine = MyISAM"),
            Some(vec![Assign::Engine("MyISAM".into())])
        );
        assert_eq!(
            p("SET SESSION default_storage_engine = 'heap'"),
            Some(vec![Assign::Engine("heap".into())])
        );
        assert_eq!(
            p("SET default_storage_engine = DEFAULT"),
            Some(vec![Assign::Engine("InnoDB".into())])
        );
        assert_eq!(storage_engine("heap", false), Some("MEMORY"));
        assert_eq!(storage_engine("aria", false), Some("Aria"));
        assert_eq!(storage_engine("aria", true), None);
        assert_eq!(storage_engine("archive", true), Some("ARCHIVE"));
        assert_eq!(storage_engine("archive", false), None);
        assert_eq!(storage_engine("foo", true), None);
    }

    #[test]
    fn isolation_and_read_only() {
        assert_eq!(
            p("SET SESSION transaction_isolation = 'read-committed'"),
            Some(vec![var(ISOLATION, "READ-COMMITTED")])
        );
        assert_eq!(
            p("SET tx_isolation='SERIALIZABLE'"),
            Some(vec![var(
                &["tx_isolation", "transaction_isolation"],
                "SERIALIZABLE"
            )])
        );
        assert_eq!(
            p("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"),
            Some(vec![
                var(ISOLATION, "REPEATABLE-READ"),
                var(READ_ONLY, "ON")
            ])
        );
        assert_eq!(
            p("SET transaction_read_only = OFF"),
            Some(vec![var(READ_ONLY, "OFF")])
        );
    }

    #[test]
    fn lock_wait() {
        assert_eq!(
            p("SET innodb_lock_wait_timeout=3"),
            Some(vec![Assign::LockWait(Some(3))])
        );
        assert_eq!(
            p("SET SESSION innodb_lock_wait_timeout = DEFAULT"),
            Some(vec![Assign::LockWait(None)])
        );
        assert_eq!(
            p("SET innodb_lock_wait_timeout=0"),
            Some(vec![Assign::LockWait(Some(0))])
        );
        assert_eq!(p("SET innodb_lock_wait_timeout=1073741825"), None);
    }

    #[test]
    fn set_names() {
        let n = |cs: &'static str, c: Option<&str>| {
            Some(vec![Assign::Names {
                charset: cs,
                collation: c.map(str::to_owned),
            }])
        };
        assert_eq!(p("SET NAMES utf8mb4"), n("utf8mb4", None));
        assert_eq!(p("SET NAMES 'utf8'"), n("utf8mb3", None));
        assert_eq!(
            p("SET NAMES latin1 COLLATE 'latin1_bin'"),
            n("latin1", Some("latin1_bin"))
        );
        assert_eq!(p("SET NAMES DEFAULT"), None);
        assert_eq!(p("SET NAMES latin1 COLLATE utf8mb4_bin"), None);
        assert_eq!(p("SET NAMES nope"), None);
        assert_eq!(
            names_collation(
                "utf8mb4",
                Some("utf8mb3=utf8mb3_general_ci,utf8mb4=utf8mb4_bin")
            ),
            "utf8mb4_bin"
        );
        assert_eq!(names_collation("latin1", None), "latin1_swedish_ci");
    }

    #[test]
    fn set_character_set_variables() {
        let c = |var: &'static str, charset: &'static str, coll: Option<&str>| Assign::Charset {
            var,
            charset,
            collation: coll.map(str::to_owned),
        };
        assert_eq!(
            p("SET character_set_client = latin1"),
            Some(vec![c("character_set_client", "latin1", None)])
        );
        assert_eq!(
            p("SET SESSION character_set_results = NULL, character_set_connection = 'utf8'"),
            Some(vec![
                c("character_set_results", "NULL", None),
                c("character_set_connection", "utf8mb3", None)
            ])
        );
        assert_eq!(
            p("SET @@collation_connection = latin1_bin"),
            Some(vec![c(
                "collation_connection",
                "latin1",
                Some("latin1_bin")
            )])
        );
        // NULL only for the results; DEFAULT and unknown sets stay MariaDB's.
        assert_eq!(p("SET character_set_client = NULL"), None);
        assert_eq!(p("SET character_set_results = DEFAULT"), None);
        assert_eq!(p("SET character_set_client = gbk"), None);
        assert_eq!(p("SET character_set_results = latin2"), None);
    }

    #[test]
    fn modes_and_zones() {
        assert_eq!(
            mariadb_mode("strict_trans_tables,,ANSI_QUOTES"),
            Some("ANSI_QUOTES,STRICT_TRANS_TABLES".into())
        );
        assert_eq!(mariadb_mode(""), Some(String::new()));
        assert_eq!(mariadb_mode("TRADITIONAL"), None);
        // SE766: `DEFAULT` is the server's default, kept here (before: off
        // to MariaDB, 39960 on an engine-only tenant).
        assert_eq!(
            p("SET sql_mode = DEFAULT"),
            Some(vec![Assign::SqlModeDefault])
        );
        assert_eq!(
            p("SET SESSION sql_mode=default, time_zone = '+00:00'"),
            Some(vec![Assign::SqlModeDefault, var(&["time_zone"], "+00:00")])
        );
        assert!(super::super::sessvars::default_sql_mode(true).starts_with("ONLY_FULL_GROUP_BY"));
        assert!(super::super::sessvars::default_sql_mode(false).starts_with("STRICT_TRANS_TABLES"));
        assert_eq!(time_zone("+5:30"), Some("+05:30".into()));
        assert_eq!(time_zone("-12:00"), Some("-12:00".into()));
        assert_eq!(time_zone("+14:01"), None);
        assert_eq!(time_zone("system"), Some("SYSTEM".into()));
        assert_eq!(time_zone("Europe/Paris"), None);
        assert_eq!(
            p("SET SESSION sql_mode = 'ANSI_QUOTES', time_zone = '+00:00'"),
            Some(vec![
                Assign::SqlMode("ANSI_QUOTES".into()),
                var(&["time_zone"], "+00:00")
            ])
        );
        assert_eq!(
            p("SET SQL_SELECT_LIMIT=DEFAULT, wait_timeout = 600"),
            Some(vec![
                var(&["sql_select_limit"], "18446744073709551615"),
                Assign::Gateway {
                    name: "wait_timeout",
                    value: "600".into()
                }
            ])
        );
    }

    #[test]
    fn left_to_mariadb() {
        for s in [
            "SET GLOBAL autocommit = 0",
            "SET @@global.autocommit = 0",
            "SET @x = 1",
            "SET NAMES utf8mb4, autocommit = 0",
            "SET autocommit = 'ON'",
            "SET autocommit = 2",
            "SET autocommit = 1 + 0",
            "SET sql_mode = CONCAT('A', 'NSI')",
            "SET time_zone = @tz",
            "SET wait_timeout = 0",
            "SET transaction_isolation = 'READ COMMITTED'",
            "SET @@transaction_isolation = 'READ-COMMITTED'",
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET GLOBAL TRANSACTION READ ONLY",
            "SET autocommit = 0, sql_mode = CONCAT('')",
            "SET autocommit",
            "SELECT 1",
        ] {
            assert_eq!(p(s), None, "{s}");
        }
    }
}
