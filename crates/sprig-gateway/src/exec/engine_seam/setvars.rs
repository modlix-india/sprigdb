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
//! | `SET [SESSION] sql_mode = '...' \| DEFAULT` | 3306: MySQL 8.4's rules (the client's view, and the backend value); 3307: MariaDB's names, a combination mode with the members it sets, as MariaDB shows them (`ORACLE`, `MSSQL`, `MAXDB` refused: 39960; SE1171); a bad name: 1231; `DEFAULT`: the server's default, a new session's value |
//! | `SET [SESSION] time_zone = 'SYSTEM' \| '+HH:MM'` (-12:00 to +14:00) | as the servers show it |
//! | `SET sql_select_limit = n \| DEFAULT` (SE1561) | as is; a string, fraction, `NULL` or word: 1232; `-n`: 0 with 1292 |
//! | `SET auto_increment_increment \| auto_increment_offset = n \| DEFAULT` (SE1566) | as is (1 to 65535, else the nearest with 1292): the engine's `AUTO_INCREMENT` step |
//! | `SET sql_auto_is_null = 1`, `sql_quote_show_create = 0`, `session_track_state_change = ON`, `session_track_transaction_info = STATE \| CHARACTERISTICS`, `NAMES cs COLLATE c` of a collation the engine lacks (SE1563) | refused (39960), nothing set |
//! | `SET wait_timeout \| interactive_timeout \| net_read_timeout \| net_write_timeout \| lock_wait_timeout = n \| DEFAULT` | the gateway's own (backend connections keep theirs); `lock_wait_timeout` is how long engine DDL waits for the tables' users (SE1180) |
//! | `SET group_concat_max_len = n`, `max_execution_time = n \| DEFAULT` (3306), `max_statement_time = x \| DEFAULT` (3307) | as is (SE1562); the other port's variable: 1193 |
//! | `SET default_week_format = 0..7 \| DEFAULT`, `div_precision_increment = 0..30 \| DEFAULT` (SE1377) | as is |
//! | `SET max_recursive_iterations = n \| DEFAULT` (3307; 3306's `cte_max_recursion_depth` arrives under this name) | as is (`WITH RECURSIVE`'s limit) |
//! | `SET [SESSION] default_storage_engine = e \| 'e' \| DEFAULT` | the port's server's name for it; an engine that server lacks: 1286 |
//! | `SET [SESSION] block_encryption_mode = 'aes-128-cbc' \| n \| DEFAULT` (ER-923) | the mode's name, lower case (a number: the mode at that place in the port's server's list); a mode that server lacks: 1231, a fraction: 1232 |
//! | `SET NAMES cs [COLLATE c]` (a character set the engine knows) | `character_set_client`, `_connection`, `_results`, `collation_connection` (without `COLLATE`: the session's `character_set_collations` entry, else the default) |
//! | `SET character_set_client \| character_set_results = cs` (a character set the engine knows; `_results` also `NULL`), `SET character_set_connection = cs` (with `collation_connection` as `SET NAMES cs` gives it), `SET collation_connection = c` (with its character set) (SE1015) | as is; `NULL` as `NULL` |
//! | `SET session_track_schema \| session_track_state_change \| session_track_transaction_info \| session_track_system_variables = v` (SE1174) | the client's own values (the gateway's tracking goes on); MariaDB's list sorted; a value the server refuses: 1231 |
//! | `SET CHARACTER SET cs` / `SET CHARSET cs` (SE1174) | client and results `cs`; the connection the database's character set |
//! | a list of the above with `NAMES`, `CHARACTER SET`, expressions (`CONCAT(@@sql_mode, ...)`) or user variables (SE1173) | every expression run as `SELECT e` on the engine from the values before the statement, then the whole list kept as literals; a failure keeps nothing |
//!
//! Switches: `autocommit`, `foreign_key_checks`, `unique_checks`,
//! `sql_notes`, `sql_warnings`, `sql_safe_updates`, `sql_auto_is_null`,
//! `sql_big_selects`, `sql_quote_show_create`, `big_tables`,
//! `innodb_snapshot_isolation` (the next engine transaction's rule; the
//! inheritance and type layers turn it off around their plans).
//!
//! Anything else still goes to MariaDB as before: other variables, a
//! quoted switch value, a value the servers would refuse
//! or adjust with a warning (their exact errors and warnings stay theirs),
//! `GLOBAL`, user variables, `SET NAMES DEFAULT`. So do the isolation and
//! read-only variables with `@@` and no scope (MySQL then sets the next
//! transaction only). Inside a transaction the session's values change
//! for the next ones (SE1382).
//!
//! The value goes into the session's variables (`PassSession::sv_init`),
//! where the engine path reads it. The OK reports each variable in session
//! tracking, as MariaDB's did.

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
/// `lock_wait_timeout` is how long the engine's definition changes wait for
/// the statements and transactions using their tables (SE1180).
const GATEWAY_TIMEOUTS: &[&str] = &[
    "wait_timeout",
    "interactive_timeout",
    "net_read_timeout",
    "net_write_timeout",
    "lock_wait_timeout",
];

/// MariaDB 11.8's `sql_mode` names, in the order it shows them: the
/// members and the combination modes, which it shows as names of their
/// own beside the members they set (observed on mariadb:11.8, SE1171).
const MARIADB_MODES: &[&str] = &[
    "REAL_AS_FLOAT",
    "PIPES_AS_CONCAT",
    "ANSI_QUOTES",
    "IGNORE_SPACE",
    "IGNORE_BAD_TABLE_OPTIONS",
    "ONLY_FULL_GROUP_BY",
    "NO_UNSIGNED_SUBTRACTION",
    "NO_DIR_IN_CREATE",
    "POSTGRESQL",
    "ORACLE",
    "MSSQL",
    "DB2",
    "MAXDB",
    "NO_KEY_OPTIONS",
    "NO_TABLE_OPTIONS",
    "NO_FIELD_OPTIONS",
    "MYSQL323",
    "MYSQL40",
    "ANSI",
    "NO_AUTO_VALUE_ON_ZERO",
    "NO_BACKSLASH_ESCAPES",
    "STRICT_TRANS_TABLES",
    "STRICT_ALL_TABLES",
    "NO_ZERO_IN_DATE",
    "NO_ZERO_DATE",
    "ALLOW_INVALID_DATES",
    "ERROR_FOR_DIVISION_BY_ZERO",
    "TRADITIONAL",
    "NO_AUTO_CREATE_USER",
    "HIGH_NOT_PRECEDENCE",
    "NO_ENGINE_SUBSTITUTION",
    "PAD_CHAR_TO_FULL_LENGTH",
    "EMPTY_STRING_IS_NULL",
    "SIMULTANEOUS_ASSIGNMENT",
    "TIME_ROUND_FRACTIONAL",
];

/// MariaDB's combination modes and the members each sets (MariaDB's
/// `sql_mode` documentation, checked against mariadb:11.8).
const MARIADB_COMBOS: &[(&str, &[&str])] = &[
    (
        "ANSI",
        &[
            "REAL_AS_FLOAT",
            "PIPES_AS_CONCAT",
            "ANSI_QUOTES",
            "IGNORE_SPACE",
        ],
    ),
    (
        "DB2",
        &[
            "PIPES_AS_CONCAT",
            "ANSI_QUOTES",
            "IGNORE_SPACE",
            "NO_KEY_OPTIONS",
            "NO_TABLE_OPTIONS",
            "NO_FIELD_OPTIONS",
        ],
    ),
    (
        "MAXDB",
        &[
            "PIPES_AS_CONCAT",
            "ANSI_QUOTES",
            "IGNORE_SPACE",
            "NO_KEY_OPTIONS",
            "NO_TABLE_OPTIONS",
            "NO_FIELD_OPTIONS",
            "NO_AUTO_CREATE_USER",
        ],
    ),
    (
        "MSSQL",
        &[
            "PIPES_AS_CONCAT",
            "ANSI_QUOTES",
            "IGNORE_SPACE",
            "NO_KEY_OPTIONS",
            "NO_TABLE_OPTIONS",
            "NO_FIELD_OPTIONS",
        ],
    ),
    ("MYSQL323", &["HIGH_NOT_PRECEDENCE"]),
    ("MYSQL40", &["HIGH_NOT_PRECEDENCE"]),
    (
        "ORACLE",
        &[
            "PIPES_AS_CONCAT",
            "ANSI_QUOTES",
            "IGNORE_SPACE",
            "NO_KEY_OPTIONS",
            "NO_TABLE_OPTIONS",
            "NO_FIELD_OPTIONS",
            "NO_AUTO_CREATE_USER",
            "SIMULTANEOUS_ASSIGNMENT",
        ],
    ),
    (
        "POSTGRESQL",
        &[
            "PIPES_AS_CONCAT",
            "ANSI_QUOTES",
            "IGNORE_SPACE",
            "NO_KEY_OPTIONS",
            "NO_TABLE_OPTIONS",
            "NO_FIELD_OPTIONS",
        ],
    ),
    (
        "TRADITIONAL",
        &[
            "STRICT_TRANS_TABLES",
            "STRICT_ALL_TABLES",
            "NO_ZERO_IN_DATE",
            "NO_ZERO_DATE",
            "ERROR_FOR_DIVISION_BY_ZERO",
            "NO_AUTO_CREATE_USER",
            "NO_ENGINE_SUBSTITUTION",
        ],
    ),
];

/// Modes the engine doesn't implement (SE1171, SE1177): what each would
/// need. A combination mode that sets one is refused with it (`MYSQL323`
/// and `MYSQL40` set `HIGH_NOT_PRECEDENCE`).
const MARIADB_UNSUPPORTED: &[(&str, &str)] = &[
    (
        "HIGH_NOT_PRECEDENCE",
        "sql_mode HIGH_NOT_PRECEDENCE (NOT binding as tightly as !)",
    ),
    (
        "PAD_CHAR_TO_FULL_LENGTH",
        "sql_mode PAD_CHAR_TO_FULL_LENGTH (CHAR values read with their trailing spaces)",
    ),
    (
        "EMPTY_STRING_IS_NULL",
        "sql_mode EMPTY_STRING_IS_NULL (the empty string literal read as NULL)",
    ),
    (
        "SIMULTANEOUS_ASSIGNMENT",
        "sql_mode SIMULTANEOUS_ASSIGNMENT (UPDATE assignments all reading the row before the update)",
    ),
    (
        "ORACLE",
        "sql_mode ORACLE (MariaDB's Oracle dialect: PL/SQL blocks, Oracle data types and functions)",
    ),
    (
        "MSSQL",
        "sql_mode MSSQL (MariaDB's subset of SQL Server's language)",
    ),
    (
        "MAXDB",
        "sql_mode MAXDB (TIMESTAMP columns created as DATETIME)",
    ),
];

/// Why a MariaDB `sql_mode` value isn't kept.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ModeError {
    /// A name MariaDB doesn't know: its 1231, naming it.
    Bad(String),
    /// A combination mode the engine doesn't implement: what it needs.
    Unsupported(&'static str),
}

/// A MariaDB `sql_mode` value as MariaDB shows it: members and combination
/// modes (each with the members it sets) in its order, upper case.
fn mariadb_mode(v: &str) -> std::result::Result<String, ModeError> {
    let mut set = Vec::new();
    let pos = |name: &str| MARIADB_MODES.iter().position(|m| *m == name);
    for item in v.split(',') {
        if item.is_empty() {
            continue;
        }
        let Some(i) = MARIADB_MODES
            .iter()
            .position(|m| m.eq_ignore_ascii_case(item))
        else {
            return Err(ModeError::Bad(item.to_owned()));
        };
        set.push(i);
        if let Some((_, members)) = MARIADB_COMBOS.iter().find(|(c, _)| *c == MARIADB_MODES[i]) {
            set.extend(members.iter().filter_map(|m| pos(m)));
        }
    }
    if let Some((_, why)) = MARIADB_UNSUPPORTED
        .iter()
        .find(|(c, _)| pos(c).is_some_and(|p| set.contains(&p)))
    {
        return Err(ModeError::Unsupported(why));
    }
    set.sort_unstable();
    set.dedup();
    Ok(set
        .into_iter()
        .map(|i| MARIADB_MODES[i])
        .collect::<Vec<_>>()
        .join(","))
}

/// The 1231 both servers answer for a value a variable doesn't take.
fn bad_value(var: &str, value: &str) -> sprig_common::SprigError {
    sprig_common::SprigError::standard(
        1231,
        *b"42000",
        format!("Variable '{var}' can't be set to the value of '{value}'"),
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

/// `sql_select_limit`'s default (no limit) on both servers.
pub(super) const SELECT_LIMIT_MAX: &str = "18446744073709551615";

/// What MariaDB keeps for a `sql_select_limit` past the largest value
/// (observed on mariadb:11.8); MySQL refuses it with 1232.
const OVERFLOW: &str = "9223372036854775807";

/// The persona whose server alone has `var` (`Some(true)`: MySQL's).
fn persona_only(var: &str) -> Option<bool> {
    match var {
        "max_execution_time" => Some(true),
        "max_statement_time" => Some(false),
        _ => None,
    }
}

/// A negative whole number for `name` (`SET v = -n`): the value kept and
/// the 1292 warning, as each server answers; `None` for a variable that
/// doesn't take one this way.
fn negative(name: &str, written: &str) -> Option<Assign> {
    let (var, value, warn): (&'static str, &str, bool) = match name {
        "sql_select_limit" => ("sql_select_limit", "0", true),
        "max_execution_time" => ("max_execution_time", "0", true),
        "max_statement_time" => ("max_statement_time", "0.000000", true),
        "auto_increment_increment" => ("auto_increment_increment", "1", true),
        "auto_increment_offset" => ("auto_increment_offset", "1", true),
        _ => return None,
    };
    Some(Assign::Truncated {
        var,
        value: value.to_owned(),
        written: warn.then(|| format!("-{written}")),
    })
}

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
    /// `SET CHARACTER SET cs` (`CHARSET cs`): the client's and the
    /// results' character set; the connection's becomes the database's
    /// (SE1174).
    CharacterSet(&'static str),
    /// A gateway-owned variable set to `DEFAULT`: the client's own value
    /// goes, and reads answer the server's default again.
    GatewayDefault(&'static str),
    /// `block_encryption_mode` (ER-923): the value as written (a name,
    /// or with `number` the digits of a number); each persona checks it
    /// against its own modes.
    BlockMode {
        /// The value as written.
        written: String,
        /// It was written as a number.
        number: bool,
    },
    /// A value the variable doesn't take: both servers' 1231 (SE1174).
    Bad {
        /// The variable.
        var: &'static str,
        /// The value as written.
        value: String,
    },
    /// A value of the wrong type (a string, a fraction, `NULL` or a word
    /// for a whole number): both servers' 1232 (SE1561).
    BadType(&'static str),
    /// A value whose behaviour the engine doesn't have: refused (39960)
    /// rather than kept and ignored (SE1563).
    Unsupported(String),
    /// A collation MySQL 8.4 doesn't have, on the MySQL port (MariaDB's
    /// `uca1400` and `nopad` collations): its 1273, as written (SE2397).
    UnknownCollation(String),
    /// A value out of the variable's range, kept as the nearest one it
    /// takes, with the server's 1292 warning when it gives one (SE1561).
    Truncated {
        /// The variable, as reported.
        var: &'static str,
        /// The value kept.
        value: String,
        /// The value as written, for the warning (`None`: no warning).
        written: Option<String>,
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
    let mut out = Vec::new();
    let mut i = 1;
    loop {
        // `NAMES ...` and `CHARACTER SET cs` / `CHARSET cs` anywhere in the
        // list (SE1173): up to the next comma.
        let lead = word(t.get(i)?, sql);
        let charset_item = lead.as_deref() == Some("charset")
            || (lead.as_deref() == Some("character")
                && t.get(i + 1).and_then(|x| word(x, sql)).as_deref() == Some("set"));
        if lead.as_deref() == Some("names") || charset_item {
            let from = i + if lead.as_deref() == Some("character") {
                2
            } else {
                1
            };
            let end = (from..t.len())
                .find(|&j| t[j].kind == TokenKind::Punct && t[j].bytes(sql) == b",")
                .unwrap_or(t.len());
            out.push(if charset_item {
                character_set(t.get(from..end)?, sql, opts)?
            } else {
                names(t.get(from..end)?, sql, opts)?
            });
            if end == t.len() {
                return Some(out);
            }
            i = end + 1;
            continue;
        }
        let (name, plain_sysvar) = target(&t, sql, &mut i)?;
        let op = t.get(i)?;
        if !(op.kind == TokenKind::Op && matches!(op.bytes(sql), b"=" | b":=")) {
            return None;
        }
        let value = t.get(i + 1)?;
        // A variable's value (`= @@session.x`, `= @v`) is an expression:
        // computed first (`items`), then read as the literal it gives, as
        // both servers take it (SE2013).
        if matches!(value.kind, TokenKind::SysVar | TokenKind::UserVar) {
            return None;
        }
        // `-n` for a variable that keeps its nearest value (SE1561).
        let minus = value.kind == TokenKind::Op
            && value.bytes(sql) == b"-"
            && t.get(i + 2).is_some_and(|n| n.kind == TokenKind::Number);
        let a = if minus {
            let n = String::from_utf8_lossy(t[i + 2].bytes(sql)).into_owned();
            i += 3;
            // `block_encryption_mode`: the servers' 1231 naming it (ER-923).
            if name == "block_encryption_mode" {
                Assign::BlockMode {
                    written: format!("-{n}"),
                    number: true,
                }
            } else {
                negative(&name, &n)?
            }
        } else {
            i += 2;
            assignment(&name, value, sql, opts)?
        };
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
        let v = switch(value, sql)?;
        // What the engine doesn't do (SE1563): refused, never kept and
        // ignored. The other value is each server's default.
        match (*n, v) {
            ("sql_auto_is_null", "ON") => {
                return Some(Assign::Unsupported(
                    "sql_auto_is_null = 1 (`auto_increment_column IS NULL` finding the last inserted row)"
                        .to_owned(),
                ));
            }
            ("sql_quote_show_create", "OFF") => {
                return Some(Assign::Unsupported(
                    "sql_quote_show_create = 0 (SHOW CREATE without quoted names)".to_owned(),
                ));
            }
            _ => {}
        }
        return Some(Assign::Var {
            names: vec![*n],
            value: v.to_owned(),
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
        // A name written as a word (`SET sql_mode = ansi`) as both servers
        // take it.
        if value.kind == TokenKind::Word {
            return Some(Assign::SqlMode(
                String::from_utf8_lossy(value.bytes(sql)).into_owned(),
            ));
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
    if let Some(a) = session_track(name, value, sql, opts) {
        return Some(a);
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
    // The rows a top-level `SELECT` or `SHOW` returns at most (SE1561):
    // a whole number, `DEFAULT` the largest; anything else 1232, as both
    // servers answer.
    if name == "sql_select_limit" {
        if word(value, sql).as_deref() == Some("default") {
            return Some(Assign::Var {
                names: vec!["sql_select_limit"],
                value: SELECT_LIMIT_MAX.to_owned(),
            });
        }
        if value.kind != TokenKind::Number {
            return Some(Assign::BadType("sql_select_limit"));
        }
        let text = std::str::from_utf8(value.bytes(sql)).ok()?;
        return Some(match text.parse::<u64>() {
            Ok(n) => Assign::Var {
                names: vec!["sql_select_limit"],
                value: n.to_string(),
            },
            // Past the largest: MariaDB keeps the largest signed value,
            // MySQL refuses it (`select_limit_overflow`).
            Err(_) if text.bytes().all(|b| b.is_ascii_digit()) => Assign::Truncated {
                var: "sql_select_limit",
                value: OVERFLOW.to_owned(),
                written: Some(text.to_owned()),
            },
            // `@@sql_select_limit` read back (a DOUBLE past the largest
            // whole number): the default, as both servers keep it.
            Err(_)
                if text
                    .parse::<f64>()
                    .is_ok_and(|f| f >= 1.844_674_407_370_955e19) =>
            {
                Assign::Var {
                    names: vec!["sql_select_limit"],
                    value: SELECT_LIMIT_MAX.to_owned(),
                }
            }
            Err(_) => Assign::BadType("sql_select_limit"),
        });
    }
    let number = || -> Option<u64> {
        (value.kind == TokenKind::Number)
            .then(|| std::str::from_utf8(value.bytes(sql)).ok()?.parse().ok())
            .flatten()
    };
    if let Some(n) = GATEWAY_TIMEOUTS.iter().find(|g| **g == name) {
        if word(value, sql).as_deref() == Some("default") {
            return Some(Assign::GatewayDefault(n));
        }
        let v = number().filter(|v| (1..=31_536_000).contains(v))?;
        return Some(Assign::Gateway {
            name: n,
            value: v.to_string(),
        });
    }
    // The engine's `AUTO_INCREMENT` step (SE1566): 1 to 65535, a value
    // outside kept as the nearest with both servers' 1292.
    if let Some(var) = ["auto_increment_increment", "auto_increment_offset"]
        .into_iter()
        .find(|v| *v == name)
    {
        if word(value, sql).as_deref() == Some("default") {
            return Some(Assign::Var {
                names: vec![var],
                value: "1".to_owned(),
            });
        }
        if value.kind != TokenKind::Number {
            return Some(Assign::BadType(var));
        }
        let text = std::str::from_utf8(value.bytes(sql)).ok()?;
        if !text.bytes().all(|b| b.is_ascii_digit()) {
            return Some(Assign::BadType(var));
        }
        let n = text.parse::<u64>().unwrap_or(u64::MAX);
        return Some(if (1..=65_535).contains(&n) {
            Assign::Var {
                names: vec![var],
                value: n.to_string(),
            }
        } else {
            Assign::Truncated {
                var,
                value: if n == 0 { "1" } else { "65535" }.to_owned(),
                written: Some(text.to_owned()),
            }
        });
    }
    if name == "group_concat_max_len" {
        let v = number().filter(|v| *v >= 4)?;
        return Some(Assign::Var {
            names: vec!["group_concat_max_len"],
            value: v.to_string(),
        });
    }
    // Values the expression engine reads (`WEEK()`'s mode, division's
    // extra digits), in their ranges; `DEFAULT` the servers' default
    // (SE1377: Rails sets `default_week_format` with its connection's list).
    for (var, max, default) in [
        ("default_week_format", 7, "0"),
        ("div_precision_increment", 30, "4"),
    ] {
        if name == var {
            let value = if word(value, sql).as_deref() == Some("default") {
                default.to_owned()
            } else {
                number().filter(|v| *v <= max)?.to_string()
            };
            return Some(Assign::Var {
                names: vec![var],
                value,
            });
        }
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
    // The statement time limits (SE1562): MySQL's milliseconds for a
    // `SELECT`, MariaDB's seconds for any statement. `DEFAULT` is no
    // limit; a string, `NULL` or a word is 1232 (a fraction too, for
    // MySQL's whole milliseconds).
    if name == "max_execution_time" {
        if word(value, sql).as_deref() == Some("default") {
            return Some(Assign::PersonaVar {
                name: "max_execution_time",
                value: "0".to_owned(),
                mysql: true,
            });
        }
        if value.kind != TokenKind::Number {
            return Some(Assign::BadType("max_execution_time"));
        }
        let text = std::str::from_utf8(value.bytes(sql)).ok()?;
        if !text.bytes().all(|b| b.is_ascii_digit()) {
            return Some(Assign::BadType("max_execution_time"));
        }
        // Past 4294967295: the largest, with MySQL's 1292.
        return Some(
            match text
                .parse::<u64>()
                .ok()
                .filter(|v| u32::try_from(*v).is_ok())
            {
                Some(v) => Assign::PersonaVar {
                    name: "max_execution_time",
                    value: v.to_string(),
                    mysql: true,
                },
                None => Assign::Truncated {
                    var: "max_execution_time",
                    value: u32::MAX.to_string(),
                    written: Some(text.to_owned()),
                },
            },
        );
    }
    if name == "max_statement_time" {
        if word(value, sql).as_deref() == Some("default") {
            return Some(Assign::PersonaVar {
                name: "max_statement_time",
                value: "0.000000".to_owned(),
                mysql: false,
            });
        }
        if value.kind != TokenKind::Number {
            return Some(Assign::BadType("max_statement_time"));
        }
        let v: f64 = std::str::from_utf8(value.bytes(sql)).ok()?.parse().ok()?;
        if !v.is_finite() {
            return Some(Assign::BadType("max_statement_time"));
        }
        return Some(Assign::PersonaVar {
            name: "max_statement_time",
            value: format!("{:.6}", v.min(31_536_000.0)),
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
    if name == "block_encryption_mode" {
        // AES_ENCRYPT's and AES_DECRYPT's cipher (ER-923).
        let (written, number) = match value.kind {
            TokenKind::Word | TokenKind::QuotedIdent => {
                let w = String::from_utf8_lossy(&lex::ident_value(value.bytes(sql))).into_owned();
                if value.kind == TokenKind::Word && w.eq_ignore_ascii_case("default") {
                    ("aes-128-ecb".to_owned(), false)
                } else if value.kind == TokenKind::Word && w.eq_ignore_ascii_case("null") {
                    ("NULL".to_owned(), false)
                } else {
                    (w, false)
                }
            }
            TokenKind::String => (
                String::from_utf8(lex::string_value(
                    value.bytes(sql),
                    opts.no_backslash_escapes,
                )?)
                .ok()?,
                false,
            ),
            TokenKind::Number => (String::from_utf8(value.bytes(sql).to_vec()).ok()?, true),
            _ => return None,
        };
        return Some(Assign::BlockMode { written, number });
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

/// The session tracking variables (SE1174), kept as the client's own values
/// (the gateway's tracking goes on as before; `@@` reads and `SHOW
/// VARIABLES` answer them). `None`: another variable, or a value left as
/// before (`session_track_system_variables = NULL`).
fn session_track(name: &str, value: &Token, sql: &[u8], opts: LexOptions) -> Option<Assign> {
    let var: &'static str = [
        "session_track_schema",
        "session_track_state_change",
        "session_track_transaction_info",
        "session_track_system_variables",
    ]
    .into_iter()
    .find(|v| *v == name)?;
    let text = match value.kind {
        TokenKind::String => String::from_utf8(lex::string_value(
            value.bytes(sql),
            opts.no_backslash_escapes,
        )?)
        .ok()?,
        _ => String::from_utf8_lossy(value.bytes(sql)).into_owned(),
    };
    let up = text.to_ascii_uppercase();
    let bad = || Assign::Bad {
        var,
        value: text.clone(),
    };
    let kept = |v: &str| Assign::Gateway {
        name: var,
        value: v.to_owned(),
    };
    if value.kind == TokenKind::Word && up == "DEFAULT" {
        return Some(Assign::GatewayDefault(var));
    }
    // What the gateway's tracking doesn't report (SE1563): refused, not
    // kept and ignored.
    let unsupported = |why: &str| Assign::Unsupported(why.to_owned());
    Some(match var {
        "session_track_state_change" => match (value.kind, up.as_str()) {
            (TokenKind::Number, "1") | (TokenKind::Word | TokenKind::String, "ON" | "TRUE") => {
                unsupported("session_track_state_change = ON")
            }
            (TokenKind::Number, "0") | (TokenKind::Word | TokenKind::String, "OFF" | "FALSE") => {
                kept("OFF")
            }
            _ => bad(),
        },
        "session_track_schema" => match (value.kind, up.as_str()) {
            (TokenKind::Number, "1") | (TokenKind::Word | TokenKind::String, "ON" | "TRUE") => {
                kept("ON")
            }
            (TokenKind::Number, "0") | (TokenKind::Word | TokenKind::String, "OFF" | "FALSE") => {
                kept("OFF")
            }
            _ => bad(),
        },
        "session_track_transaction_info" => match (value.kind, up.as_str()) {
            (TokenKind::Number, "0") | (TokenKind::Word | TokenKind::String, "OFF") => kept("OFF"),
            (TokenKind::Number, "1") | (TokenKind::Word | TokenKind::String, "STATE") => {
                unsupported("session_track_transaction_info = STATE")
            }
            (TokenKind::Number, "2") | (TokenKind::Word | TokenKind::String, "CHARACTERISTICS") => {
                unsupported("session_track_transaction_info = CHARACTERISTICS")
            }
            _ => bad(),
        },
        // A list of variable names (or `*`), as written; one name may be
        // a bare word (MariaDB Connector/J's `sessionVariables`).
        _ => match value.kind {
            TokenKind::String => kept(&text),
            TokenKind::Word if up != "NULL" => kept(&text),
            _ => return None,
        },
    })
}

/// `SET CHARACTER SET cs` / `SET CHARSET cs` (the tokens after the
/// keywords): a character set the gateway converts text of, as a word or a
/// string. `DEFAULT` and anything else stay as before.
fn character_set(t: &[Token], sql: &[u8], opts: LexOptions) -> Option<Assign> {
    let [v] = t else {
        return None;
    };
    let text = match v.kind {
        TokenKind::Word | TokenKind::QuotedIdent => {
            String::from_utf8_lossy(&lex::ident_value(v.bytes(sql))).into_owned()
        }
        TokenKind::String => {
            String::from_utf8(lex::string_value(v.bytes(sql), opts.no_backslash_escapes)?).ok()?
        }
        _ => return None,
    };
    if text.eq_ignore_ascii_case("default") {
        return None;
    }
    let charset = crate::engine::define::charset_name(&text).filter(|c| client_set(c))?;
    Some(Assign::CharacterSet(charset))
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
    // The servers refuse a set of two or more bytes a character for a
    // client (SE1860).
    if matches!(charset, "ucs2" | "utf16" | "utf16le" | "utf32") {
        return Some(Assign::Bad {
            var: "character_set_client",
            value: cs,
        });
    }
    let collation = match t.get(1..) {
        Some([]) | None => None,
        Some([k, c]) if word(k, sql).as_deref() == Some("collate") => {
            let written = text(c)?;
            // A collation the servers have that the engine doesn't: refused
            // as such (SE1563), not a syntax error.
            let missing = || {
                let w = written.to_ascii_lowercase();
                crate::engine::infoschema_static::CCSA
                    .iter()
                    .any(|r| r.0 == w && r.1 == charset)
                    .then(|| Assign::Unsupported(format!("collation {w}")))
            };
            let Some((name, of)) = crate::engine::define::collation(&written) else {
                return missing();
            };
            if mysql_lacks(&name, opts) {
                return Some(Assign::UnknownCollation(written));
            }
            if of != charset {
                return None;
            }
            Some(name)
        }
        _ => return None,
    };
    Some(Assign::Names { charset, collation })
}

/// A collation of MariaDB's that MySQL 8.4 lacks (its `uca1400` and
/// `nopad` ones), on the MySQL port (SE2397).
fn mysql_lacks(name: &str, opts: LexOptions) -> bool {
    opts.persona == sprig_proto_mysql::Persona::MySql84
        && (name.contains("uca1400") || name.contains("nopad"))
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
        if mysql_lacks(&name, opts) {
            return Some(Assign::UnknownCollation(text));
        }
        if !client_set(of) {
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
    let charset = crate::engine::define::charset_name(&text).filter(|c| client_set(c))?;
    Some(Assign::Charset {
        var,
        charset,
        collation: None,
    })
}

/// The character sets a client may use that the gateway reads and converts
/// text of (SE1012, SE1013, SE1860).
fn client_set(c: &str) -> bool {
    matches!(
        c,
        "utf8mb4"
            | "utf8mb3"
            | "latin1"
            | "ascii"
            | "binary"
            | "koi8r"
            | "latin7"
            | "sjis"
            | "cp932"
            | "eucjpms"
    )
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

/// One assignment of a `SET` list, as [`items`] splits it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Item {
    /// Kept as written (`NAMES ...`, `CHARACTER SET ...`, or a system
    /// variable given one literal): its text.
    Fixed(std::ops::Range<usize>),
    /// A system variable given an expression: the text up to and with the
    /// `=`, and the expression's.
    Expr {
        /// `[SESSION] v =`.
        head: std::ops::Range<usize>,
        /// The expression.
        expr: std::ops::Range<usize>,
    },
    /// `@name = expression`.
    User {
        /// The variable, as the session keeps it.
        name: String,
        /// The expression.
        expr: std::ops::Range<usize>,
    },
}

/// The assignments of a `SET` list (SE1173); `None` for another statement,
/// `GLOBAL` (or `@@global.`) anywhere, `SET [SESSION] TRANSACTION`, or a
/// shape the servers would refuse.
pub(super) fn items(sql: &[u8], opts: LexOptions) -> Option<Vec<Item>> {
    let t = tokens(sql, opts)?;
    if word(t.first()?, sql)? != "set" {
        return None;
    }
    let comma = |j: usize| t[j].kind == TokenKind::Punct && t[j].bytes(sql) == b",";
    let paren = |j: usize, c: &[u8]| t[j].kind == TokenKind::Punct && t[j].bytes(sql) == c;
    // The end of the item starting at `from`: the next comma outside
    // parentheses.
    let end_of = |from: usize| -> Option<usize> {
        let mut depth = 0i32;
        for j in from..t.len() {
            if paren(j, b"(") {
                depth += 1;
            } else if paren(j, b")") {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            } else if depth == 0 && comma(j) {
                return Some(j);
            }
        }
        (depth == 0).then_some(t.len())
    };
    let span = |a: usize, b: usize| t[a].start as usize..t[b - 1].end as usize;
    let mut out = Vec::new();
    let mut i = 1;
    loop {
        let first = t.get(i)?;
        let end = end_of(i)?;
        if end == i {
            return None;
        }
        let w = word(first, sql);
        if matches!(w.as_deref(), Some("global" | "persist" | "persist_only"))
            || (first.kind == TokenKind::SysVar
                && first
                    .bytes(sql)
                    .to_ascii_lowercase()
                    .starts_with(b"@@global."))
            || (matches!(w.as_deref(), Some("session" | "local"))
                && t.get(i + 1).and_then(|x| word(x, sql)).as_deref() == Some("transaction"))
        {
            return None;
        }
        let names_like = matches!(w.as_deref(), Some("names" | "charset"))
            || (w.as_deref() == Some("character")
                && t.get(i + 1).and_then(|x| word(x, sql)).as_deref() == Some("set"));
        if names_like {
            out.push(Item::Fixed(span(i, end)));
        } else {
            // The operator: after the variable, perhaps after a scope word.
            let op = if matches!(w.as_deref(), Some("session" | "local")) {
                i + 2
            } else {
                i + 1
            };
            let is_op = t
                .get(op)
                .is_some_and(|o| o.kind == TokenKind::Op && matches!(o.bytes(sql), b"=" | b":="));
            if !is_op || op + 1 >= end {
                return None;
            }
            let at = t.get(op - 1)?;
            if !matches!(
                at.kind,
                TokenKind::Word | TokenKind::SysVar | TokenKind::UserVar | TokenKind::QuotedIdent
            ) {
                return None;
            }
            let expr = span(op + 1, end);
            if first.kind == TokenKind::UserVar {
                out.push(Item::User {
                    name: super::sessvars::uservar_name(first.bytes(sql)),
                    expr,
                });
            } else if end == op + 2
                && matches!(
                    t[op + 1].kind,
                    TokenKind::Word | TokenKind::Number | TokenKind::String
                )
            {
                out.push(Item::Fixed(span(i, end)));
            } else {
                out.push(Item::Expr {
                    head: span(i, op + 1),
                    expr,
                });
            }
        }
        if end == t.len() {
            return Some(out);
        }
        i = end + 1;
    }
}

/// What [`PassSession::engine_set_values`] made of a `SET` list.
pub(super) enum Literal {
    /// Not a list it computes: the statement goes on as before.
    NotMine,
    /// Answered (an expression failed: its error).
    Answered(Step),
    /// The system variables' assignments with each value computed, and the
    /// user variables' values, kept together.
    Set(Vec<Assign>, Vec<(String, crate::session::vars::VarValue)>),
}

/// A computed value as the literal [`assignment`] reads.
fn value_literal(v: &crate::session::vars::VarValue) -> String {
    use crate::session::vars::VarValue;
    match v {
        VarValue::Null => "NULL".to_owned(),
        VarValue::Integer(s) | VarValue::Decimal(s) => s.clone(),
        VarValue::Text(b) | VarValue::Binary(b) | VarValue::Collated(b, _) => {
            sprig_sql::names::rewrite::sql_string(&String::from_utf8_lossy(b), false)
        }
    }
}

impl PassSession {
    /// A `SET` list [`parse`] doesn't take whole because a value is an
    /// expression or a user variable is set beside system variables
    /// (SE1173): every expression is computed first, from the values before
    /// the statement (as both servers do), then the list is read again with
    /// literals.
    async fn engine_set_values(
        &mut self,
        cx: &mut ExecCtx<'_>,
        cat: &std::sync::Arc<TenantCatalog>,
        current: Option<sprig_common::ids::DbId>,
        sql: &[u8],
        out: &mut dyn ResultSink,
    ) -> Result<Literal> {
        let lex = self.reading_lex();
        let Some(list) = items(sql, lex) else {
            return Ok(Literal::NotMine);
        };
        let computed = list
            .iter()
            .any(|i| matches!(i, Item::Expr { .. } | Item::User { .. }));
        let system = list.iter().any(|i| !matches!(i, Item::User { .. }));
        // Only user variables: `engine_user_set` sets them.
        if !computed || !system {
            return Ok(Literal::NotMine);
        }
        let mut text = String::from("SET ");
        let mut users = Vec::new();
        let mut first = true;
        for it in &list {
            let piece = match it {
                Item::Fixed(r) => String::from_utf8_lossy(&sql[r.clone()]).into_owned(),
                Item::Expr { expr, .. } | Item::User { expr, .. } => {
                    let e = String::from_utf8_lossy(&sql[expr.clone()]).into_owned();
                    let v = match Box::pin(self.engine_value(cx, cat, current, &e, out.wire()))
                        .await?
                    {
                        super::sessvars::Value::NotEngine => return Ok(Literal::NotMine),
                        super::sessvars::Value::Failed(err) => {
                            return self.fail(out, &err).await.map(Literal::Answered);
                        }
                        super::sessvars::Value::Got(v) => v,
                    };
                    let head = match it {
                        Item::User { name, .. } => {
                            users.push((name.clone(), v));
                            continue;
                        }
                        Item::Expr { head, .. } => head,
                        Item::Fixed(r) => r,
                    };
                    format!(
                        "{} {}",
                        String::from_utf8_lossy(&sql[head.clone()]),
                        value_literal(&v)
                    )
                }
            };
            if !first {
                text.push_str(", ");
            }
            first = false;
            text.push_str(&piece);
        }
        Ok(match parse(text.as_bytes(), lex) {
            Some(a) => Literal::Set(a, users),
            None => Literal::NotMine,
        })
    }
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
        cat: &std::sync::Arc<TenantCatalog>,
        current: Option<sprig_common::ids::DbId>,
        sql: &[u8],
        more: bool,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        if !all_engine(cat) {
            return Ok(None);
        }
        let lex = self.reading_lex();
        // A list with expressions or user variables (SE1173): each value
        // computed first, then the whole list kept as literals.
        let (assigns, users) = match parse(sql, lex) {
            Some(a) => (a, Vec::new()),
            None => match Box::pin(self.engine_set_values(cx, cat, current, sql, out)).await? {
                Literal::NotMine => return Ok(None),
                Literal::Answered(step) => return Ok(Some(step)),
                Literal::Set(a, users) => (a, users),
            },
        };
        let on_mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
        // A variable only the other server has: its 1193 (SE1562).
        if let Some(var) = assigns.iter().find_map(|a| match a {
            Assign::PersonaVar { name, mysql, .. } if *mysql != on_mysql => Some(*name),
            Assign::BadType(v) | Assign::Truncated { var: v, .. }
                if persona_only(v).is_some_and(|m| m != on_mysql) =>
            {
                Some(*v)
            }
            _ => None,
        }) {
            let e = sprig_common::SprigError::standard(
                1193,
                *b"HY000",
                format!("Unknown system variable '{var}'"),
            );
            return self.fail(out, &e).await.map(Some);
        }
        // A collation the MySQL port's server lacks: 1273, nothing set.
        if let Some(c) = assigns.iter().find_map(|a| match a {
            Assign::UnknownCollation(c) => Some(c),
            _ => None,
        }) {
            let e = sprig_common::SprigError::standard(
                1273,
                *b"HY000",
                format!("Unknown collation: '{c}'"),
            );
            return self.fail(out, &e).await.map(Some);
        }
        // A value the engine can't honour: refused, nothing set (SE1563).
        if let Some(why) = assigns.iter().find_map(|a| match a {
            Assign::Unsupported(why) => Some(why.as_str()),
            _ => None,
        }) {
            let e = crate::engine::not_on_engine(why);
            return self.fail(out, &e).await.map(Some);
        }
        // A value a variable doesn't take: nothing is set.
        if let Some(Assign::Bad { var, value }) =
            assigns.iter().find(|a| matches!(a, Assign::Bad { .. }))
        {
            let e = bad_value(var, value);
            return self.fail(out, &e).await.map(Some);
        }
        // A value of the wrong type (MySQL also refuses a `sql_select_limit`
        // past the largest): 1232, nothing set (SE1561).
        if let Some(var) = assigns.iter().find_map(|a| match a {
            Assign::BadType(v) => Some(*v),
            Assign::Truncated { var, value, .. } if on_mysql && value == OVERFLOW => Some(*var),
            _ => None,
        }) {
            let e = sprig_common::SprigError::standard(
                1232,
                *b"42000",
                format!("Incorrect argument type to variable '{var}'"),
            );
            return self.fail(out, &e).await.map(Some);
        }
        // The session's isolation level and access mode may change inside a
        // transaction: both servers keep them for the next transactions, and
        // the open one keeps what it began with (SE1382; SQLAlchemy sets the
        // level on a connection whose transaction is open).
        let open = self.eng.txn.is_open();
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
        if on_mysql && assigns.contains(&Assign::LockWait(Some(0))) {
            return Ok(None);
        }
        let mut new_sql_mode: Option<(Option<String>, String)> = None;
        let mut engine: Option<&'static str> = None;
        let mut block_modes: Vec<&'static str> = Vec::new();
        // 3306's rewrite turned the client's value (`DEFAULT`, a list) into
        // the backend's and noted the client's view: keep that view, which
        // the backend text can't give back (`ONLY_FULL_GROUP_BY`).
        let pending = if on_mysql {
            self.sv_init(cx).pending_sql_mode.take()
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
                Assign::BlockMode { written, number } => {
                    let persona = if on_mysql {
                        sprig_exec::Persona::MySql
                    } else {
                        sprig_exec::Persona::MariaDb
                    };
                    if *number && written.contains(['.', 'e', 'E']) {
                        let e = sprig_common::SprigError::standard(
                            1232,
                            *b"42000",
                            "Incorrect argument type to variable 'block_encryption_mode'",
                        );
                        return self.fail(out, &e).await.map(Some);
                    }
                    let Some(v) = sprig_exec::BlockMode::setting(written, *number, persona) else {
                        let e = bad_value("block_encryption_mode", written);
                        return self.fail(out, &e).await.map(Some);
                    };
                    block_modes.push(v);
                }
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
                        let (view, backend) = if let Some((view, backend)) = &pending
                            && sprig_sql::compat::sqlmode::same_modes(backend, text)
                        {
                            (view.clone(), backend.clone())
                        } else {
                            match sprig_sql::compat::sqlmode::parse_mysql(text) {
                                Ok(m) => (m.render(), m.backend()),
                                Err(bad) => {
                                    let e = bad_value("sql_mode", &bad.0);
                                    return self.fail(out, &e).await.map(Some);
                                }
                            }
                        };
                        // What the engine doesn't implement (SE1177):
                        // refused, never ignored.
                        if let Some((_, why)) = MARIADB_UNSUPPORTED
                            .iter()
                            .find(|(c, _)| view.split(',').any(|x| x == *c))
                        {
                            let e = crate::engine::not_on_engine(why);
                            return self.fail(out, &e).await.map(Some);
                        }
                        (Some(view), backend)
                    } else {
                        match mariadb_mode(text) {
                            Ok(m) => (None, m),
                            Err(ModeError::Bad(item)) => {
                                let e = bad_value("sql_mode", &item);
                                return self.fail(out, &e).await.map(Some);
                            }
                            Err(ModeError::Unsupported(why)) => {
                                let e = crate::engine::not_on_engine(why);
                                return self.fail(out, &e).await.map(Some);
                            }
                        }
                    });
                }
                _ => {}
            }
        }
        let mut changes = Vec::new();
        let mut block_modes = block_modes.into_iter();
        {
            let bs = self.sv_init(cx);
            if let Some((client, backend)) = &new_sql_mode {
                bs.vars.insert("sql_mode".to_owned(), backend.clone());
                if on_mysql {
                    bs.client_sql_mode.clone_from(client);
                }
            }
            for a in &assigns {
                match a {
                    Assign::Var { names, value } => {
                        for n in names {
                            bs.vars.insert((*n).to_owned(), value.clone());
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
                                bs.vars.get("character_set_collations").map(String::as_str),
                            )
                        });
                        for (n, v) in [
                            ("character_set_client", (*charset).to_owned()),
                            ("character_set_connection", (*charset).to_owned()),
                            ("character_set_results", (*charset).to_owned()),
                            ("collation_connection", coll),
                        ] {
                            bs.vars.insert(n.to_owned(), v.clone());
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
                                    bs.vars.get("character_set_collations").map(String::as_str),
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
                            bs.vars.insert(n.to_owned(), v.clone());
                            // `NULL` is reported as an empty value, as both
                            // servers do (MariaDB Connector/J closes a
                            // connection told `NULL`; SE1563).
                            let reported = if v == "NULL" { String::new() } else { v };
                            changes.push(SessionChange::SystemVariable {
                                name: Bytes::from_static(n.as_bytes()),
                                value: Bytes::from(reported),
                            });
                        }
                    }
                    Assign::CharacterSet(charset) => {
                        // MySQL's and MariaDB's rule: the connection takes
                        // the database's character set (utf8mb4 here, as
                        // `@@character_set_database` answers) and collation.
                        let coll = names_collation(
                            "utf8mb4",
                            bs.vars.get("character_set_collations").map(String::as_str),
                        );
                        for (n, v) in [
                            ("character_set_client", (*charset).to_owned()),
                            ("character_set_results", (*charset).to_owned()),
                            ("character_set_connection", "utf8mb4".to_owned()),
                            ("collation_connection", coll),
                        ] {
                            bs.vars.insert(n.to_owned(), v.clone());
                            changes.push(SessionChange::SystemVariable {
                                name: Bytes::from_static(n.as_bytes()),
                                value: Bytes::from(v),
                            });
                        }
                    }
                    Assign::Gateway { name, value } => {
                        // MariaDB keeps the tracked list sorted, once each
                        // (SE1174); MySQL keeps it as written.
                        let value = if *name == "session_track_system_variables"
                            && !on_mysql
                            && value != "*"
                        {
                            let mut l: Vec<String> = value
                                .split(',')
                                .map(|v| v.trim().to_ascii_lowercase())
                                .filter(|v| !v.is_empty())
                                .collect();
                            l.sort();
                            l.dedup();
                            l.join(",")
                        } else {
                            value.clone()
                        };
                        bs.gateway_vars.insert((*name).to_owned(), value);
                    }
                    Assign::GatewayDefault(name) => {
                        bs.gateway_vars.remove(*name);
                    }
                    Assign::PersonaVar { name, value, .. } => {
                        bs.vars.insert((*name).to_owned(), value.clone());
                    }
                    Assign::Truncated { var, value, .. } => {
                        bs.vars.insert((*var).to_owned(), value.clone());
                        changes.push(SessionChange::SystemVariable {
                            name: Bytes::from_static(var.as_bytes()),
                            value: Bytes::from(value.clone()),
                        });
                    }
                    Assign::Engine(_) => {
                        let v = engine.unwrap_or("InnoDB");
                        bs.vars
                            .insert("default_storage_engine".to_owned(), v.to_owned());
                        changes.push(SessionChange::SystemVariable {
                            name: Bytes::from_static(b"default_storage_engine"),
                            value: Bytes::from_static(v.as_bytes()),
                        });
                    }
                    Assign::BlockMode { .. } => {
                        let v = block_modes.next().unwrap_or("aes-128-ecb");
                        bs.vars
                            .insert("block_encryption_mode".to_owned(), v.to_owned());
                        changes.push(SessionChange::SystemVariable {
                            name: Bytes::from_static(b"block_encryption_mode"),
                            value: Bytes::from_static(v.as_bytes()),
                        });
                    }
                    Assign::SqlMode(_)
                    | Assign::SqlModeDefault
                    | Assign::LockWait(_)
                    | Assign::Bad { .. }
                    | Assign::BadType(_)
                    | Assign::Unsupported(_)
                    | Assign::UnknownCollation(_) => {}
                }
            }
        }
        // From here on the results report the collation the last of these
        // gave them, not the handshake's (SE2396).
        let mapping = self
            .sv_init(cx)
            .vars
            .get("character_set_collations")
            .cloned();
        for a in &assigns {
            match a {
                Assign::Names { charset, collation } => {
                    self.eng.results_from = crate::engine::meta::ResultsFrom::Names(
                        collation
                            .clone()
                            .unwrap_or_else(|| names_collation(charset, mapping.as_deref())),
                    );
                }
                Assign::CharacterSet(_) => {
                    self.eng.results_from = crate::engine::meta::ResultsFrom::Charset;
                }
                Assign::Charset { var, .. } if *var == "character_set_results" => {
                    self.eng.results_from = crate::engine::meta::ResultsFrom::Charset;
                }
                _ => {}
            }
        }
        // The login's character set is settled: the session named its own
        // (with no MariaDB, nothing else settles it; SE1015).
        if assigns.iter().any(|a| {
            matches!(
                a,
                Assign::Names { .. } | Assign::Charset { .. } | Assign::CharacterSet(_)
            )
        }) {
            self.sv_init(cx).login_charset = None;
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
        // User variables of the list (SE1173), now the rest is kept.
        if !users.is_empty() {
            let bs = self.sv_init(cx);
            for (n, v) in users {
                bs.user_vars.insert(n, v);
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
        // A value kept as its nearest: the server's 1292 (SE1561).
        let warned: Vec<_> = assigns
            .iter()
            .filter_map(|a| match a {
                // MariaDB's overflow warning for a `sql_select_limit` past
                // the largest (observed on mariadb:11.8).
                Assign::Truncated {
                    written: Some(w),
                    value,
                    ..
                } if value == OVERFLOW => Some(super::diag::warning(
                    "Warning",
                    1916,
                    format!("Got overflow when converting '{w}' to INT. Value truncated"),
                )),
                Assign::Truncated {
                    var,
                    written: Some(w),
                    ..
                } => Some(super::diag::warning(
                    "Warning",
                    1292,
                    format!("Truncated incorrect {var} value: '{w}'"),
                )),
                _ => None,
            })
            .collect();
        if !warned.is_empty() {
            ok.warnings = u16::try_from(warned.len()).unwrap_or(u16::MAX);
            self.diag_set(warned, 0);
        }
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
    fn block_encryption_mode_as_written() {
        let bm = |w: &str, number: bool| Assign::BlockMode {
            written: w.to_owned(),
            number,
        };
        assert_eq!(
            p("SET block_encryption_mode = 'AES-256-CBC'"),
            Some(vec![bm("AES-256-CBC", false)])
        );
        assert_eq!(
            p("SET @@session.block_encryption_mode = `aes-128-ofb`, block_encryption_mode = 17"),
            Some(vec![bm("aes-128-ofb", false), bm("17", true)])
        );
        assert_eq!(
            p("SET block_encryption_mode = DEFAULT"),
            Some(vec![bm("aes-128-ecb", false)])
        );
        assert_eq!(
            p("SET block_encryption_mode = -1, autocommit = 1"),
            Some(vec![bm("-1", true), var(&["autocommit"], "ON")])
        );
        assert_eq!(
            p("SET block_encryption_mode = null"),
            Some(vec![bm("NULL", false)])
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
        // The engine's DDL wait (SE1180): kept on the engine path.
        assert_eq!(
            p("SET SESSION lock_wait_timeout = 5"),
            Some(vec![Assign::Gateway {
                name: "lock_wait_timeout",
                value: "5".into()
            }])
        );
        assert_eq!(
            p("SET lock_wait_timeout = DEFAULT"),
            Some(vec![Assign::GatewayDefault("lock_wait_timeout")])
        );
        assert_eq!(p("SET lock_wait_timeout = 31536001"), None);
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
            Ok("ANSI_QUOTES,STRICT_TRANS_TABLES".into())
        );
        assert_eq!(mariadb_mode(""), Ok(String::new()));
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
            "SET CHARACTER SET DEFAULT",
            "SET NAMES utf8mb4, @@global.autocommit = 0",
            "SET session_track_system_variables = NULL",
            "SELECT 1",
        ] {
            assert_eq!(p(s), None, "{s}");
        }
    }

    /// SE1171: MariaDB's combination modes, as mariadb:11.8 shows them.
    #[test]
    fn combination_modes_as_mariadb_shows_them() {
        assert_eq!(
            mariadb_mode("ANSI"),
            Ok("REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ANSI".into())
        );
        assert_eq!(
            mariadb_mode("traditional"),
            Ok(
                "STRICT_TRANS_TABLES,STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,\
                ERROR_FOR_DIVISION_BY_ZERO,TRADITIONAL,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION"
                    .into()
            )
        );
        assert_eq!(
            mariadb_mode("ANSI,STRICT_TRANS_TABLES,TRADITIONAL"),
            Ok(
                "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ANSI,STRICT_TRANS_TABLES,\
                STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,\
                TRADITIONAL,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION"
                    .into()
            )
        );
        assert_eq!(
            mariadb_mode("DB2"),
            Ok(
                "PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,DB2,NO_KEY_OPTIONS,NO_TABLE_OPTIONS,\
                NO_FIELD_OPTIONS"
                    .into()
            )
        );
        assert_eq!(
            mariadb_mode("POSTGRESQL"),
            Ok(
                "PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,POSTGRESQL,NO_KEY_OPTIONS,\
                NO_TABLE_OPTIONS,NO_FIELD_OPTIONS"
                    .into()
            )
        );
        // Modes the engine doesn't implement, and the combinations that set
        // one (SE1177): refused.
        for m in [
            "ORACLE",
            "ansi,oracle",
            "MSSQL",
            "MAXDB",
            "MYSQL40,STRICT_ALL_TABLES",
            "MYSQL323",
            "HIGH_NOT_PRECEDENCE",
            "PAD_CHAR_TO_FULL_LENGTH",
            "EMPTY_STRING_IS_NULL",
            "SIMULTANEOUS_ASSIGNMENT",
        ] {
            assert!(
                matches!(mariadb_mode(m), Err(ModeError::Unsupported(_))),
                "{m}"
            );
        }
        assert_eq!(
            mariadb_mode("ansi,bogus"),
            Err(ModeError::Bad("bogus".into()))
        );
        assert_eq!(mariadb_mode(" ansi"), Err(ModeError::Bad(" ansi".into())));
        // A name written as a word.
        assert_eq!(
            p("SET sql_mode = ansi"),
            Some(vec![Assign::SqlMode("ansi".into())])
        );
    }

    /// SE1173, SE1174: `NAMES` and `CHARACTER SET` anywhere in a list, and
    /// the session tracking variables.
    #[test]
    fn limits_and_steps() {
        // SE1561, SE1562, SE1566.
        assert_eq!(
            p("SET sql_select_limit = 2"),
            Some(vec![var(&["sql_select_limit"], "2")])
        );
        assert_eq!(
            p("SET sql_select_limit = '2'"),
            Some(vec![Assign::BadType("sql_select_limit")])
        );
        assert_eq!(
            p("SET sql_select_limit = -1"),
            Some(vec![Assign::Truncated {
                var: "sql_select_limit",
                value: "0".into(),
                written: Some("-1".into())
            }])
        );
        assert_eq!(
            p("SET max_statement_time = DEFAULT"),
            Some(vec![Assign::PersonaVar {
                name: "max_statement_time",
                value: "0.000000".into(),
                mysql: false
            }])
        );
        assert_eq!(
            p("SET max_execution_time = 1.5"),
            Some(vec![Assign::BadType("max_execution_time")])
        );
        // A variable's value is computed first (`items`), not refused as
        // a word (SE2013: both servers take `= @@session.x` and `= @v`).
        for set in [
            "SET sql_select_limit = @@session.sql_select_limit",
            "SET max_execution_time = @@max_execution_time",
            "SET auto_increment_increment = @@session.auto_increment_increment",
            "SET auto_increment_offset = @v",
        ] {
            assert_eq!(p(set), None, "{set}");
            let list = items(set.as_bytes(), LexOptions::mariadb()).expect(set);
            assert!(matches!(list.as_slice(), [Item::Expr { .. }]), "{set}");
        }
        assert_eq!(
            p("SET auto_increment_increment = 70000"),
            Some(vec![Assign::Truncated {
                var: "auto_increment_increment",
                value: "65535".into(),
                written: Some("70000".into())
            }])
        );
        assert_eq!(
            p("SET sql_auto_is_null = 1"),
            Some(vec![Assign::Unsupported(
                "sql_auto_is_null = 1 (`auto_increment_column IS NULL` finding the last inserted row)"
                    .into()
            )])
        );
        assert_eq!(
            p("SET sql_auto_is_null = 0"),
            Some(vec![var(&["sql_auto_is_null"], "OFF")])
        );
    }

    /// SE2397: MariaDB's `uca1400` and `nopad` collations are 1273 on the
    /// MySQL port (mysql:8.4.11), taken on MariaDB's.
    #[test]
    fn the_mysql_port_lacks_mariadbs_collations() {
        let my = |sql: &str| parse(sql.as_bytes(), LexOptions::mysql84());
        for (sql, c) in [
            (
                "SET NAMES utf8mb4 COLLATE utf8mb4_uca1400_ai_ci",
                "utf8mb4_uca1400_ai_ci",
            ),
            (
                "SET NAMES utf8mb4 COLLATE 'utf8mb4_uca1400_as_cs'",
                "utf8mb4_uca1400_as_cs",
            ),
            (
                "SET collation_connection = utf8mb4_uca1400_ai_ci",
                "utf8mb4_uca1400_ai_ci",
            ),
        ] {
            assert_eq!(
                my(sql),
                Some(vec![Assign::UnknownCollation(c.into())]),
                "{sql}"
            );
            assert!(
                p(sql).is_some_and(|v| !matches!(v[..], [Assign::UnknownCollation(_)])),
                "{sql}"
            );
        }
        assert_eq!(
            my("SET NAMES utf8mb4 COLLATE utf8mb4_bin"),
            Some(vec![Assign::Names {
                charset: "utf8mb4",
                collation: Some("utf8mb4_bin".into())
            }])
        );
    }

    #[test]
    fn lists_with_names_and_tracking() {
        let names = Assign::Names {
            charset: "utf8mb4",
            collation: None,
        };
        assert_eq!(
            p("SET NAMES utf8mb4, autocommit = 0"),
            Some(vec![names.clone(), var(&["autocommit"], "OFF")])
        );
        assert_eq!(
            p("SET autocommit=1, NAMES utf8mb4"),
            Some(vec![var(&["autocommit"], "ON"), names.clone()])
        );
        assert_eq!(
            p("SET autocommit=1, NAMES utf8mb4 COLLATE utf8mb4_bin"),
            Some(vec![
                var(&["autocommit"], "ON"),
                Assign::Names {
                    charset: "utf8mb4",
                    collation: Some("utf8mb4_bin".into())
                }
            ])
        );
        assert_eq!(
            p("SET CHARACTER SET latin1, CHARSET 'utf8'"),
            Some(vec![
                Assign::CharacterSet("latin1"),
                Assign::CharacterSet("utf8mb3")
            ])
        );
        let g = |name: &'static str, v: &str| Assign::Gateway {
            name,
            value: v.into(),
        };
        assert_eq!(
            p(
                "SET autocommit=1, session_track_schema=1, session_track_state_change = OFF, \
               session_track_transaction_info = 0, \
               session_track_system_variables = 'autocommit,time_zone'"
            ),
            Some(vec![
                var(&["autocommit"], "ON"),
                g("session_track_schema", "ON"),
                g("session_track_state_change", "OFF"),
                g("session_track_transaction_info", "OFF"),
                g("session_track_system_variables", "autocommit,time_zone"),
            ])
        );
        // What the gateway's tracking doesn't report: refused (SE1563).
        assert_eq!(
            p("SET session_track_transaction_info = 2"),
            Some(vec![Assign::Unsupported(
                "session_track_transaction_info = CHARACTERISTICS".into()
            )])
        );
        assert_eq!(
            p("SET session_track_state_change = ON"),
            Some(vec![Assign::Unsupported(
                "session_track_state_change = ON".into()
            )])
        );
        assert_eq!(
            p("SET session_track_system_variables = connect_timeout"),
            Some(vec![g("session_track_system_variables", "connect_timeout")])
        );
        assert_eq!(
            p("SET session_track_schema = 'bogus'"),
            Some(vec![Assign::Bad {
                var: "session_track_schema",
                value: "bogus".into()
            }])
        );
        assert_eq!(
            p("SET session_track_system_variables = DEFAULT"),
            Some(vec![Assign::GatewayDefault(
                "session_track_system_variables"
            )])
        );
    }

    /// SE1173: a list's items, with the expressions and user variables
    /// computed before anything is kept.
    #[test]
    fn list_items() {
        let at = |sql: &str, r: &std::ops::Range<usize>| sql[r.clone()].to_owned();
        let sql = "SET NAMES utf8mb4,  @@SESSION.sql_mode = CONCAT(CONCAT(@@sql_mode, \
                   ',STRICT_ALL_TABLES'), ',NO_AUTO_VALUE_ON_ZERO'), @@SESSION.sql_auto_is_null = 0, \
                   @@SESSION.wait_timeout = 2147483, @v := 1 + 2;";
        let got = items(sql.as_bytes(), LexOptions::mariadb()).unwrap();
        assert_eq!(got.len(), 5);
        let Item::Fixed(r) = &got[0] else {
            panic!("{got:?}")
        };
        assert_eq!(at(sql, r), "NAMES utf8mb4");
        let Item::Expr { head, expr } = &got[1] else {
            panic!("{got:?}")
        };
        assert_eq!(at(sql, head), "@@SESSION.sql_mode =");
        assert_eq!(
            at(sql, expr),
            "CONCAT(CONCAT(@@sql_mode, ',STRICT_ALL_TABLES'), ',NO_AUTO_VALUE_ON_ZERO')"
        );
        let Item::Fixed(r) = &got[2] else {
            panic!("{got:?}")
        };
        assert_eq!(at(sql, r), "@@SESSION.sql_auto_is_null = 0");
        let Item::User { name, expr } = &got[4] else {
            panic!("{got:?}")
        };
        assert_eq!((name.as_str(), at(sql, expr).as_str()), ("v", "1 + 2"));
        let sql = "SET autocommit=1, session_track_schema=1, sql_mode=CONCAT(@@sql_mode, ',STRICT_TRANS_TABLES')";
        let got = items(sql.as_bytes(), LexOptions::mariadb()).unwrap();
        assert!(matches!(got[2], Item::Expr { .. }), "{got:?}");
        let sql = "SET time_zone = @tz";
        assert!(matches!(
            items(sql.as_bytes(), LexOptions::mariadb()).unwrap()[..],
            [Item::Expr { .. }]
        ));
        for s in [
            "SET GLOBAL max_connections = 10, autocommit = 0",
            "SET autocommit = 0, @@global.sql_mode = ''",
            "SET SESSION TRANSACTION READ ONLY",
            "SET autocommit = (1",
            "SET autocommit = 1,",
            "SET = 1",
            "SELECT 1",
        ] {
            assert_eq!(items(s.as_bytes(), LexOptions::mariadb()), None, "{s}");
        }
        assert_eq!(
            value_literal(&crate::session::vars::VarValue::Text(b"a'b".to_vec())),
            "'a''b'"
        );
        assert_eq!(
            value_literal(&crate::session::vars::VarValue::Integer("0".into())),
            "0"
        );
    }
}
