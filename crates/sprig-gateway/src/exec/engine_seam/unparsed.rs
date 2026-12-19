//! What a statement answers when nothing in the gateway reads it, on an
//! engine tenant (SE2010): the port's server's syntax error (1064) for text
//! that isn't SQL in its dialect, and 39960 for SQL the server takes that
//! the engine doesn't run yet. Behaviour from black-box runs against
//! `mysql:8.4` and `mariadb:11.8`.
//!
//! | Text | Answer |
//! |---|---|
//! | one of the statements below the engine doesn't run (`HELP`, `HANDLER`, `SIGNAL`, `INSTALL PLUGIN`, `PURGE BINARY LOGS`, replication, ...), on the port whose server has it | 39960 naming it |
//! | a construct below inside a statement (`INTO OUTFILE`, `INTO @v`, `SOUNDS LIKE`, `WEIGHT_STRING`, `LOW_PRIORITY` and the like; 3307: `PROCEDURE ANALYSE`, `FOR SYSTEM_TIME`, `LIMIT ROWS EXAMINED`, `WAIT n`) | 39960 naming it |
//! | anything else the parser stops on | 1064, "near '<the text from where it stopped>' at line <n>" (`''` and the last line at the end of the text) |
//! | text the parser reads but the server doesn't: `SHOW` without a word the server knows after it, `DEALLOCATE` without `PREPARE`, `BEGIN` followed by anything but `WORK` (3307: or `NOT ATOMIC`) | 1064 near that word |
//!
//! A statement of a kind the server has is answered 39960 whatever
//! follows its first words: the gateway can't tell a mistake in it.
//!
//! Text the parser reads and the port's server refuses ([`refused`],
//! SE2090, SE2091), judged on the parsed statement and placed in the
//! client's text:
//!
//! | Text | Answer |
//! |---|---|
//! | `LEFT` or `RIGHT JOIN` without `ON` or `USING` | 1064 near what follows the joined table |
//! | an aggregate with nothing between its parentheses (`MAX()`) | 1064 near `)` |
//! | a cast (`CAST`, `CONVERT`) to a type the port's server doesn't cast to (MySQL: `INT`, `VARCHAR`, `TEXT`; MariaDB: `JSON`, `YEAR`, `REAL`, `FLOAT(n)`) | 1064 near where its grammar stops; MariaDB: 4161 "Unknown data type" for a name that isn't a keyword |
//! | 3307: `TABLE t`, `VALUES ROW(..)`, `MEMBER OF`, `EXPLAIN ANALYZE` | 1064 near `TABLE`, `ROW`, `OF`, `ANALYZE` |
//! | 3307: `EXPLAIN FORMAT=TREE` | 1791 |
//! | 3306: MariaDB's `EXPLAIN PARTITIONS` (also `DESCRIBE`) | 1064 near the statement after it |
//! | a call whose argument count the server reads as grammar outside its bounds (`NOW(1, 2)`, `CURDATE(1)`, `DAY()`; SE2525) | 1064 near where its grammar stops |
//! | a reserved word as an alias after `AS` (`SELECT 1 AS select`, `FROM t AS order`; each server's list; SE2525) | 1064 near the word |
//! | 3306: a cast to `... ARRAY` in a query or a write | 1235 |
//!
//! Also (SE2525): a client's text statement with a `?` placeholder is
//! 1064 near it ([`placeholder`]); the engine's 1582 names the function
//! as the client wrote it ([`written_function`]); `db.t.c` of a database
//! the tenant doesn't have is 1054 naming the clause, 1109 or 1051
//! ([`unknown_database`]).

use sprig_common::{SprigCode, SprigError};
use sprig_proto_mysql::Persona;
use sprig_sql::lex::{self, LexOptions, Token, TokenKind};

use crate::engine::not_on_engine;
use sqlparser::ast::{self, Expr, Statement, Visit, Visitor};
use std::ops::ControlFlow;

/// The engine's refusal of a text none of its binders could read (the
/// statement's own words, after "This statement can't run on the storage
/// engine yet: ").
pub(super) const UNPARSED: &str = "a statement the engine can't parse";

/// The answer for `text`, which nothing in the gateway could read: 39960
/// naming what it uses that the engine doesn't run yet, else the server's
/// syntax error; `None` when the parser reads it and the server would too
/// (the caller's error stands).
pub(crate) fn answer(text: &[u8], persona: Persona) -> Option<SprigError> {
    let mysql = persona == Persona::MySql84;
    // SprigDB's own statements are never judged by the servers' grammar.
    if sprig_statement(text, persona) {
        return None;
    }
    if let Some(what) = not_yet(text, persona) {
        return Some(not_on_engine(what));
    }
    if let Some(e) = named_format(text, persona) {
        return Some(e);
    }
    if let Some((t, at)) = super::syntax_stop(text, mysql) {
        // A cast the server refuses before the parser's stop is the
        // server's answer (the parser reads few of the refused types).
        let t = t.as_bytes();
        let end = |a: Option<usize>| a.unwrap_or(usize::MAX);
        let toks = tokens(t, persona);
        // MariaDB stops at a query's `TABLE` (`(TABLE t)`), where the
        // parser read on to the name.
        let at = match at.and_then(|a| toks.iter().position(|x| x.start as usize == a)) {
            Some(k) if !mysql && k > 0 && word(&toks, t, k - 1) == "TABLE" => {
                if table_query(&toks, t, k - 1) {
                    Some(toks[k - 1].start as usize)
                } else {
                    at
                }
            }
            _ => at,
        };
        return Some(match cast_stop(&toks, t, mysql) {
            Some(CastBad::Stop(c)) if end(c) <= end(at) => near_error(t, c, mysql),
            Some(CastBad::Unknown(name, c)) if c <= end(at) => unknown_type(&name),
            Some(CastBad::Array(c))
                if c <= end(at)
                    && (is_punct(&toks, t, 0, b"(")
                        || matches!(
                            word(&toks, t, 0).as_str(),
                            "SELECT" | "WITH" | "INSERT" | "REPLACE" | "UPDATE" | "DELETE"
                        )) =>
            {
                cast_array()
            }
            _ => near_error(t, at, mysql),
        });
    }
    // Read by the parser: what the server refuses in it, if anything.
    let t = String::from_utf8_lossy(text);
    sqlparser::parser::Parser::parse_sql(&sprig_plan::dialect::SprigMySql, &t)
        .ok()
        .and_then(|stmts| stmts.iter().find_map(|s| refused(s, text, persona)))
        .or_else(|| rejected(text, persona))
}

/// The server's 1064 for a statement that ends before it is whole (`DROP
/// TABLE`, `CREATE DATABASE`): the parser wanted more at its end. `None`
/// for anything else, as a statement the catalog can't route may be valid
/// SQL the parser doesn't read (SE2010).
pub(crate) fn cut_short(text: &[u8], persona: Persona) -> Option<SprigError> {
    if sprig_statement(text, persona) {
        return None;
    }
    let t = String::from_utf8_lossy(text);
    let t = t.trim().trim_end_matches(';').trim_end();
    match sqlparser::parser::Parser::parse_sql(&sprig_plan::dialect::SprigMySql, t) {
        Err(e) if e.to_string().contains("found: EOF") => {
            Some(near_error(t.as_bytes(), None, persona == Persona::MySql84))
        }
        _ => None,
    }
}

/// Whether `e` is an engine binder's refusal of text it couldn't parse
/// (39960, "... can't parse").
pub(super) fn is_unparsed(e: &SprigError) -> bool {
    e.code() == Some(SprigCode::NotOnEngine) && e.message.ends_with("can't parse")
}

/// [`answer`] for an engine binder's refusal `e` of `client` (the text as
/// the client sent it); other errors as they are.
pub(super) fn or_unparsed(e: SprigError, client: &[u8], persona: Persona) -> SprigError {
    if is_unparsed(&e) {
        answer(client, persona).unwrap_or(e)
    } else {
        e
    }
}

/// The statement's tokens without trivia or the `;` that ends it.
fn tokens(text: &[u8], persona: Persona) -> Vec<Token> {
    let mut t: Vec<Token> = lex::lex(text, &LexOptions::for_persona(persona))
        .unwrap_or_default()
        .into_iter()
        .filter(|t| !t.kind.is_trivia())
        .collect();
    while t
        .last()
        .is_some_and(|l| l.kind == TokenKind::Punct && l.bytes(text) == b";")
    {
        t.pop();
    }
    t
}

/// Token `i` as an upper-case word; empty for anything else.
fn word(t: &[Token], text: &[u8], i: usize) -> String {
    t.get(i)
        .filter(|t| t.kind == TokenKind::Word)
        .map(|t| String::from_utf8_lossy(t.bytes(text)).to_ascii_uppercase())
        .unwrap_or_default()
}

/// What `text` uses that its port's server takes and the engine doesn't
/// run yet; `None` for anything else.
// One arm per statement form and server, as the servers' manuals list them.
#[allow(clippy::match_same_arms)]
fn not_yet(text: &[u8], persona: Persona) -> Option<&'static str> {
    let my = persona == Persona::MySql84;
    let t = tokens(text, persona);
    let w = |i: usize| word(&t, text, i);
    let (first, second) = (w(0), w(1));
    let kind = match (first.as_str(), second.as_str()) {
        ("HELP", _) => Some("HELP"),
        ("CACHE", "INDEX") => Some("CACHE INDEX"),
        ("LOAD", "INDEX") => Some("LOAD INDEX INTO CACHE"),
        ("LOAD", "XML") => Some("LOAD XML"),
        ("HANDLER", _) => Some("HANDLER"),
        ("INSTALL" | "UNINSTALL", "PLUGIN" | "SONAME") => Some("plugins"),
        ("INSTALL" | "UNINSTALL", "COMPONENT") if my => Some("components"),
        ("PURGE", "BINARY" | "MASTER") => Some("PURGE BINARY LOGS"),
        ("START" | "STOP", "REPLICA" | "SLAVE") => Some("replication"),
        ("START" | "STOP", "ALL") if !my => Some("replication"),
        ("START" | "STOP", "GROUP_REPLICATION") if my => Some("group replication"),
        ("CHANGE", "REPLICATION") if my => Some("replication"),
        ("CHANGE", "MASTER") if !my => Some("replication"),
        ("RESET", "BINARY" | "REPLICA" | "PERSIST") if my => Some("RESET"),
        ("RESET", "MASTER" | "SLAVE" | "REPLICA") if !my => Some("RESET"),
        ("BINLOG", _) => Some("BINLOG"),
        ("SIGNAL" | "RESIGNAL", _) => Some("SIGNAL and RESIGNAL"),
        ("SHUTDOWN", _) => Some("SHUTDOWN"),
        ("RESTART", _) if my => Some("RESTART"),
        ("CLONE", _) if my => Some("CLONE"),
        ("IMPORT", "TABLE") if my => Some("IMPORT TABLE"),
        ("LOCK" | "UNLOCK", "INSTANCE") if my => Some("LOCK INSTANCE FOR BACKUP"),
        ("ALTER", "INSTANCE") if my => Some("ALTER INSTANCE"),
        ("BACKUP", "STAGE" | "LOCK" | "UNLOCK") if !my => Some("BACKUP STAGE and BACKUP LOCK"),
        ("SET" | "CREATE" | "ALTER" | "DROP", "RESOURCE") if my => Some("resource groups"),
        ("CREATE" | "DROP", "SPATIAL") if my => Some("spatial reference systems"),
        ("CREATE", "OR") if my && w(2) == "REPLACE" && w(3) == "SPATIAL" => {
            Some("spatial reference systems")
        }
        ("CREATE" | "ALTER" | "DROP", "TABLESPACE" | "UNDO") if my => Some("tablespaces"),
        ("CREATE" | "ALTER" | "DROP", "LOGFILE") if my => Some("log file groups"),
        ("EXPLAIN" | "DESCRIBE" | "DESC", "FOR") => Some("EXPLAIN FOR CONNECTION"),
        ("SHOW", "EXPLAIN" | "ANALYZE") if !my => Some("SHOW EXPLAIN"),
        ("BEGIN", "NOT") if !my => Some("compound statements (BEGIN NOT ATOMIC)"),
        _ => None,
    };
    if kind.is_some() {
        return kind;
    }
    let modifiers = matches!(first.as_str(), "INSERT" | "REPLACE" | "UPDATE" | "DELETE");
    for i in 0..t.len() {
        let here = w(i);
        let next = w(i + 1);
        let next_is = |k: TokenKind| t.get(i + 1).is_some_and(|n| n.kind == k);
        let next_open = t
            .get(i + 1)
            .is_some_and(|n| n.kind == TokenKind::Punct && n.bytes(text) == b"(");
        let found = match here.as_str() {
            "INTO" if matches!(next.as_str(), "OUTFILE" | "DUMPFILE") => {
                Some("SELECT ... INTO OUTFILE")
            }
            "INTO" if next_is(TokenKind::UserVar) && first != "INSERT" && first != "REPLACE" => {
                Some("SELECT ... INTO a variable")
            }
            "SOUNDS" if next == "LIKE" => Some("SOUNDS LIKE"),
            "WEIGHT_STRING" if next_open => Some("WEIGHT_STRING"),
            "LOW_PRIORITY" | "HIGH_PRIORITY" | "DELAYED" | "QUICK" if modifiers && i <= 3 => {
                Some("LOW_PRIORITY, HIGH_PRIORITY, DELAYED and QUICK")
            }
            "PROCEDURE" if !my && next == "ANALYSE" => Some("PROCEDURE ANALYSE"),
            "FOR" if !my && next == "SYSTEM_TIME" => Some("system-versioned tables"),
            "ROWS" if !my && next == "EXAMINED" => Some("LIMIT ROWS EXAMINED"),
            "WAIT" if !my && next_is(TokenKind::Number) => Some("a lock wait in seconds (WAIT n)"),
            _ => None,
        };
        if found.is_some() {
            return found;
        }
    }
    None
}

/// The words MySQL 8.4 takes after `SHOW` (black-box: `SHOW <word> x` is
/// 1064 near `x`, not near the word).
const SHOW_MYSQL: &[&str] = &[
    "BINARY",
    "BINLOG",
    "CHARACTER",
    "CHARSET",
    "COLLATION",
    "COLUMNS",
    "CREATE",
    "DATABASES",
    "ENGINE",
    "ENGINES",
    "ERRORS",
    "EVENTS",
    "EXTENDED",
    "FIELDS",
    "FULL",
    "FUNCTION",
    "GLOBAL",
    "GRANTS",
    "INDEX",
    "INDEXES",
    "KEYS",
    "LOCAL",
    "OPEN",
    "PARSE_TREE",
    "PLUGINS",
    "PRIVILEGES",
    "PROCEDURE",
    "PROCESSLIST",
    "PROFILE",
    "PROFILES",
    "RELAYLOG",
    "REPLICA",
    "REPLICAS",
    "SCHEMAS",
    "SESSION",
    "STATUS",
    "STORAGE",
    "TABLE",
    "TABLES",
    "TRIGGERS",
    "VARIABLES",
    "WARNINGS",
];

/// The words MariaDB 11.8 takes after `SHOW` (as [`SHOW_MYSQL`]).
const SHOW_MARIADB: &[&str] = &[
    "ALL",
    "ANALYZE",
    "AUTHORS",
    "BINARY",
    "BINLOG",
    "CHARACTER",
    "CHARSET",
    "CLIENT_STATISTICS",
    "COLLATION",
    "COLUMNS",
    "CONTRIBUTORS",
    "CREATE",
    "DATABASES",
    "ENGINE",
    "ENGINES",
    "ERRORS",
    "EVENTS",
    "EXPLAIN",
    "FIELDS",
    "FULL",
    "FUNCTION",
    "GLOBAL",
    "GRANTS",
    "INDEX",
    "INDEXES",
    "INDEX_STATISTICS",
    "KEYS",
    "LOCAL",
    "MASTER",
    "OPEN",
    "PACKAGE",
    "PLUGINS",
    "PRIVILEGES",
    "PROCEDURE",
    "PROCESSLIST",
    "PROFILE",
    "PROFILES",
    "RELAYLOG",
    "REPLICA",
    "SCHEMAS",
    "SESSION",
    "SLAVE",
    "STATUS",
    "STORAGE",
    "TABLE",
    "TABLES",
    "TABLE_STATISTICS",
    "TRIGGERS",
    "USER_STATISTICS",
    "VARIABLES",
    "WARNINGS",
];

/// The server's 1064 for text the parser reads but the server doesn't (see
/// the module docs); `None` for anything else.
fn rejected(text: &[u8], persona: Persona) -> Option<SprigError> {
    let my = persona == Persona::MySql84;
    let t = tokens(text, persona);
    let w = |i: usize| word(&t, text, i);
    // Where the server stops: token `i`, or the end of the text.
    let at = |i: usize| t.get(i).map(|x| x.start as usize);
    let stop = match w(0).as_str() {
        "SHOW" => {
            let second = w(1);
            let known = if my { SHOW_MYSQL } else { SHOW_MARIADB };
            let count = second == "COUNT"
                && t.get(2)
                    .is_some_and(|n| n.kind == TokenKind::Punct && n.bytes(text) == b"(");
            if count || known.contains(&second.as_str()) {
                return None;
            }
            at(1)
        }
        "DEALLOCATE" if w(1) != "PREPARE" => at(1),
        "BEGIN" => match w(1).as_str() {
            _ if t.len() == 1 => return None,
            "WORK" if t.len() == 2 => return None,
            "WORK" => at(2),
            "NOT" if !my => return None,
            _ => at(1),
        },
        _ => return None,
    };
    Some(near_error(text, stop, my))
}

/// 1791 for `EXPLAIN FORMAT=<name>` when the port's server has no such
/// format (MySQL: `TRADITIONAL`, `JSON`, `TREE`; MariaDB: `TRADITIONAL`,
/// `JSON`), the name as written; `None` for one it has.
fn explain_format(name: &str, mysql: bool) -> Option<SprigError> {
    let known: &[&str] = if mysql {
        &["TRADITIONAL", "JSON", "TREE"]
    } else {
        &["TRADITIONAL", "JSON"]
    };
    if known.iter().any(|k| k.eq_ignore_ascii_case(name)) {
        return None;
    }
    Some(SprigError::standard(
        1791,
        *b"HY000",
        if mysql {
            format!("Unknown EXPLAIN format name: '{name}'")
        } else {
            format!("Unknown EXPLAIN/ANALYZE format name: '{name}'")
        },
    ))
}

/// The servers' answer for a call of a function the engine doesn't have
/// (`e`, its 39960) when the port's server has no such built-in either
/// (SE2092): 1305 "FUNCTION <db>.<name> does not exist", the name as the
/// client wrote it, in the current database `db` (MySQL with none: 1046;
/// MariaDB: the bare name). `None`: `e` stands.
pub(crate) fn no_such_function(
    e: &SprigError,
    client: &[u8],
    persona: Persona,
    db: Option<&str>,
) -> Option<SprigError> {
    if e.code() != Some(SprigCode::NotOnEngine) {
        return None;
    }
    let (_, rest) = e
        .message
        .split_once("a function it doesn't have (FUNCTION ")?;
    let name = rest.strip_suffix(" does not exist)")?;
    let bare = name.rsplit('.').next().unwrap_or(name);
    if super::builtins::is_builtin(bare, persona) {
        return None;
    }
    let t = tokens(client, persona);
    let i = (0..t.len()).find(|&i| {
        t[i].kind.is_ident_like()
            && lex::ident_value(t[i].bytes(client)).eq_ignore_ascii_case(bare.as_bytes())
            && is_punct(&t, client, i + 1, b"(")
    })?;
    let written = String::from_utf8_lossy(&lex::ident_value(t[i].bytes(client))).into_owned();
    let qualifier = (i >= 2 && is_punct(&t, client, i - 1, b".") && t[i - 2].kind.is_ident_like())
        .then(|| String::from_utf8_lossy(&lex::ident_value(t[i - 2].bytes(client))).into_owned());
    let shown = match (qualifier, db) {
        (Some(q), _) => format!("{q}.{written}"),
        (None, Some(d)) => format!("{d}.{written}"),
        (None, None) if persona == Persona::MySql84 => {
            return Some(SprigError::standard(
                1046,
                *b"3D000",
                "No database selected",
            ));
        }
        (None, None) => written,
    };
    Some(SprigError::standard(
        1305,
        *b"42000",
        format!("FUNCTION {shown} does not exist"),
    ))
}

/// The servers' 1064 for a client's text statement holding a `?`
/// placeholder outside a string or comment, near it: only a prepared
/// statement takes one. `None` for anything else, and for SprigDB's own
/// statements.
pub(crate) fn placeholder(text: &[u8], persona: Persona) -> Option<SprigError> {
    if !text.contains(&b'?') {
        return None;
    }
    let t = tokens(text, persona);
    let q = t.iter().find(|x| x.kind == TokenKind::Param)?;
    if sprig_statement(text, persona) {
        return None;
    }
    Some(near_error(
        text,
        Some(q.start as usize),
        persona == Persona::MySql84,
    ))
}

/// The servers' 1064 for a text that starts with a word only a clause
/// starts with (`WHERE t.id = 1`, `FROM t`), near it; `None` otherwise.
pub(crate) fn clause_first(text: &[u8], persona: Persona) -> Option<SprigError> {
    let t = tokens(text, persona);
    matches!(
        word(&t, text, 0).as_str(),
        "WHERE"
            | "FROM"
            | "ORDER"
            | "GROUP"
            | "HAVING"
            | "LIMIT"
            | "ON"
            | "USING"
            | "JOIN"
            | "UNION"
            | "INTO"
            | "AND"
            | "OR"
    )
    .then(|| near_error(text, Some(t[0].start as usize), persona == Persona::MySql84))
}

/// The engine's 1582 ("Incorrect parameter count in the call to native
/// function 'NAME'") with the name as the client wrote it, as both servers
/// show it (`'abs'`, `'Date_Format'`); `None`: `e` stands (another error,
/// an aggregate, or no call of that name in `client`).
pub(crate) fn written_function(
    e: &SprigError,
    client: &[u8],
    persona: Persona,
) -> Option<SprigError> {
    const HEAD: &str = "Incorrect parameter count in the call to native function '";
    if e.protocol().mysql_errno != 1582 {
        return None;
    }
    let name = e.message.strip_prefix(HEAD)?.strip_suffix('\'')?;
    if AGGREGATES.iter().any(|a| a.eq_ignore_ascii_case(name)) {
        return None;
    }
    let t = tokens(client, persona);
    let i = (0..t.len()).find(|&i| {
        t[i].kind == TokenKind::Word
            && t[i].bytes(client).eq_ignore_ascii_case(name.as_bytes())
            && is_punct(&t, client, i + 1, b"(")
    })?;
    let written = String::from_utf8_lossy(t[i].bytes(client));
    (written != name).then(|| SprigError::standard(1582, *b"42000", format!("{HEAD}{written}'")))
}

/// The servers' answer, in place of 1049, for a statement naming `db.x`
/// where the tenant has no database `db` (SE2092): 1305 "FUNCTION db.f
/// does not exist" for a call `db.f(..)` (both servers), and on MariaDB
/// 1146 "Table 'db.t' doesn't exist" for a table of a query or a write
/// (MySQL answers 1049 there). `None`: 1049 stands.
pub(crate) fn unknown_database(text: &[u8], db: &str, persona: Persona) -> Option<SprigError> {
    let t = tokens(text, persona);
    let value =
        |i: usize| String::from_utf8_lossy(&lex::ident_value(t[i].bytes(text))).into_owned();
    let i = (0..t.len()).find(|&i| {
        t[i].kind.is_ident_like()
            && (i == 0 || !is_punct(&t, text, i - 1, b"."))
            && value(i).eq_ignore_ascii_case(db)
            && is_punct(&t, text, i + 1, b".")
            && t.get(i + 2).is_some_and(|n| n.kind.is_ident_like())
    })?;
    let (q, name) = (value(i), value(i + 2));
    // `db.f(` is a call, except where a table is named (`INSERT INTO db.t
    // (a)`, `CREATE TABLE db.t (a INT)`).
    let table_word = i > 0
        && matches!(
            word(&t, text, i - 1).as_str(),
            "TABLE"
                | "INTO"
                | "FROM"
                | "JOIN"
                | "UPDATE"
                | "VIEW"
                | "EXISTS"
                | "REFERENCES"
                | "ON"
                | "DESCRIBE"
                | "DESC"
                | "TRUNCATE"
                | "PROCEDURE"
                | "FUNCTION"
                | "TRIGGER"
                | "LIKE"
                | "REPLACE"
        );
    if !table_word && is_punct(&t, text, i + 3, b"(") {
        return Some(SprigError::standard(
            1305,
            *b"42000",
            format!("FUNCTION {q}.{name} does not exist"),
        ));
    }
    // `db.t.c` (`db.t.*`): a column (table) of a table the statement
    // doesn't name.
    if is_punct(&t, text, i + 3, b".") {
        return column_of_unknown_database(&t, text, i, persona == Persona::MySql84);
    }
    if persona != Persona::MariaDb {
        return None;
    }
    let reads = match word(&t, text, 0).as_str() {
        "SELECT" | "WITH" | "INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "DESCRIBE" | "DESC"
        | "EXPLAIN" | "TABLE" | "(" => true,
        "SHOW" => {
            let k = usize::from(word(&t, text, 1) == "FULL") + 1;
            matches!(
                word(&t, text, k).as_str(),
                "COLUMNS" | "FIELDS" | "INDEX" | "INDEXES" | "KEYS"
            )
        }
        _ => is_punct(&t, text, 0, b"("),
    };
    reads
        .then(|| SprigError::standard(1146, *b"42S02", format!("Table '{q}.{name}' doesn't exist")))
}

/// [`unknown_database`] for `db.t.c` at token `i`: 1054 "Unknown column
/// 'db.t.c' in '<clause>'" with each server's name of the clause it is in,
/// 1109 in a `SELECT` without `FROM`, 1051 "Unknown table 'db.t'" for
/// `db.t.*` (black-box, 18 Dec 2026). `None` in another clause.
fn column_of_unknown_database(
    t: &[Token],
    text: &[u8],
    i: usize,
    mysql: bool,
) -> Option<SprigError> {
    let value =
        |k: usize| String::from_utf8_lossy(&lex::ident_value(t[k].bytes(text))).into_owned();
    let (q, table) = (value(i), value(i + 2));
    if t.get(i + 4).is_some_and(|x| x.bytes(text) == b"*") {
        return Some(SprigError::standard(
            1051,
            *b"42S02",
            format!("Unknown table '{q}.{table}'"),
        ));
    }
    if !t.get(i + 4).is_some_and(|x| x.kind.is_ident_like()) {
        return None;
    }
    let column = value(i + 4);
    // The clause: the nearest clause word before it at its depth.
    let mut depth = 0usize;
    let mut clause = None;
    let mut start = 0;
    for k in (0..i).rev() {
        if is_punct(t, text, k, b")") {
            depth += 1;
        } else if is_punct(t, text, k, b"(") {
            if depth == 0 {
                // A subquery's own clauses end at its `(`.
                if clause.is_some() {
                    break;
                }
                continue;
            }
            depth -= 1;
        } else if depth == 0 && clause.is_none() {
            let w = word(t, text, k);
            let by = word(t, text, k + 1) == "BY";
            clause = match w.as_str() {
                // An `UPDATE`'s `SET` values: as a select list.
                "SELECT" | "SET" => Some(("field list", "SELECT")),
                "WHERE" => Some(("where clause", "WHERE")),
                "HAVING" => Some(("having clause", "HAVING")),
                "ORDER" if by => Some(("order clause", "ORDER BY")),
                "GROUP" if by => Some(("group statement", "GROUP BY")),
                "VALUES" => Some(("field list", "VALUES")),
                "ON" | "USING" | "LIMIT" | "INTO" | "FROM" | "JOIN" => return None,
                _ => None,
            };
            if clause.is_some() {
                start = k;
            }
        }
    }
    let (my, ma) = clause?;
    // A `SELECT` with no `FROM` after it: no table to look in.
    if my == "field list" && word(t, text, start) == "SELECT" {
        let mut depth = 0usize;
        let from = t.iter().enumerate().skip(start + 1).any(|(k, _)| {
            if is_punct(t, text, k, b"(") {
                depth += 1;
            } else if is_punct(t, text, k, b")") {
                depth = depth.saturating_sub(1);
            }
            depth == 0 && word(t, text, k) == "FROM"
        });
        if !from {
            return Some(SprigError::standard(
                1109,
                *b"42S02",
                format!(
                    "Unknown table '{q}.{table}' in {}",
                    if mysql { "field list" } else { "SELECT" }
                ),
            ));
        }
    }
    Some(SprigError::standard(
        1054,
        *b"42S22",
        format!(
            "Unknown column '{q}.{table}.{column}' in '{}'",
            if mysql { my } else { ma }
        ),
    ))
}

/// MariaDB's variable and status tables, which MySQL 8.4's
/// `information_schema` doesn't have (it has them in
/// `performance_schema`, read on 3306 through `compat::perfschema`).
const MARIADB_VARIABLE_TABLES: &[&str] = &[
    "SESSION_VARIABLES",
    "GLOBAL_VARIABLES",
    "SESSION_STATUS",
    "GLOBAL_STATUS",
];

/// 3306: MySQL 8.4's 1109 for a statement naming one of
/// [`MARIADB_VARIABLE_TABLES`] in `information_schema` (qualified, or
/// after `FROM` / `JOIN` when the current database `db` is
/// `information_schema`), the name as written (SE2094).
pub(crate) fn mariadb_variable_table(text: &[u8], db: Option<&str>) -> Option<SprigError> {
    const IS: &[u8] = b"information_schema";
    let in_is = db.is_some_and(|d| d.eq_ignore_ascii_case("information_schema"));
    if !in_is && !text.windows(IS.len()).any(|w| w.eq_ignore_ascii_case(IS)) {
        return None;
    }
    let t = tokens(text, Persona::MySql84);
    let value =
        |i: usize| String::from_utf8_lossy(&lex::ident_value(t[i].bytes(text))).into_owned();
    let i = (0..t.len()).find(|&i| {
        t[i].kind.is_ident_like()
            && MARIADB_VARIABLE_TABLES
                .iter()
                .any(|v| v.eq_ignore_ascii_case(&value(i)))
            && if i >= 2 && is_punct(&t, text, i - 1, b".") {
                t[i - 2].kind.is_ident_like()
                    && value(i - 2).eq_ignore_ascii_case("information_schema")
            } else {
                in_is
                    && i >= 1
                    && (matches!(word(&t, text, i - 1).as_str(), "FROM" | "JOIN")
                        || is_punct(&t, text, i - 1, b","))
            }
    })?;
    Some(SprigError::standard(
        1109,
        *b"42S02",
        format!("Unknown table '{}' in information_schema", value(i)),
    ))
}

/// The objects only SprigDB's statements create, alter, drop or show
/// (`CREATE STREAM`, `SHOW SINKS`, ...), and the routines whose SprigDB
/// forms (`LANGUAGE kirun`, `AFTER COMMIT`, `ON STREAM`, `ROLLOUT`,
/// `CASCADE`) the servers' grammar doesn't have.
const SPRIG_OBJECTS: &[&str] = &[
    "CONNECTION",
    "CONNECTIONS",
    "DEPENDENTS",
    "EXCHANGE",
    "EXCHANGES",
    "FUNCTION",
    "GRAPH",
    "GRAPHS",
    "INHERITABLE",
    "INHERITED",
    "PLATFORM",
    "POLICIES",
    "POLICY",
    "PROCEDURE",
    "PROPERTY",
    "QUEUE",
    "QUEUES",
    "RETRIEVAL",
    "SCHEDULE",
    "SCHEDULES",
    "SEARCH",
    "SHARE",
    "SHARES",
    "SINK",
    "SINKS",
    "SPACE",
    "SPACES",
    "SPRIG",
    "STREAM",
    "STREAMS",
    "ROLE",
    "TENANT",
    "TENANTS",
    "TRIGGER",
    "USER",
    "VALIDATION",
    "VALIDATIONS",
];

/// Words that make a `CREATE` / `ALTER TABLE` or `DATABASE`, or any
/// statement, SprigDB's own (inheritance, hierarchies, embedded columns,
/// tenants).
const SPRIG_WORDS: &[&str] = &[
    "DISCRIMINATOR",
    "EMBEDDING",
    "HIERARCHY",
    "INHERITABLE",
    "INHERITS",
    "SPRIG",
];

/// Whether `text` is one of SprigDB's own statements (streams, queues,
/// sinks, connections, spaces, shares, graphs and `GRAPH_TABLE`, logic in
/// its runtimes, policies, tenants, `SPRIG ...`, `TEST ...`, `ASK`, `...
/// FOR EACH TENANT`, `FAN IN`), or one the gateway's own layers read
/// whatever the parser makes of it (accounts and grants, `PREPARE`,
/// `EXECUTE`, `DO`): those layers answer it, and the servers' grammar never
/// judges it (a 1064 there would call valid SQL a typo).
pub(crate) fn sprig_statement(text: &[u8], persona: Persona) -> bool {
    let t = tokens(text, persona);
    let w = |i: usize| word(&t, text, i);
    let any = |words: &[&str]| (0..t.len()).any(|i| words.contains(&w(i).as_str()));
    // `... FOR EACH TENANT`, `FOR TENANT`, `FOR ALL TENANTS`, `IN TENANT`.
    let tenant_scope = (1..t.len()).any(|i| {
        matches!(w(i).as_str(), "TENANT" | "TENANTS")
            && matches!(w(i - 1).as_str(), "EACH" | "FOR" | "ALL" | "IN")
    });
    // `GRAPH_TABLE (...)` in a query; `FROM t FAN IN` / `FAN OUT`.
    let sprig_query = (0..t.len()).any(|i| {
        w(i) == "GRAPH_TABLE" || (w(i) == "FAN" && matches!(w(i + 1).as_str(), "IN" | "OUT"))
    });
    if tenant_scope || sprig_query {
        return true;
    }
    match w(0).as_str() {
        "ASK" | "TEST" | "BIND" | "UNBIND" | "SPRIG" | "PREPARE" | "EXECUTE" | "DO" | "GRANT"
        | "REVOKE" => true,
        "USE" => w(1) == "SPACE",
        "EXPLAIN" | "DESCRIBE" | "DESC" => matches!(w(1).as_str(), "FUNCTION" | "PROCEDURE"),
        "SHOW" => {
            let mut k = 1;
            while matches!(w(k).as_str(), "FULL" | "CREATE") {
                k += 1;
            }
            SPRIG_OBJECTS.contains(&w(k).as_str())
                && !matches!(w(k).as_str(), "FUNCTION" | "PROCEDURE" | "TRIGGER")
        }
        "CREATE" | "ALTER" | "DROP" | "RENAME" => {
            let mut k = 1;
            while matches!(
                w(k).as_str(),
                "OR" | "REPLACE" | "IF" | "NOT" | "EXISTS" | "TEMPORARY"
            ) {
                k += 1;
            }
            let object = w(k);
            if SPRIG_OBJECTS.contains(&object.as_str()) {
                return true;
            }
            // `CREATE DEFINER = u FUNCTION ...` and the like.
            if (k..t.len().min(k + 6))
                .any(|i| matches!(w(i).as_str(), "FUNCTION" | "PROCEDURE" | "TRIGGER"))
            {
                return true;
            }
            matches!(object.as_str(), "TABLE" | "DATABASE" | "SCHEMA")
                && (any(SPRIG_WORDS) || (object == "TABLE" && reference_option(&t, text)))
        }
        _ => false,
    }
}

/// SprigDB's `REFERENCE` table option (SE2466): `CREATE TABLE ...
/// REFERENCE`, `ALTER TABLE t REFERENCE = ON|OFF` (SE2732). The word alone
/// doesn't make a statement SprigDB's (a column may be named `reference`,
/// and a foreign key says `REFERENCES`): only outside parentheses, followed
/// by `=` or ending the statement, or right after the column list.
fn reference_option(t: &[Token], text: &[u8]) -> bool {
    let mut depth = 0i32;
    for (i, tok) in t.iter().enumerate() {
        match tok.bytes(text) {
            b"(" => depth += 1,
            b")" => depth -= 1,
            _ => {}
        }
        if depth == 0 && word(t, text, i) == "REFERENCE" {
            let next = t.get(i + 1).map(|n| n.bytes(text));
            let after_columns = i
                .checked_sub(1)
                .and_then(|p| t.get(p))
                .is_some_and(|p| p.bytes(text) == b")");
            if matches!(next, None | Some(b"=")) || after_columns {
                return true;
            }
        }
    }
    false
}

/// `EXPLAIN FORMAT=<name>` naming a format the port's server doesn't
/// have: its 1791 (a name the parser doesn't read is still the server's
/// check, not a syntax error).
fn named_format(text: &[u8], persona: Persona) -> Option<SprigError> {
    let t = tokens(text, persona);
    if !matches!(word(&t, text, 0).as_str(), "EXPLAIN" | "DESCRIBE" | "DESC")
        || word(&t, text, 1) != "FORMAT"
        || t.get(2).is_none_or(|x| x.bytes(text) != b"=")
    {
        return None;
    }
    let f = t.get(3)?;
    let name = match f.kind {
        TokenKind::Word | TokenKind::QuotedIdent => lex::ident_value(f.bytes(text)).into_owned(),
        TokenKind::String => {
            let b = f.bytes(text);
            b.get(1..b.len().saturating_sub(1))?.to_vec()
        }
        _ => return None,
    };
    explain_format(&String::from_utf8_lossy(&name), persona == Persona::MySql84)
}

/// What a parsed statement holds that its port's server may refuse; the
/// client's text says where (and, for casts, whether).
// One flag per construct, set by the walk.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Default)]
struct Marks {
    /// `LEFT` / `RIGHT JOIN` without `ON` or `USING`.
    join: bool,
    /// An aggregate called with nothing between its parentheses.
    empty_aggregate: bool,
    /// A `CAST` or `CONVERT` to a type.
    cast: bool,
    /// `TABLE t` as a query.
    table: bool,
    /// `VALUES ROW(..)` as a query.
    values_row: bool,
    /// `x MEMBER OF (..)`.
    member_of: bool,
    /// `EXPLAIN FORMAT=TREE`.
    tree: bool,
    /// `EXPLAIN ANALYZE` (MariaDB's `ANALYZE <query>` reads so too).
    analyze: bool,
    /// MariaDB's `EXPLAIN PARTITIONS`.
    partitions: bool,
    /// A call whose argument count the port's server reads as grammar
    /// ([`GRAMMAR_ARGS`]) with a count its grammar doesn't take.
    arity: bool,
    /// The unquoted aliases written after `AS`, upper-case, and whether
    /// each names a table.
    aliases: Vec<(String, bool)>,
    /// Judging for MySQL's port (else MariaDB's).
    mysql: bool,
}

/// The aggregates both servers read as grammar: `f()` is their 1064.
const AGGREGATES: &[&str] = &[
    "AVG",
    "BIT_AND",
    "BIT_OR",
    "BIT_XOR",
    "COUNT",
    "GROUP_CONCAT",
    "JSON_ARRAYAGG",
    "JSON_OBJECTAGG",
    "MAX",
    "MIN",
    "STD",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "SUM",
    "VARIANCE",
    "VAR_POP",
    "VAR_SAMP",
];

/// Calls whose arguments the servers read as grammar (black-box, 18 Dec
/// 2026: each name called with 0 to 3 arguments on `mysql:8.4` and
/// `mariadb:11.8`): `(name, fewest, most, MySQL's, MariaDB's)`. A call
/// outside the bounds is that server's 1064: near its `)` with too few,
/// near the first argument too many when it takes none, and else near the
/// comma before the first argument too many (MySQL) or the byte after it
/// (MariaDB). The other server answers 1582 or runs it: unchanged.
const GRAMMAR_ARGS: &[(&str, usize, usize, bool, bool)] = &[
    // An optional fractional-seconds precision.
    ("NOW", 0, 1, true, true),
    ("CURRENT_TIMESTAMP", 0, 1, true, true),
    ("LOCALTIME", 0, 1, true, true),
    ("LOCALTIMESTAMP", 0, 1, true, true),
    ("SYSDATE", 0, 1, true, true),
    ("CURTIME", 0, 1, true, true),
    ("CURRENT_TIME", 0, 1, true, true),
    ("UTC_TIME", 0, 1, true, true),
    ("UTC_TIMESTAMP", 0, 1, true, true),
    // No arguments.
    ("CURDATE", 0, 0, true, true),
    ("CURRENT_DATE", 0, 0, true, true),
    ("UTC_DATE", 0, 0, true, true),
    ("CURRENT_USER", 0, 0, true, true),
    ("SESSION_USER", 0, 0, true, true),
    ("SYSTEM_USER", 0, 0, true, true),
    ("USER", 0, 0, true, true),
    ("DATABASE", 0, 0, true, false),
    ("SCHEMA", 0, 0, true, false),
    ("ROW_COUNT", 0, 0, true, false),
    ("CURRENT_ROLE", 0, 0, false, true),
    // At least one.
    ("ASCII", 1, usize::MAX, true, true),
    ("CHAR", 1, usize::MAX, true, true),
    ("CHARSET", 1, usize::MAX, true, true),
    ("DATE", 1, usize::MAX, true, true),
    ("DAY", 1, usize::MAX, true, true),
    ("HOUR", 1, usize::MAX, true, true),
    ("MINUTE", 1, usize::MAX, true, true),
    ("MONTH", 1, usize::MAX, true, true),
    ("SECOND", 1, usize::MAX, true, true),
    ("TIME", 1, usize::MAX, true, true),
    ("TIMESTAMP", 1, usize::MAX, true, true),
    ("WEIGHT_STRING", 1, usize::MAX, true, true),
    ("YEAR", 1, usize::MAX, true, true),
    ("LAST_VALUE", 1, usize::MAX, true, true),
    ("COALESCE", 1, usize::MAX, true, false),
    ("COLLATION", 1, usize::MAX, true, false),
    ("LOG", 1, usize::MAX, true, false),
    ("REVERSE", 1, usize::MAX, true, false),
    ("WEEK", 1, usize::MAX, true, false),
    ("MICROSECOND", 1, usize::MAX, true, false),
    ("QUARTER", 1, usize::MAX, true, false),
    // JSON aggregates (MariaDB's `JSON_ARRAYAGG(a, b)` is its 1582).
    ("JSON_ARRAYAGG", 1, 1, true, false),
    ("JSON_OBJECTAGG", 2, 2, true, true),
];

/// [`GRAMMAR_ARGS`]' bounds for `name` on the port's server.
fn grammar_args(name: &str, mysql: bool) -> Option<(usize, usize)> {
    GRAMMAR_ARGS
        .iter()
        .find(|(n, _, _, my, ma)| n.eq_ignore_ascii_case(name) && if mysql { *my } else { *ma })
        .map(|&(_, lo, hi, _, _)| (lo, hi))
}

fn loose_join(joins: &[ast::Join]) -> bool {
    use ast::{JoinConstraint as C, JoinOperator as J};
    joins.iter().any(|j| {
        matches!(
            j.join_operator,
            J::Left(C::None) | J::LeftOuter(C::None) | J::Right(C::None) | J::RightOuter(C::None)
        )
    })
}

impl Visitor for Marks {
    type Break = ();

    fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> {
        fn body(m: &mut Marks, e: &ast::SetExpr) {
            match e {
                ast::SetExpr::Table(_) => m.table = true,
                ast::SetExpr::Values(v) if v.explicit_row => m.values_row = true,
                ast::SetExpr::SetOperation { left, right, .. } => {
                    body(m, left);
                    body(m, right);
                }
                _ => {}
            }
        }
        body(self, &q.body);
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &ast::Select) -> ControlFlow<()> {
        self.join |= s.from.iter().any(|t| loose_join(&t.joins));
        for item in &s.projection {
            if let ast::SelectItem::ExprWithAlias { alias, .. } = item
                && alias.quote_style.is_none()
            {
                self.aliases.push((alias.value.to_ascii_uppercase(), false));
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &ast::TableFactor) -> ControlFlow<()> {
        match t {
            ast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.join |= loose_join(&table_with_joins.joins),
            ast::TableFactor::Table { alias: Some(a), .. }
            | ast::TableFactor::Derived { alias: Some(a), .. }
                if a.explicit && a.name.quote_style.is_none() =>
            {
                self.aliases.push((a.name.value.to_ascii_uppercase(), true));
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        match e {
            // (The dialect turns `CAST(x AS CHAR CHARACTER SET cs)` into a
            // `CONVERT ... USING`.)
            Expr::Cast { .. } | Expr::Convert { .. } => self.cast = true,
            Expr::MemberOf(_) => self.member_of = true,
            // `CONVERT(x, DATE(1))` reads as a call.
            Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("CONVERT") => {
                self.cast = true;
            }
            Expr::Function(f)
                if matches!(&f.args, ast::FunctionArguments::List(l)
                    if l.args.is_empty() && l.clauses.is_empty())
                    && f.name.0.len() == 1
                    && AGGREGATES
                        .iter()
                        .any(|a| a.eq_ignore_ascii_case(&f.name.to_string())) =>
            {
                self.empty_aggregate = true;
            }
            Expr::Function(f) if f.name.0.len() == 1 => {
                if let ast::FunctionArguments::List(l) = &f.args
                    && let Some((lo, hi)) = grammar_args(&f.name.to_string(), self.mysql)
                    && !(lo..=hi).contains(&l.args.len())
                {
                    self.arity = true;
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &Statement) -> ControlFlow<()> {
        match s {
            Statement::Explain {
                format:
                    Some(
                        ast::AnalyzeFormatKind::Assignment(ast::AnalyzeFormat::TREE)
                        | ast::AnalyzeFormatKind::Keyword(ast::AnalyzeFormat::TREE),
                    ),
                ..
            } => self.tree = true,
            Statement::Explain { analyze: true, .. } => self.analyze = true,
            Statement::Explain { options, .. }
                if sprig_plan::dialect::asks_partitions(options.as_deref()) =>
            {
                self.partitions = true;
            }
            Statement::Update(u) => self.join |= loose_join(&u.table.joins),
            Statement::Delete(d) => {
                let (ast::FromTable::WithFromKeyword(f) | ast::FromTable::WithoutKeyword(f)) =
                    &d.from;
                self.join |= f.iter().any(|t| loose_join(&t.joins));
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// The port's server's error for `stmt`, parsed from `text` (the client's
/// text), when it holds what the parser reads and that server refuses (see
/// the module docs); `None` otherwise. With more than one, the first in
/// the text: a syntax error before a server's later check.
pub(super) fn refused(stmt: &Statement, text: &[u8], persona: Persona) -> Option<SprigError> {
    let maria = persona == Persona::MariaDb;
    let mut m = Marks {
        mysql: !maria,
        ..Marks::default()
    };
    let _ = stmt.visit(&mut m);
    m.aliases
        .retain(|(a, table)| super::builtins::is_reserved(a, persona, *table));
    if !(m.join
        || m.empty_aggregate
        || m.cast
        || m.arity
        || !m.aliases.is_empty()
        || (maria && (m.table || m.values_row || m.member_of || m.tree || m.analyze))
        || (!maria && m.partitions))
    {
        return None;
    }
    if sprig_statement(text, persona) {
        return None;
    }
    let t = tokens(text, persona);
    let mysql = !maria;
    let mut stops: Vec<Option<usize>> = Vec::new();
    let mut unknown = None;
    let mut array = false;
    if m.join {
        stops.extend(join_stop(&t, text));
    }
    if m.empty_aggregate {
        stops.extend(empty_aggregate_stop(&t, text));
    }
    if m.arity {
        stops.extend(arity_stop(&t, text, mysql));
    }
    stops.extend(alias_stop(&t, text, &m.aliases));
    if m.cast {
        match cast_stop(&t, text, mysql) {
            Some(CastBad::Stop(at)) => stops.push(at),
            Some(CastBad::Unknown(name, _)) => unknown = Some(name),
            // MySQL's `CAST(x AS UNSIGNED ARRAY)`: only a functional
            // index's key part takes it.
            Some(CastBad::Array(_)) => {
                array = matches!(
                    stmt,
                    Statement::Query(_)
                        | Statement::Insert(_)
                        | Statement::Update(_)
                        | Statement::Delete(_)
                );
            }
            None => {}
        }
    }
    // MariaDB's `EXPLAIN PARTITIONS`: MySQL stops at the statement after
    // `PARTITIONS` (MySQL 8.4 dropped the form).
    if mysql && m.partitions && word(&t, text, 1) == "PARTITIONS" {
        stops.push(t.get(2).map(|x| x.start as usize));
    }
    if maria {
        let at_word = |w: &str, ok: &dyn Fn(usize) -> bool| {
            (0..t.len())
                .find(|&i| word(&t, text, i) == w && ok(i))
                .map(|i| Some(t[i].start as usize))
        };
        if m.table {
            stops.extend(at_word("TABLE", &|i| table_query(&t, text, i)));
        }
        if m.values_row {
            stops.extend(at_word("ROW", &|i| {
                i > 0 && word(&t, text, i - 1) == "VALUES"
            }));
        }
        if m.member_of {
            stops.extend(at_word("OF", &|i| {
                i > 0 && word(&t, text, i - 1) == "MEMBER"
            }));
        }
        // MySQL's `EXPLAIN ANALYZE` (MariaDB's is `ANALYZE <query>`).
        if m.analyze && matches!(word(&t, text, 0).as_str(), "EXPLAIN" | "DESCRIBE" | "DESC") {
            stops.extend(at_word("ANALYZE", &|i| i == 1));
        }
    }
    // The first stop in the text (`None`: its end, after every other).
    if let Some(at) = stops.into_iter().min_by_key(|s| s.unwrap_or(usize::MAX)) {
        return Some(near_error(text, at, mysql));
    }
    if let Some(name) = unknown {
        return Some(unknown_type(&name));
    }
    if array {
        return Some(cast_array());
    }
    if maria && m.tree {
        let f = (0..t.len()).find(|&i| word(&t, text, i) == "FORMAT")?;
        let name = t.get(f + 2)?;
        return explain_format(
            &String::from_utf8_lossy(&lex::ident_value(name.bytes(text))),
            false,
        );
    }
    None
}

/// MariaDB's 4161 for a cast to a type name it doesn't know.
fn unknown_type(name: &str) -> SprigError {
    SprigError::standard(4161, *b"HY000", format!("Unknown data type: '{name}'"))
}

/// Where the server stops on the first reserved word among `aliases`
/// written after `AS` (`SELECT 1 AS select`, `FROM t AS order`).
/// A cast's `AS <type>` and the `AS` before a `CREATE`'s or `ALTER`'s
/// query (`CREATE VIEW v AS SELECT`) are passed over: their word isn't an
/// alias, even when it is a reserved alias of the statement (review18,
/// SE2579).
#[allow(clippy::option_option)] // as `join_stop`
fn alias_stop(t: &[Token], text: &[u8], aliases: &[(String, bool)]) -> Option<Option<usize>> {
    let ddl = matches!(word(t, text, 0).as_str(), "CREATE" | "ALTER");
    let mut query_seen = false;
    // The open parentheses around each token: whether a `CAST` opened it.
    let mut open: Vec<bool> = Vec::new();
    for i in 0..t.len() {
        if is_punct(t, text, i, b"(") {
            open.push(i > 0 && word(t, text, i - 1) == "CAST");
            continue;
        }
        if is_punct(t, text, i, b")") {
            open.pop();
            continue;
        }
        let w = word(t, text, i);
        let head = ddl && !query_seen && open.is_empty();
        if open.is_empty() && matches!(w.as_str(), "SELECT" | "WITH" | "VALUES" | "TABLE") {
            // `CREATE TABLE` names its table after `TABLE`: only a word
            // after a head `AS` starts the query.
            if !(ddl && w == "TABLE" && !query_seen) {
                query_seen = true;
            }
        }
        if i == 0 || t[i].kind != TokenKind::Word || word(t, text, i - 1) != "AS" {
            continue;
        }
        if open.last() == Some(&true) || head {
            continue;
        }
        if aliases.iter().any(|(a, _)| *a == w) {
            return Some(Some(t[i].start as usize));
        }
    }
    None
}

/// MySQL's 1235 for a cast to `... ARRAY` outside a functional index.
fn cast_array() -> SprigError {
    SprigError::standard(
        1235,
        *b"42000",
        "This version of MySQL doesn't yet support 'Use of CAST( .. AS .. ARRAY) outside of \
         functional index in CREATE(non-SELECT)/ALTER TABLE or in general expressions'",
    )
}

/// Where the port's server stops on the first call of [`GRAMMAR_ARGS`]
/// outside its bounds (see there).
#[allow(clippy::option_option)] // as `join_stop`
fn arity_stop(t: &[Token], text: &[u8], mysql: bool) -> Option<Option<usize>> {
    (0..t.len()).find_map(|i| {
        let (lo, hi) = grammar_args(&word(t, text, i), mysql)?;
        if !is_punct(t, text, i + 1, b"(") || (i > 0 && is_punct(t, text, i - 1, b".")) {
            return None;
        }
        let close = past_group(t, text, i + 1).checked_sub(1)?;
        let mut depth = 0usize;
        let mut commas = Vec::new();
        for k in i + 1..close {
            if is_punct(t, text, k, b"(") {
                depth += 1;
            } else if is_punct(t, text, k, b")") {
                depth = depth.saturating_sub(1);
            } else if depth == 1 && is_punct(t, text, k, b",") {
                commas.push(k);
            }
        }
        let n = if close == i + 2 { 0 } else { commas.len() + 1 };
        let at = |k: usize| Some(t.get(k).map(|x| x.start as usize));
        if n < lo {
            at(close)
        } else if n > hi && hi == 0 {
            at(i + 2)
        } else if n > hi {
            let c = t[commas[hi - 1]].start as usize;
            Some(Some(if mysql { c } else { c + 1 }))
        } else {
            None
        }
    })
}

fn is_punct(t: &[Token], text: &[u8], i: usize, p: &[u8]) -> bool {
    t.get(i)
        .is_some_and(|x| x.kind == TokenKind::Punct && x.bytes(text) == p)
}

/// Past the parenthesized group that opens at token `i`: the token after
/// its `)` (the end when there is none).
fn past_group(t: &[Token], text: &[u8], i: usize) -> usize {
    let mut depth = 0usize;
    for (k, _) in t.iter().enumerate().skip(i) {
        if is_punct(t, text, k, b"(") {
            depth += 1;
        } else if is_punct(t, text, k, b")") {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return k + 1;
            }
        }
    }
    t.len()
}

/// Words that end a joined table (its alias can't be one).
const AFTER_A_TABLE: &[&str] = &[
    "ON",
    "USING",
    "WHERE",
    "GROUP",
    "ORDER",
    "LIMIT",
    "HAVING",
    "WINDOW",
    "UNION",
    "EXCEPT",
    "INTERSECT",
    "LEFT",
    "RIGHT",
    "INNER",
    "CROSS",
    "NATURAL",
    "JOIN",
    "STRAIGHT_JOIN",
    "USE",
    "IGNORE",
    "FORCE",
    "FOR",
    "LOCK",
    "INTO",
    "PROCEDURE",
    "SET",
    "RETURNING",
    "PARTITION",
];

/// Where the servers stop on a `LEFT` / `RIGHT JOIN` without `ON` or
/// `USING`: the token after its table (with an alias, a partition list,
/// index hints), `Some(None)` at the end of the text.
#[allow(clippy::option_option)] // `None`: no such join; `Some(None)`: the end
fn join_stop(t: &[Token], text: &[u8]) -> Option<Option<usize>> {
    let w = |i: usize| word(t, text, i);
    for i in 0..t.len() {
        if !matches!(w(i).as_str(), "LEFT" | "RIGHT") {
            continue;
        }
        let mut j = i + 1;
        if w(j) == "OUTER" {
            j += 1;
        }
        if w(j) != "JOIN" {
            continue;
        }
        j += 1;
        // The table: a parenthesized one, or a name with its qualifiers.
        if is_punct(t, text, j, b"(") {
            j = past_group(t, text, j);
        } else {
            j += 1;
            while is_punct(t, text, j, b".") {
                j += 2;
            }
        }
        if w(j) == "PARTITION" && is_punct(t, text, j + 1, b"(") {
            j = past_group(t, text, j + 1);
        }
        if w(j) == "AS" {
            j += 2;
        } else if t.get(j).is_some_and(|x| {
            x.kind == TokenKind::QuotedIdent
                || (x.kind == TokenKind::Word && !AFTER_A_TABLE.contains(&w(j).as_str()))
        }) {
            j += 1;
        }
        // A derived table's column names.
        if is_punct(t, text, j, b"(") {
            j = past_group(t, text, j);
        }
        // Index hints.
        while matches!(w(j).as_str(), "USE" | "IGNORE" | "FORCE")
            && matches!(w(j + 1).as_str(), "INDEX" | "KEY")
        {
            j += 2;
            if w(j) == "FOR" {
                j += if w(j + 1) == "JOIN" { 2 } else { 3 };
            }
            j = past_group(t, text, j);
            if is_punct(t, text, j, b",") {
                j += 1;
            }
        }
        if matches!(w(j).as_str(), "ON" | "USING") {
            continue;
        }
        return Some(t.get(j).map(|x| x.start as usize));
    }
    None
}

/// Where the servers stop on an aggregate called with nothing between its
/// parentheses: the `)`.
#[allow(clippy::option_option)] // as `join_stop`
fn empty_aggregate_stop(t: &[Token], text: &[u8]) -> Option<Option<usize>> {
    (0..t.len()).find_map(|i| {
        let name = word(t, text, i);
        (AGGREGATES.contains(&name.as_str())
            && is_punct(t, text, i + 1, b"(")
            && is_punct(t, text, i + 2, b")"))
        .then(|| Some(t[i + 2].start as usize))
    })
}

/// Whether the `TABLE` at token `i` starts a query (`TABLE t`), not a
/// statement's word (`CREATE TABLE`, `LOCK TABLE`, ...).
fn table_query(t: &[Token], text: &[u8], i: usize) -> bool {
    if i == 0 {
        return true;
    }
    let before = word(t, text, i - 1);
    is_punct(t, text, i - 1, b"(")
        || matches!(
            before.as_str(),
            "UNION" | "EXCEPT" | "INTERSECT" | "ALL" | "DISTINCT" | "AS"
        )
        // `INSERT INTO t [(cols)] TABLE u`.
        || (matches!(word(t, text, 0).as_str(), "INSERT" | "REPLACE")
            && (is_punct(t, text, i - 1, b")")
                || t[i - 1].kind == TokenKind::QuotedIdent
                || (t[i - 1].kind == TokenKind::Word && before != "INTO")))
}

/// What is wrong with a cast's type.
enum CastBad {
    /// The servers' 1064 stops at this byte (`None`: the end of the text).
    Stop(Option<usize>),
    /// MariaDB's 4161: a type name that isn't one of its keywords (and
    /// the byte it starts at).
    Unknown(String, usize),
    /// MySQL's `<type> ARRAY` (its 1235 outside a functional index), and
    /// the byte `ARRAY` starts at.
    Array(usize),
}

/// What a cast's type takes after its name.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Args {
    /// No parentheses.
    None,
    /// `(n)`, optional.
    One,
    /// `(m[, d])`, optional.
    Two,
    /// `(n)`, required.
    Needed,
}

/// What may follow a cast type's name and parentheses.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tail {
    /// Nothing.
    None,
    /// `CHARACTER SET x`, `CHARSET x`, `ASCII`, `UNICODE`, `BINARY`, and on
    /// MariaDB `COLLATE x`.
    Charset,
    /// `INT` or `INTEGER` (after `SIGNED` / `UNSIGNED`).
    Int,
    /// `PRECISION` (after MySQL's `DOUBLE`).
    Precision,
    /// Anything: the engine decides (MariaDB's spatial types).
    Any,
}

/// The cast types of the port's server (black-box, every one as `CAST`
/// and `CONVERT` on `mysql:8.4` and `mariadb:11.8`).
// One arm per type and server, as the probes list them.
#[allow(clippy::match_same_arms)]
fn cast_type(name: &str, mysql: bool) -> Option<(Args, Tail)> {
    use Args as A;
    use Tail as T;
    Some(match (name, mysql) {
        ("BINARY", _) => (A::One, T::None),
        ("CHAR", _) => (A::One, T::Charset),
        ("NCHAR", _) => (A::One, T::None),
        ("DATE", _) => (A::None, T::None),
        ("DATETIME" | "TIME", _) => (A::One, T::None),
        ("DECIMAL" | "DEC", _) => (A::Two, T::None),
        ("SIGNED" | "UNSIGNED", _) => (A::None, T::Int),
        ("DOUBLE", true) => (A::None, T::Precision),
        ("FLOAT", true) => (A::One, T::None),
        ("REAL" | "JSON" | "YEAR", true) => (A::None, T::None),
        (
            "POINT" | "LINESTRING" | "POLYGON" | "MULTIPOINT" | "MULTILINESTRING" | "MULTIPOLYGON"
            | "GEOMETRYCOLLECTION" | "GEOMCOLLECTION",
            true,
        ) => (A::None, T::None),
        ("VARCHAR", false) => (A::Needed, T::Charset),
        ("DOUBLE", false) => (A::Two, T::None),
        ("FLOAT" | "INT" | "INTEGER" | "INET4" | "INET6" | "UUID", false) => (A::None, T::None),
        (
            "POINT" | "LINESTRING" | "POLYGON" | "MULTIPOINT" | "MULTILINESTRING" | "MULTIPOLYGON"
            | "GEOMETRYCOLLECTION" | "GEOMETRY" | "VECTOR",
            false,
        ) => (A::One, T::Any),
        _ => return None,
    })
}

/// The first cast in the text whose type the port's server refuses.
fn cast_stop(t: &[Token], text: &[u8], mysql: bool) -> Option<CastBad> {
    let w = |i: usize| word(t, text, i);
    for i in 0..t.len() {
        let convert = match w(i).as_str() {
            "CAST" => false,
            "CONVERT" => true,
            _ => continue,
        };
        if !is_punct(t, text, i + 1, b"(") {
            continue;
        }
        let close = past_group(t, text, i + 1).saturating_sub(1);
        // The type starts after `AS` (`,` for `CONVERT`) at the call's depth.
        let mut depth = 0usize;
        let mut start = None;
        for k in i + 1..close {
            if is_punct(t, text, k, b"(") {
                depth += 1;
            } else if is_punct(t, text, k, b")") {
                depth = depth.saturating_sub(1);
            } else if depth == 1
                && (if convert {
                    is_punct(t, text, k, b",")
                } else {
                    w(k) == "AS"
                })
            {
                start = Some(k + 1);
            }
        }
        let Some(k) = start else { continue };
        if let Some(bad) = cast_type_stop(t, text, k, close, mysql) {
            return Some(bad);
        }
    }
    None
}

/// [`cast_stop`] for one type, tokens `k..close` (`close`: the cast's `)`).
#[allow(clippy::many_single_char_names)] // the token walk's usual names
fn cast_type_stop(
    t: &[Token],
    text: &[u8],
    k: usize,
    close: usize,
    mysql: bool,
) -> Option<CastBad> {
    let w = |i: usize| word(t, text, i);
    let at = |i: usize| CastBad::Stop(t.get(i).map(|x| x.start as usize));
    let head = t.get(k)?;
    let name = if head.kind == TokenKind::Word {
        w(k)
    } else {
        String::new()
    };
    let Some((args, tail)) = cast_type(&name, mysql) else {
        // MariaDB: a name that isn't one of its keywords is an unknown type.
        if !mysql && head.kind.is_ident_like() {
            let written = String::from_utf8_lossy(&lex::ident_value(head.bytes(text))).into_owned();
            let up = written.to_ascii_uppercase();
            if !crate::engine::infoschema_static::KEYWORDS.contains(&up.as_str()) {
                return Some(CastBad::Unknown(written, head.start as usize));
            }
        }
        return Some(at(k));
    };
    let mut j = k + 1;
    if is_punct(t, text, j, b"(") {
        let commas = (j..close).filter(|&x| is_punct(t, text, x, b",")).count();
        match args {
            Args::None => return Some(at(j)),
            Args::One if commas > 0 => {
                let c = (j..close).find(|&x| is_punct(t, text, x, b","))?;
                return Some(at(c));
            }
            _ => {}
        }
        j = past_group(t, text, j);
    } else if args == Args::Needed {
        return Some(at(j));
    }
    if j >= close {
        return None;
    }
    if mysql && w(j) == "ARRAY" && j + 1 >= close {
        return Some(CastBad::Array(t[j].start as usize));
    }
    let ok = match tail {
        Tail::None => false,
        Tail::Any => true,
        Tail::Int => matches!(w(j).as_str(), "INT" | "INTEGER") && j + 1 >= close,
        Tail::Precision => w(j) == "PRECISION" && j + 1 >= close,
        Tail::Charset => {
            let first = w(j);
            matches!(
                first.as_str(),
                "CHARACTER" | "CHARSET" | "ASCII" | "UNICODE" | "BINARY" | "BYTE"
            ) || (first == "COLLATE" && !mysql)
        }
    };
    (!ok).then(|| at(j))
}

/// Words both servers reserve that the parser also reads as a name (`SELECT
/// FROM nowhere` reads `FROM` as a column and stops at `nowhere`).
const RESERVED: &[&str] = &[
    "FROM", "WHERE", "SET", "HAVING", "ON", "USING", "SELECT", "VALUES", "LIMIT", "ORDER", "GROUP",
    "JOIN", "INTO", "UNION",
];

/// Words and operators after which a name or an expression comes.
const WANTS_A_NAME: &[&str] = &[
    "SELECT", "DISTINCT", "ALL", "FROM", "UPDATE", "INTO", "JOIN", "WHERE", "AND", "OR", "NOT",
    "ON", "SET", "HAVING", "BY", "LIMIT", "=", "(", ",", "+", "-", "/", "<", ">", "<=", ">=", "<>",
    "!=",
];

/// Where the server stops, given where the parser did (byte `at` of
/// `text`; `None`: at its end). A reserved word one or two words earlier
/// that came where a name or an expression was wanted is where the server
/// stops: the parser took it for a name (`SELECT FROM nowhere`, `FROM
/// WHERE a = 1`). `GROUP` or `ORDER` without `BY` is read past: the server
/// stops at the word after it, and past an `INTO` (not after `AS`), whose
/// target it waits for.
pub(super) fn server_stop(text: &[u8], at: usize) -> Option<usize> {
    let t = tokens(text, Persona::MySql84);
    let Some(k) = t.iter().position(|x| x.start as usize >= at) else {
        return Some(at);
    };
    let up = |x: &Token| String::from_utf8_lossy(x.bytes(text)).to_ascii_uppercase();
    // `INTO` (not an alias after `AS`): both servers wait for its target.
    if t[k].kind == TokenKind::Word
        && up(&t[k]) == "INTO"
        && k.checked_sub(1).is_none_or(|j| up(&t[j]) != "AS")
    {
        return t.get(k + 1).map(|n| n.start as usize);
    }
    if t[k].kind == TokenKind::Word
        && matches!(up(&t[k]).as_str(), "GROUP" | "ORDER")
        && t.get(k + 1).is_none_or(|n| up(n) != "BY")
    {
        return t.get(k + 1).map(|n| n.start as usize);
    }
    for back in 1..=2 {
        let Some(j) = k.checked_sub(back) else { break };
        let Some(before) = j.checked_sub(1) else {
            break;
        };
        if t[j].kind == TokenKind::Word
            && RESERVED.contains(&up(&t[j]).as_str())
            && WANTS_A_NAME.contains(&up(&t[before]).as_str())
        {
            return Some(t[j].start as usize);
        }
    }
    Some(at)
}

/// Where MariaDB stops, given where MySQL does (`at`): one `=` later in
/// `==` (MySQL reads `==` as one token, MariaDB as two), and past a
/// `PROCEDURE` not after `AS` (MariaDB waits for `ANALYSE` there).
pub(super) fn maria_stop(text: &[u8], at: Option<usize>) -> Option<usize> {
    let a = at?;
    let rest = &text[a.min(text.len())..];
    if rest.starts_with(b"==") {
        return Some(a + 1);
    }
    let t = tokens(text, Persona::MariaDb);
    let k = t.iter().position(|x| x.start as usize == a)?;
    if word(&t, text, k) == "PROCEDURE" && (k == 0 || word(&t, text, k - 1) != "AS") {
        return t.get(k + 1).map(|x| x.start as usize);
    }
    at
}

/// The server's 1064 for `text` stopped at byte `at` (`None`: at its end):
/// "near '<up to 80 characters from there>' at line <n>". MariaDB shows 77
/// characters and `...` when more follow.
pub(super) fn near_error(text: &[u8], at: Option<usize>, mysql: bool) -> SprigError {
    let t = String::from_utf8_lossy(text);
    let t = t.trim_end().trim_end_matches(';').trim_end();
    let at = at.map_or(t.len(), |a| a.min(t.len()));
    let at = (0..=at).rev().find(|&i| t.is_char_boundary(i)).unwrap_or(0);
    let rest = &t[at..];
    // The line the text stops on: the last one at its end.
    let line = t[..at].matches('\n').count() + 1;
    let shown: String = if !mysql && rest.chars().count() > 80 {
        rest.chars().take(77).chain("...".chars()).collect()
    } else {
        rest.chars().take(80).collect()
    };
    SprigError::standard(
        1064,
        *b"42000",
        format!(
            "You have an error in your SQL syntax; check the manual that corresponds to your {} \
             server version for the right syntax to use near '{shown}' at line {line}",
            if mysql { "MySQL" } else { "MariaDB" }
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SE2732: the `REFERENCE` table option, as docs/sql/reference-tables.md
    /// writes it, is SprigDB's own syntax on both ports (the servers' 1064
    /// must not judge it); a foreign key's `REFERENCES` and a column named
    /// `reference` leave a statement the servers' to judge.
    #[test]
    fn the_reference_option_is_sprigdbs_own_syntax() {
        let own = [
            "CREATE TABLE currencies (\n  code CHAR(3) PRIMARY KEY,\n  name VARCHAR(64) NOT NULL,\n  rate DECIMAL(18,8) NOT NULL\n) REFERENCE;",
            "ALTER TABLE countries REFERENCE = ON;",
            "ALTER TABLE countries REFERENCE = OFF",
            "CREATE TABLE c (id INT PRIMARY KEY) REFERENCE ENGINE = InnoDB",
            "ALTER TABLE db.c REFERENCE=ON",
        ];
        let theirs = [
            "CREATE TABLE o (id INT PRIMARY KEY, c CHAR(2), FOREIGN KEY (c) REFERENCES countries (code))",
            "ALTER TABLE o ADD FOREIGN KEY (c) REFERENCES countries (code)",
            "ALTER TABLE o ADD CONSTRAINT f FOREIGN KEY (c) REFERENCES countries(code) ON DELETE CASCADE",
            "CREATE TABLE r (id INT PRIMARY KEY, reference INT)",
            "ALTER TABLE r ADD reference INT",
            "ALTER TABLE r ADD COLUMN reference VARCHAR(10) NOT NULL",
        ];
        for p in [Persona::MySql84, Persona::MariaDb] {
            for s in own {
                assert!(sprig_statement(s.as_bytes(), p), "{p:?}: {s}");
            }
            for s in theirs {
                assert!(!sprig_statement(s.as_bytes(), p), "{p:?}: {s}");
            }
        }
    }

    fn code(e: &SprigError) -> u16 {
        e.protocol().mysql_errno
    }

    fn mysql(text: &str) -> Option<SprigError> {
        answer(text.as_bytes(), Persona::MySql84)
    }

    fn maria(text: &str) -> Option<SprigError> {
        answer(text.as_bytes(), Persona::MariaDb)
    }

    fn near(e: &SprigError) -> &str {
        e.message.split_once("near '").map_or("", |(_, r)| r)
    }

    #[test]
    fn invalid_sql_is_the_servers_1064_near_where_it_stops() {
        // Each as mysql:8.4 and mariadb:11.8 answered it.
        for (text, near_text) in [
            ("SELECT FROM nowhere", "FROM nowhere' at line 1"),
            ("SELECT DISTINCT FROM t", "FROM t' at line 1"),
            ("SELECT * FROM WHERE a = 1", "WHERE a = 1' at line 1"),
            ("UPDATE SET a = 1", "SET a = 1' at line 1"),
            ("SELECT * FROM t GROUP a", "a' at line 1"),
            ("SELECT * FROM t ORDER", "' at line 1"),
            ("SELECT * FROM t t2 t3", "t3' at line 1"),
            ("SELECT a,, b FROM t", ", b FROM t' at line 1"),
            ("SELECT 1 FROM t WHERE", "' at line 1"),
            ("UPDATE t SET a = WHERE id = 1", "WHERE id = 1' at line 1"),
            ("INSERT INTO t VALUES 1, 2", "1, 2' at line 1"),
            ("SELECT a,\n  FROM t", "FROM t' at line 2"),
            ("SELECT a,\nb FROM t WHERE", "' at line 2"),
            ("CALL", "' at line 1"),
        ] {
            for (e, server) in [(mysql(text), "MySQL"), (maria(text), "MariaDB")] {
                let e = e.unwrap_or_else(|| panic!("{text}: no answer"));
                assert_eq!(code(&e), 1064, "{text}: {e:?}");
                assert_eq!(near(&e), near_text, "{text}: {}", e.message);
                assert!(
                    e.message
                        .contains(&format!("corresponds to your {server} server version")),
                    "{}",
                    e.message
                );
            }
        }
    }

    #[test]
    fn long_text_is_cut_as_each_server_cuts_it() {
        let text = "SELECT * FROM t WHERE a = = 1 AND b = 2 AND a = 3 AND b = 4 AND a = 5 AND \
                    b = 6 AND a = 7 AND b = 8 AND a = 9";
        let my = mysql(text).unwrap();
        assert_eq!(
            near(&my),
            "= 1 AND b = 2 AND a = 3 AND b = 4 AND a = 5 AND b = 6 AND a = 7 AND b = 8 AND a ' at line 1"
        );
        let ma = maria(text).unwrap();
        assert_eq!(
            near(&ma),
            "= 1 AND b = 2 AND a = 3 AND b = 4 AND a = 5 AND b = 6 AND a = 7 AND b = 8 AND...' at line 1"
        );
    }

    #[test]
    fn valid_sql_the_engine_lacks_stays_39960() {
        for text in [
            "HELP 'select'",
            "HANDLER t OPEN",
            "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom'",
            "INSTALL PLUGIN p SONAME 'p.so'",
            "PURGE BINARY LOGS BEFORE '2020-01-01'",
            "START REPLICA",
            "SELECT * INTO OUTFILE '/tmp/x' FROM t",
            "SELECT a FROM t LIMIT 1 INTO @v",
            "SELECT 'a' SOUNDS LIKE 'a'",
            "SELECT WEIGHT_STRING('ab' AS CHAR(3))",
            "DELETE QUICK FROM t WHERE id = 1",
            "EXPLAIN FOR CONNECTION 1",
        ] {
            for e in [mysql(text), maria(text)] {
                let e = e.unwrap_or_else(|| panic!("{text}: no answer"));
                assert_eq!(code(&e), 39960, "{text}: {e:?}");
            }
        }
        // One server's statements: the other's syntax error.
        for text in [
            "CLONE LOCAL DATA DIRECTORY = '/tmp/c'",
            "LOCK INSTANCE FOR BACKUP",
            "CREATE RESOURCE GROUP rg TYPE = USER",
            "CREATE TABLESPACE ts ADD DATAFILE 'ts.ibd'",
        ] {
            assert_eq!(code(&mysql(text).unwrap()), 39960, "{text}");
            assert_eq!(code(&maria(text).unwrap()), 1064, "{text}");
        }
        for text in [
            "BACKUP STAGE START",
            "SELECT * FROM t FOR SYSTEM_TIME ALL",
            "SELECT * FROM t LIMIT ROWS EXAMINED 10",
            "SELECT a FROM t PROCEDURE ANALYSE()",
        ] {
            assert_eq!(code(&maria(text).unwrap()), 39960, "{text}");
            assert_eq!(code(&mysql(text).unwrap()), 1064, "{text}");
        }
    }

    #[test]
    fn text_the_parser_takes_and_the_server_refuses() {
        let e = mysql("SHOW TABLESS").unwrap();
        assert_eq!(near(&e), "TABLESS' at line 1");
        let e = maria("SHOW").unwrap();
        assert_eq!(near(&e), "' at line 1");
        // MySQL 8.4 dropped `SHOW MASTER`; MariaDB keeps it.
        assert_eq!(
            near(&mysql("SHOW MASTER STATUS").unwrap()),
            "MASTER STATUS' at line 1"
        );
        assert!(maria("SHOW MASTER STATUS").is_none());
        assert!(mysql("SHOW TABLES").is_none());
        // The `MOD` operator: the dialect reads it (SE2526), as both servers do.
        for text in ["SELECT a MOD 2 FROM t", "SELECT 7 mod (1 + 2)"] {
            assert!(mysql(text).is_none(), "{text}");
            assert!(maria(text).is_none(), "{text}");
        }
        assert!(mysql("SHOW COUNT(*) WARNINGS").is_none());
        assert_eq!(near(&mysql("DEALLOCATE s").unwrap()), "s' at line 1");
        assert!(mysql("DEALLOCATE PREPARE s").is_none());
        assert_eq!(near(&mysql("BEGIN WORK foo").unwrap()), "foo' at line 1");
        assert!(mysql("BEGIN WORK").is_none());
        assert!(mysql("BEGIN").is_none());
        assert_eq!(
            code(&maria("BEGIN NOT ATOMIC SELECT 1; END").unwrap()),
            39960
        );
        // Parsed and taken: the caller's answer stands.
        assert!(mysql("SELECT 1").is_none());
    }

    #[test]
    fn only_a_statement_cut_short_is_a_ddl_syntax_error() {
        for text in [
            "DROP TABLE",
            "TRUNCATE;",
            "CREATE DATABASE",
            "RENAME TABLE t",
        ] {
            let e =
                cut_short(text.as_bytes(), Persona::MySql84).unwrap_or_else(|| panic!("{text}"));
            assert_eq!(near(&e), "' at line 1", "{text}");
        }
        // Valid DDL the parser doesn't read is left to the caller.
        assert!(cut_short(b"ALTER TABLE t FORCE", Persona::MySql84).is_none());
        assert!(cut_short(b"DROP TABLE t", Persona::MySql84).is_none());
    }

    /// Each as mysql:8.4 and mariadb:11.8 answered it (SE2090, SE2091):
    /// `(text, MySQL's near text, MariaDB's)`.
    #[test]
    fn what_the_parser_takes_and_the_servers_refuse() {
        for (text, my, ma) in [
            ("SELECT * FROM t WHERE a == 1", "== 1", "= 1"),
            ("SELECT a == 1 FROM t", "== 1 FROM t", "= 1 FROM t"),
            (
                "SELECT 1 FROM t WHERE a ==1 AND b = 2",
                "==1 AND b = 2",
                "=1 AND b = 2",
            ),
            ("SELECT * FROM t LEFT JOIN u", "", ""),
            (
                "SELECT * FROM t LEFT JOIN u WHERE t.id = 1",
                "WHERE t.id = 1",
                "WHERE t.id = 1",
            ),
            ("SELECT * FROM t RIGHT JOIN u", "", ""),
            ("SELECT * FROM t LEFT OUTER JOIN u", "", ""),
            (
                "SELECT * FROM t LEFT JOIN u AS x ORDER BY 1",
                "ORDER BY 1",
                "ORDER BY 1",
            ),
            (
                "SELECT * FROM t LEFT JOIN u x GROUP BY t.id",
                "GROUP BY t.id",
                "GROUP BY t.id",
            ),
            ("SELECT * FROM t LEFT JOIN (SELECT 1 AS id) AS d", "", ""),
            (
                "SELECT * FROM t LEFT JOIN u\nWHERE t.id = 1",
                "WHERE t.id = 1",
                "WHERE t.id = 1",
            ),
            (
                "UPDATE t LEFT JOIN u SET t.a = 1",
                "SET t.a = 1",
                "SET t.a = 1",
            ),
            (
                "SELECT * FROM t LEFT JOIN u ON t.id = u.id LEFT JOIN u AS u2",
                "",
                "",
            ),
            ("SELECT * FROM t PROCEDURE", "PROCEDURE", ""),
            ("SELECT a FROM t INTO", "", ""),
            ("SELECT a FROM t AS PROCEDURE", "PROCEDURE", "PROCEDURE"),
            ("SELECT a PROCEDURE FROM t", "PROCEDURE FROM t", "FROM t"),
            ("SELECT a FROM t AS into", "into", "into"),
            ("SELECT * FROM t t2 INTO", "", ""),
            ("SELECT 1 AS procedure", "procedure", "procedure"),
            ("SELECT MAX() FROM t", ") FROM t", ") FROM t"),
            ("SELECT MAX()", ")", ")"),
            ("SELECT COUNT() FROM t", ") FROM t", ") FROM t"),
            ("SELECT AVG(), a FROM t", "), a FROM t", "), a FROM t"),
            ("SELECT GROUP_CONCAT() FROM t", ") FROM t", ") FROM t"),
        ] {
            for (e, want, server) in [(mysql(text), my, "MySQL"), (maria(text), ma, "MariaDB")] {
                let e = e.unwrap_or_else(|| panic!("{text} ({server}): no answer"));
                assert_eq!(code(&e), 1064, "{text} ({server}): {e:?}");
                assert_eq!(
                    near(&e).rsplit_once("' at line").map_or("", |x| x.0),
                    want,
                    "{text} ({server})"
                );
            }
        }
        // Valid on both: the parser's answer stands.
        for text in [
            "SELECT * FROM t JOIN u",
            "SELECT * FROM t CROSS JOIN u",
            "SELECT * FROM t NATURAL LEFT JOIN u",
            "SELECT * FROM t LEFT JOIN u USING (id)",
            "SELECT * FROM t LEFT JOIN u FORCE INDEX (PRIMARY) ON t.id = u.id",
            "SELECT MAX(a), COUNT(*), ROW_NUMBER() OVER () FROM t",
            "SELECT a `procedure` FROM t",
            "SELECT 1 = 1",
        ] {
            assert!(mysql(text).is_none(), "{text}");
            assert!(maria(text).is_none(), "{text}");
        }
    }

    /// Casts, black-box on both servers (`CAST(1 AS <type>)`, and the same
    /// as `CONVERT(1, <type>)`): `(type, MySQL, MariaDB)` with `ok`, the
    /// near text, or `4161 <name>`.
    #[test]
    fn each_servers_cast_types() {
        for (ty, my, ma) in [
            ("BINARY(2)", "ok", "ok"),
            ("CHAR(3) CHARACTER SET utf8mb4", "ok", "ok"),
            (
                "NCHAR CHARACTER SET utf8mb4",
                "CHARACTER SET utf8mb4)",
                "CHARACTER SET utf8mb4)",
            ),
            ("VARCHAR", "VARCHAR)", ")"),
            ("VARCHAR(3)", "VARCHAR(3))", "ok"),
            ("DATETIME(3)", "ok", "ok"),
            ("DATE(1)", "(1))", "(1))"),
            ("TIMESTAMP", "TIMESTAMP)", "TIMESTAMP)"),
            ("DECIMAL(5,2)", "ok", "ok"),
            ("DOUBLE", "ok", "ok"),
            ("DOUBLE PRECISION", "ok", "PRECISION)"),
            ("DOUBLE(5,2)", "(5,2))", "ok"),
            ("FLOAT(10)", "ok", "(10))"),
            ("FLOAT(5,2)", ",2))", "(5,2))"),
            ("REAL", "ok", "REAL)"),
            ("JSON", "ok", "JSON)"),
            ("YEAR", "ok", "YEAR)"),
            ("YEAR(4)", "(4))", "YEAR(4))"),
            ("SIGNED INTEGER", "ok", "ok"),
            ("SIGNED(1)", "(1))", "(1))"),
            ("INT", "INT)", "ok"),
            ("INTEGER", "INTEGER)", "ok"),
            ("INT(3)", "INT(3))", "(3))"),
            ("INT UNSIGNED", "INT UNSIGNED)", "UNSIGNED)"),
            ("BIGINT", "BIGINT)", "BIGINT)"),
            ("TEXT", "TEXT)", "TEXT)"),
            ("BOOLEAN", "BOOLEAN)", "BOOLEAN)"),
            ("INET6", "INET6)", "ok"),
            (
                "UUID CHARACTER SET utf8mb4",
                "UUID CHARACTER SET utf8mb4)",
                "CHARACTER SET utf8mb4)",
            ),
            (
                "BINARY CHARACTER SET utf8mb4",
                "CHARACTER SET utf8mb4)",
                "CHARACTER SET utf8mb4)",
            ),
            (
                "VARCHAR(3) CHARACTER SET utf8mb4",
                "VARCHAR(3) CHARACTER SET utf8mb4)",
                "ok",
            ),
            ("FOO", "FOO)", "4161 FOO"),
            ("FOO(3)", "FOO(3))", "4161 FOO"),
            ("`FOO`", "`FOO`)", "4161 FOO"),
            ("nosuch", "nosuch)", "4161 nosuch"),
            ("GEOMCOLLECTION", "ok", "4161 GEOMCOLLECTION"),
            ("POINT", "ok", "ok"),
            // SE2526: read by the dialect now.
            ("SIGNED INT", "ok", "ok"),
            ("UNSIGNED INT", "ok", "ok"),
            ("NCHAR(2)", "ok", "ok"),
            ("CHAR(3) ASCII", "ok", "ok"),
            ("CHAR BYTE", "ok", "ok"),
            ("CHAR(3) COLLATE utf8mb4_bin", "COLLATE utf8mb4_bin)", "ok"),
            // SE2525: MySQL's 1235.
            ("UNSIGNED ARRAY", "1235", "ARRAY)"),
            ("CHAR(3) ARRAY", "1235", "ARRAY)"),
            ("DATE ARRAY", "1235", "ARRAY)"),
        ] {
            for (text, form) in [
                (format!("SELECT CAST(1 AS {ty})"), "CAST"),
                (format!("SELECT CONVERT(1, {ty})"), "CONVERT"),
            ] {
                for (e, want, server) in
                    [(mysql(&text), my, "MySQL"), (maria(&text), ma, "MariaDB")]
                {
                    let got = match &e {
                        None => "ok".to_owned(),
                        Some(e) if code(e) == 4161 => format!(
                            "4161 {}",
                            e.message
                                .trim_start_matches("Unknown data type: '")
                                .trim_end_matches('\'')
                        ),
                        Some(e) if code(e) == 1235 => "1235".to_owned(),
                        Some(e) => {
                            assert_eq!(code(e), 1064, "{text} ({server}): {e:?}");
                            near(e)
                                .rsplit_once("' at line")
                                .map_or("", |x| x.0)
                                .to_owned()
                        }
                    };
                    assert_eq!(got, want, "{form} {ty} ({server})");
                }
            }
        }
        // The first refused cast in the text; a cast inside a call's
        // arguments and `CONVERT ... USING` are read past.
        let e = mysql("SELECT CAST(CAST(1 AS FOO) AS CHAR)").unwrap();
        assert_eq!(near(&e), "FOO) AS CHAR)' at line 1");
        assert!(
            mysql("SELECT CONVERT(CONCAT(a, b) USING utf8mb4), CAST(a AS CHAR) FROM t").is_none()
        );
    }

    /// Calls whose argument counts the servers read as grammar, reserved
    /// words as aliases, `?` in a text statement (SE2525; black-box, 18 Dec
    /// 2026): `(text, MySQL's near text, MariaDB's)`, `-` where that server
    /// answers otherwise (its 1582, or it runs it).
    #[test]
    fn grammar_counts_and_reserved_aliases_are_the_servers_1064() {
        for (text, my, ma) in [
            ("SELECT NOW(1, 2)", ", 2)", " 2)"),
            ("SELECT now(1,2,3)", ",2,3)", "2,3)"),
            ("SELECT NOW(1,2) FROM t", ",2) FROM t", "2) FROM t"),
            ("SELECT CURRENT_TIMESTAMP(1, 2)", ", 2)", " 2)"),
            ("SELECT UTC_TIME(1, 2)", ", 2)", " 2)"),
            ("SELECT CURDATE(1)", "1)", "1)"),
            ("SELECT UTC_DATE(1, 2)", "1, 2)", "1, 2)"),
            ("SELECT CURRENT_USER(1)", "1)", "1)"),
            ("SELECT DATABASE(1)", "1)", "-"),
            ("SELECT CURRENT_ROLE(1)", "-", "1)"),
            ("SELECT DAY()", ")", ")"),
            ("SELECT Day(), 1", "), 1", "), 1"),
            ("SELECT DATE()", ")", ")"),
            ("SELECT COALESCE()", ")", "-"),
            ("SELECT QUARTER()", ")", "-"),
            ("SELECT JSON_ARRAYAGG(a, b) FROM t", ", b) FROM t", "-"),
            ("SELECT JSON_OBJECTAGG(a) FROM t", ") FROM t", ") FROM t"),
            (
                "SELECT JSON_OBJECTAGG(a, b, 1) FROM t",
                ", 1) FROM t",
                " 1) FROM t",
            ),
            ("SELECT 1 AS select", "select", "select"),
            ("SELECT a AS key FROM t", "key FROM t", "key FROM t"),
            ("SELECT * FROM t AS order", "order", "order"),
            (
                "SELECT x.a FROM (SELECT a FROM t) AS select",
                "select",
                "select",
            ),
            (
                "WITH x AS (SELECT 1 AS key) SELECT * FROM x",
                "key) SELECT * FROM x",
                "key) SELECT * FROM x",
            ),
            (
                "SELECT 1 AS Select, 2 AS from",
                "Select, 2 AS from",
                "Select, 2 AS from",
            ),
            (
                "SELECT * FROM t JOIN u AS order ON 1",
                "order ON 1",
                "order ON 1",
            ),
            (
                "SELECT a AS `key`, b AS key FROM t",
                "key FROM t",
                "key FROM t",
            ),
            ("SELECT 1 AS row", "row", "-"),
            ("SELECT 1 AS window", "window", "-"),
            ("SELECT a FROM t AS window", "window", "window"),
            ("SELECT 1 AS offset", "-", "offset"),
            ("SELECT 1 AS returning", "-", "returning"),
            // A cast's `AS <type>` and a view's `AS` aren't the alias
            // (review18, SE2579).
            (
                "SELECT CAST(a AS DECIMAL(5,2)) AS decimal FROM t",
                "decimal FROM t",
                "decimal FROM t",
            ),
            (
                "SELECT CAST(a AS BINARY) AS binary FROM t",
                "binary FROM t",
                "binary FROM t",
            ),
            (
                "SELECT CAST(a AS CHAR) AS char FROM t",
                "char FROM t",
                "char FROM t",
            ),
            ("CREATE VIEW v AS SELECT 1 AS select", "select", "select"),
        ] {
            for (e, want, server) in [(mysql(text), my, "MySQL"), (maria(text), ma, "MariaDB")] {
                if want == "-" {
                    assert!(e.is_none(), "{text} ({server}): {e:?}");
                    continue;
                }
                let e = e.unwrap_or_else(|| panic!("{text} ({server}): no answer"));
                assert_eq!(code(&e), 1064, "{text} ({server}): {e:?}");
                assert_eq!(
                    near(&e).rsplit_once("' at line").map_or("", |x| x.0),
                    want,
                    "{text} ({server})"
                );
            }
        }
        // Valid on both: the engine's answer stands.
        for text in [
            "SELECT 1 AS `select`",
            "SELECT a AS 'key' FROM t",
            "SELECT 1 AS sounds",
            "SELECT 1 AS name, a AS b FROM t AS x",
            "SELECT NOW(), CURRENT_TIMESTAMP(3), NOW(6), CURDATE()",
            "SELECT DAY(d), DATE(d), JSON_OBJECTAGG(a, b) FROM t",
            "SELECT x.now(1, 2)",
            "SELECT CAST(a AS CHAR) FROM t",
        ] {
            assert!(mysql(text).is_none(), "{text}: {:?}", mysql(text));
            assert!(maria(text).is_none(), "{text}: {:?}", maria(text));
        }
    }

    /// A text with `?`, or starting with a clause, and 3307's `(TABLE t)`:
    /// the servers' 1064 (SE2525).
    #[test]
    fn a_placeholder_or_a_clause_first_is_the_servers_1064() {
        // 3307: a query's `TABLE`, where the parser read on to the name.
        let e = maria("SELECT * FROM (TABLE t) AS x").unwrap();
        assert_eq!(near(&e), "TABLE t) AS x' at line 1");
        // A text that starts with a clause: near it.
        for p in [Persona::MySql84, Persona::MariaDb] {
            let e = clause_first(b"WHERE t.id = 1", p).unwrap();
            assert_eq!(near(&e), "WHERE t.id = 1' at line 1");
            assert!(clause_first(b"SELECT 1 WHERE 1", p).is_none());
            assert!(clause_first(b"SET a = 1", p).is_none());
        }
        // `?` outside a prepared statement: near it.
        for p in [Persona::MySql84, Persona::MariaDb] {
            for (text, at) in [
                ("SELECT * FROM t LIMIT ?", "?"),
                ("SELECT * FROM t LIMIT ?, 1", "?, 1"),
                ("SELECT * FROM t WHERE a = ?", "?"),
                ("SELECT ?", "?"),
            ] {
                let e = placeholder(text.as_bytes(), p).unwrap_or_else(|| panic!("{text}"));
                assert_eq!(code(&e), 1064, "{text}");
                assert_eq!(near(&e), format!("{at}' at line 1"), "{text}");
            }
            for text in [
                "SELECT '?'",
                "SELECT 1 -- ?",
                "SELECT `a?` FROM t",
                "PREPARE s FROM 'SELECT ?'",
                "SELECT 1",
            ] {
                assert!(placeholder(text.as_bytes(), p).is_none(), "{text}");
            }
        }
    }

    /// The engine's 1582 names the function as the client wrote it.
    #[test]
    fn a_wrong_argument_count_names_the_function_as_written() {
        let e = |name: &str| {
            SprigError::standard(
                1582,
                *b"42000",
                format!("Incorrect parameter count in the call to native function '{name}'"),
            )
        };
        for p in [Persona::MySql84, Persona::MariaDb] {
            let got = written_function(&e("ABS"), b"SELECT abs()", p).unwrap();
            assert_eq!(
                got.message,
                "Incorrect parameter count in the call to native function 'abs'"
            );
            let got = written_function(&e("DATE_FORMAT"), b"SELECT 1, Date_Format(1)", p).unwrap();
            assert!(got.message.ends_with("'Date_Format'"), "{}", got.message);
            assert!(written_function(&e("ABS"), b"SELECT ABS()", p).is_none());
            assert!(
                written_function(&e("JSON_ARRAYAGG"), b"SELECT json_arrayagg(a, b) FROM t", p)
                    .is_none()
            );
            assert!(written_function(&e("ABS"), b"SELECT 1", p).is_none());
        }
    }

    /// 3307: MySQL's own syntax is MariaDB's 1064 (or 1791); 3306 runs it.
    #[test]
    fn mysql_only_syntax_on_the_mariadb_port() {
        for (text, ma) in [
            ("TABLE t", "TABLE t"),
            ("TABLE t ORDER BY id", "TABLE t ORDER BY id"),
            ("SELECT * FROM t UNION TABLE t", "TABLE t"),
            ("INSERT INTO t TABLE t", "TABLE t"),
            ("VALUES ROW(1, 2)", "ROW(1, 2)"),
            ("SELECT 1 MEMBER OF ('[1,2]')", "OF ('[1,2]')"),
            ("SELECT a MEMBER OF ('[1]') FROM t", "OF ('[1]') FROM t"),
        ] {
            let e = maria(text).unwrap_or_else(|| panic!("{text}: no answer"));
            assert_eq!(code(&e), 1064, "{text}: {e:?}");
            assert_eq!(
                near(&e).rsplit_once("' at line").map_or("", |x| x.0),
                ma,
                "{text}"
            );
        }
        // 3306 reads them (`TABLE t` and `VALUES ROW` through its own
        // rewrites before the parser).
        assert!(mysql("SELECT 1 MEMBER OF ('[1,2]')").is_none());
        let e = maria("EXPLAIN ANALYZE SELECT * FROM t").unwrap();
        assert_eq!(near(&e), "ANALYZE SELECT * FROM t' at line 1");
        // MariaDB's own `ANALYZE <query>`, which the engine reads as
        // `EXPLAIN ANALYZE`.
        let parsed = sqlparser::parser::Parser::parse_sql(
            &sprig_plan::dialect::SprigMySql,
            "EXPLAIN ANALYZE SELECT * FROM t",
        )
        .unwrap();
        assert!(refused(&parsed[0], b"ANALYZE SELECT * FROM t", Persona::MariaDb).is_none());
        let e = maria("EXPLAIN FORMAT=tree SELECT * FROM t").unwrap();
        assert_eq!(code(&e), 1791);
        assert_eq!(e.message, "Unknown EXPLAIN/ANALYZE format name: 'tree'");
        assert!(mysql("EXPLAIN FORMAT=TREE SELECT * FROM t").is_none());
        let e = mysql("EXPLAIN FORMAT=foo SELECT * FROM t").unwrap();
        assert_eq!(e.message, "Unknown EXPLAIN format name: 'foo'");
        assert!(maria("EXPLAIN FORMAT=JSON SELECT * FROM t").is_none());
        // MariaDB's `EXPLAIN PARTITIONS`: MySQL 8.4's 1064 near the
        // statement after it (mysql:8.4.11); MariaDB reads it.
        for text in [
            "EXPLAIN PARTITIONS SELECT * FROM t",
            "DESCRIBE PARTITIONS SELECT * FROM t",
        ] {
            let e = mysql(text).unwrap_or_else(|| panic!("{text}: no answer"));
            assert_eq!(code(&e), 1064, "{text}");
            assert_eq!(near(&e), "SELECT * FROM t' at line 1", "{text}");
            assert!(maria(text).is_none(), "{text}");
        }
    }

    #[test]
    fn functions_no_server_has_are_1305() {
        let e39960 = |f: &str| {
            not_on_engine(&format!(
                "a function it doesn't have (FUNCTION {f} does not exist)"
            ))
        };
        let one = |f: &str, client: &str, p: Persona, db: Option<&str>| {
            no_such_function(&e39960(f), client.as_bytes(), p, db).map(|e| (code(&e), e.message))
        };
        let both = [Persona::MySql84, Persona::MariaDb];
        for p in both {
            assert_eq!(
                one("NOSUCH", "SELECT nosuch(1, 2)", p, Some("probe")),
                Some((1305, "FUNCTION probe.nosuch does not exist".into()))
            );
            assert_eq!(
                one(
                    "NOSUCH",
                    "SELECT a FROM t WHERE `Nosuch` (a) = 1",
                    p,
                    Some("probe")
                ),
                Some((1305, "FUNCTION probe.Nosuch does not exist".into()))
            );
            // A built-in the engine lacks stays 39960.
            assert_eq!(
                one("SOUNDEX", "SELECT soundex('a')", p, Some("probe")),
                None
            );
            // Another error stands.
            assert!(no_such_function(&not_on_engine("x"), b"SELECT nosuch()", p, None).is_none());
        }
        assert_eq!(
            one("NOSUCH", "SELECT nosuch()", Persona::MySql84, None),
            Some((1046, "No database selected".into()))
        );
        assert_eq!(
            one("NOSUCH", "SELECT nosuch()", Persona::MariaDb, None),
            Some((1305, "FUNCTION nosuch does not exist".into()))
        );
        // One server's function on the other's port.
        assert_eq!(
            one(
                "SFORMAT",
                "SELECT sformat('x')",
                Persona::MariaDb,
                Some("d")
            ),
            None
        );
        assert_eq!(
            one(
                "SFORMAT",
                "SELECT sformat('x')",
                Persona::MySql84,
                Some("d")
            ),
            Some((1305, "FUNCTION d.sformat does not exist".into()))
        );
    }

    #[test]
    fn a_missing_database_as_each_server_names_it() {
        let one = |text: &str, p: Persona| {
            unknown_database(text.as_bytes(), "nosuchdb", p).map(|e| (code(&e), e.message))
        };
        for p in [Persona::MySql84, Persona::MariaDb] {
            assert_eq!(
                one("SELECT NoSuchDb.F(1)", p),
                Some((1305, "FUNCTION NoSuchDb.F does not exist".into()))
            );
        }
        for text in [
            "SELECT * FROM nosuchdb.t",
            "SELECT * FROM t JOIN nosuchdb.t ON 1",
            "INSERT INTO nosuchdb.t VALUES (1)",
            "UPDATE nosuchdb.t SET a = 1",
            "DELETE FROM nosuchdb.t",
            "DESCRIBE nosuchdb.t",
            "SHOW COLUMNS FROM nosuchdb.t",
        ] {
            assert_eq!(
                one(text, Persona::MariaDb),
                Some((1146, "Table 'nosuchdb.t' doesn't exist".into())),
                "{text}"
            );
            assert_eq!(one(text, Persona::MySql84), None, "{text}");
        }
        assert_eq!(one("SHOW TABLES FROM nosuchdb", Persona::MariaDb), None);
        assert_eq!(
            one("CREATE TABLE nosuchdb.t (a INT)", Persona::MariaDb),
            None
        );
    }

    /// `db.t.c`: a column of a table the statement doesn't name (SE2525).
    #[test]
    fn a_column_of_a_missing_database_as_each_server_names_it() {
        let one = |text: &str, p: Persona| {
            unknown_database(text.as_bytes(), "nosuchdb", p).map(|e| (code(&e), e.message))
        };
        for (text, my, ma) in [
            (
                "SELECT nosuchdb.t.a FROM t WHERE a = 1",
                "Unknown column 'nosuchdb.t.a' in 'field list'",
                "Unknown column 'nosuchdb.t.a' in 'SELECT'",
            ),
            (
                "SELECT a FROM t WHERE nosuchdb.t.a = 1",
                "Unknown column 'nosuchdb.t.a' in 'where clause'",
                "Unknown column 'nosuchdb.t.a' in 'WHERE'",
            ),
            (
                "SELECT a FROM t ORDER BY nosuchdb.t.a",
                "Unknown column 'nosuchdb.t.a' in 'order clause'",
                "Unknown column 'nosuchdb.t.a' in 'ORDER BY'",
            ),
            (
                "SELECT a FROM t GROUP BY nosuchdb.t.a",
                "Unknown column 'nosuchdb.t.a' in 'group statement'",
                "Unknown column 'nosuchdb.t.a' in 'GROUP BY'",
            ),
            (
                "SELECT a FROM t HAVING nosuchdb.t.a = 1",
                "Unknown column 'nosuchdb.t.a' in 'having clause'",
                "Unknown column 'nosuchdb.t.a' in 'HAVING'",
            ),
            (
                "UPDATE t SET a = nosuchdb.t.a WHERE id = 0",
                "Unknown column 'nosuchdb.t.a' in 'field list'",
                "Unknown column 'nosuchdb.t.a' in 'SELECT'",
            ),
            (
                "DELETE FROM t WHERE nosuchdb.t.a = 1",
                "Unknown column 'nosuchdb.t.a' in 'where clause'",
                "Unknown column 'nosuchdb.t.a' in 'WHERE'",
            ),
            (
                "INSERT INTO t (id) VALUES (nosuchdb.t.a)",
                "Unknown column 'nosuchdb.t.a' in 'field list'",
                "Unknown column 'nosuchdb.t.a' in 'VALUES'",
            ),
            (
                "SELECT 1 + nosuchdb.t.a FROM t",
                "Unknown column 'nosuchdb.t.a' in 'field list'",
                "Unknown column 'nosuchdb.t.a' in 'SELECT'",
            ),
            (
                "SELECT a FROM t WHERE id IN (SELECT nosuchdb.t.a FROM u)",
                "Unknown column 'nosuchdb.t.a' in 'field list'",
                "Unknown column 'nosuchdb.t.a' in 'SELECT'",
            ),
            (
                "SELECT `nosuchdb`.`t`.`a` FROM t",
                "Unknown column 'nosuchdb.t.a' in 'field list'",
                "Unknown column 'nosuchdb.t.a' in 'SELECT'",
            ),
            (
                "SELECT nosuchdb.t.a",
                "Unknown table 'nosuchdb.t' in field list",
                "Unknown table 'nosuchdb.t' in SELECT",
            ),
            (
                "SELECT nosuchdb.t.* FROM t",
                "Unknown table 'nosuchdb.t'",
                "Unknown table 'nosuchdb.t'",
            ),
        ] {
            let code_of = |m: &str| {
                if m.starts_with("Unknown column") {
                    1054
                } else if m.ends_with("'nosuchdb.t'") {
                    1051
                } else {
                    1109
                }
            };
            assert_eq!(
                one(text, Persona::MySql84),
                Some((code_of(my), my.into())),
                "{text}"
            );
            assert_eq!(
                one(text, Persona::MariaDb),
                Some((code_of(ma), ma.into())),
                "{text}"
            );
        }
    }

    /// `db.t.c` as written; in a join's `ON` (not probed alone) 1049
    /// stands.
    #[test]
    fn a_column_of_a_missing_database_is_named_as_written() {
        let one = |text: &str| {
            unknown_database(text.as_bytes(), "nosuchdb", Persona::MySql84).map(|e| e.message)
        };
        assert_eq!(
            one("SELECT NOSUCHDB.T.A FROM t"),
            Some("Unknown column 'NOSUCHDB.T.A' in 'field list'".into())
        );
        assert_eq!(one("SELECT t.a FROM t JOIN u ON nosuchdb.t.a = 1"), None);
    }

    #[test]
    fn mysql_has_no_variable_tables_in_information_schema() {
        let e = mariadb_variable_table(
            b"SELECT * FROM information_schema.SESSION_VARIABLES LIMIT 1",
            None,
        )
        .unwrap();
        assert_eq!(code(&e), 1109);
        assert_eq!(
            e.message,
            "Unknown table 'SESSION_VARIABLES' in information_schema"
        );
        let e = mariadb_variable_table(b"SELECT 1 FROM global_status", Some("INFORMATION_SCHEMA"))
            .unwrap();
        assert_eq!(
            e.message,
            "Unknown table 'global_status' in information_schema"
        );
        for (text, db) in [
            ("SELECT * FROM performance_schema.session_variables", None),
            ("SELECT * FROM information_schema.TABLES", None),
            ("SELECT * FROM global_status", Some("app")),
            ("SELECT 'information_schema.SESSION_STATUS'", None),
        ] {
            assert!(
                mariadb_variable_table(text.as_bytes(), db).is_none(),
                "{text}"
            );
        }
    }

    /// Every statement of the docs' SQL examples (`docs/sql`,
    /// `docs/data-models`: ` ```sql ` blocks without grammar marks and
    /// ` ```sql test ` blocks). A SprigDB statement is never judged by the
    /// servers' grammar on either port, and no example is a syntax error on
    /// both ports (lead, 11 Dec: `DROP STREAM db.s IMMEDIATE` answered 1064).
    #[test]
    fn the_docs_statements_are_never_the_servers_syntax_errors() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs");
        let mut stmts: Vec<(String, String)> = Vec::new();
        for dir in ["sql", "data-models"] {
            let mut files: Vec<_> = std::fs::read_dir(root.join(dir))
                .unwrap()
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|x| x == "md"))
                .collect();
            files.sort();
            for f in files {
                let doc = std::fs::read_to_string(&f).unwrap();
                let name = f.file_name().unwrap().to_string_lossy().into_owned();
                for block in doc.split("```sql").skip(1) {
                    let (info, rest) = block.split_once('\n').unwrap_or(("", ""));
                    let body = rest.split("```").next().unwrap_or("");
                    let grammar = body.contains('[')
                        || body.contains('{')
                        || body.contains('|')
                        || body.contains("...")
                        || body.contains('…');
                    if info.trim() == "test-error"
                        || (info.trim().is_empty() && grammar)
                        || body.contains("DELIMITER")
                    {
                        continue;
                    }
                    split_statements(body, &mut |st| stmts.push((name.clone(), st)));
                }
            }
        }
        assert!(stmts.len() > 300, "{} statements", stmts.len());
        let is_1064 = |e: &Option<SprigError>| e.as_ref().is_some_and(|e| code(e) == 1064);
        let mut wrong = Vec::new();
        for (file, st) in &stmts {
            let (my, ma) = (mysql(st), maria(st));
            let sprig = sprig_statement(st.as_bytes(), Persona::MySql84);
            let cut = cut_short(st.as_bytes(), Persona::MySql84).is_some()
                || cut_short(st.as_bytes(), Persona::MariaDb).is_some();
            if (sprig && (my.is_some() || ma.is_some() || cut)) || (is_1064(&my) && is_1064(&ma)) {
                wrong.push(format!(
                    "{file}: {st}\n    3306: {:?}\n    3307: {:?}",
                    my.map(|e| e.message),
                    ma.map(|e| e.message)
                ));
            }
        }
        // The lead's case.
        for p in [Persona::MySql84, Persona::MariaDb] {
            let text = b"DROP STREAM db.s IMMEDIATE";
            assert!(answer(text, p).is_none() && cut_short(text, p).is_none());
        }
        assert!(
            wrong.is_empty(),
            "{} of {}:\n{}",
            wrong.len(),
            stmts.len(),
            wrong.join("\n")
        );
    }

    /// Splits a docs block into statements: at a `;` ending a line,
    /// outside `BEGIN ... END` and `$$ ... $$` bodies; comment lines out.
    fn split_statements(body: &str, out: &mut dyn FnMut(String)) {
        let mut cur = String::new();
        let mut depth = 0i32;
        let mut dollars = false;
        for line in body.lines() {
            let l = line.trim();
            if cur.is_empty() && (l.is_empty() || l.starts_with("--") || l.starts_with('#')) {
                continue;
            }
            cur.push_str(line);
            cur.push('\n');
            // A trailing `-- comment` (outside a string, as the docs write it).
            let l = match l.find(" --") {
                Some(at) if l[..at].matches('\'').count() % 2 == 0 => l[..at].trim_end(),
                _ => l,
            };
            if l.matches("$$").count() % 2 == 1 {
                dollars = !dollars;
            }
            let up = l.to_ascii_uppercase();
            let words: Vec<&str> = up
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .filter(|w| !w.is_empty())
                .collect();
            for (i, w) in words.iter().enumerate() {
                let next = words.get(i + 1).copied().unwrap_or("");
                if *w == "BEGIN" && next != "WORK" {
                    depth += 1;
                } else if *w == "END"
                    && !matches!(next, "IF" | "LOOP" | "WHILE" | "REPEAT" | "CASE")
                {
                    depth -= 1;
                }
            }
            if l.ends_with(';') && depth <= 0 && !dollars {
                out(cur.trim().to_owned());
                cur.clear();
                depth = 0;
            }
        }
        if !cur.trim().is_empty() {
            out(cur.trim().to_owned());
        }
    }

    #[test]
    fn only_a_binders_parse_refusal_is_reread() {
        let e = not_on_engine(UNPARSED);
        assert!(is_unparsed(&e));
        let e = or_unparsed(e, b"SELECT FROM nowhere", Persona::MySql84);
        assert_eq!(code(&e), 1064);
        let other = not_on_engine("CAST AS YEAR");
        let e = or_unparsed(other, b"SELECT FROM nowhere", Persona::MySql84);
        assert_eq!(code(&e), 39960);
    }
}
