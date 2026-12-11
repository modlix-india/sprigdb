//! What a statement answers when nothing in the gateway reads it, on an
//! engine tenant (SE2010): the port's server's syntax error (1064) for text
//! that isn't SQL in its dialect, and 39960 for SQL the server takes that
//! the engine doesn't run yet. Behaviour from black-box runs against
//! `mysql:8.4` and `mariadb:11.8`.
//!
//! | Text | Answer |
//! |---|---|
//! | one of the statements below the engine doesn't run (`HELP`, `HANDLER`, `SIGNAL`, `INSTALL PLUGIN`, `PURGE BINARY LOGS`, replication, ...), on the port whose server has it | 39960 naming it |
//! | a construct below inside a statement (`INTO OUTFILE`, `INTO @v`, `SOUNDS LIKE`, `WEIGHT_STRING`, the `MOD` operator, `LOW_PRIORITY` and the like; 3307: `PROCEDURE ANALYSE`, `FOR SYSTEM_TIME`, `LIMIT ROWS EXAMINED`, `WAIT n`) | 39960 naming it |
//! | anything else the parser stops on | 1064, "near '<the text from where it stopped>' at line <n>" (`''` and the last line at the end of the text) |
//! | text the parser reads but the server doesn't: `SHOW` without a word the server knows after it, `DEALLOCATE` without `PREPARE`, `BEGIN` followed by anything but `WORK` (3307: or `NOT ATOMIC`) | 1064 near that word |
//!
//! A statement of a kind the server has is answered 39960 whatever
//! follows its first words: the gateway can't tell a mistake in it.

use sprig_common::{SprigCode, SprigError};
use sprig_proto_mysql::Persona;
use sprig_sql::lex::{self, LexOptions, Token, TokenKind};

use crate::engine::not_on_engine;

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
    if let Some(what) = not_yet(text, persona) {
        return Some(not_on_engine(what));
    }
    super::syntax_error(text, mysql).or_else(|| rejected(text, persona))
}

/// The server's 1064 for a statement that ends before it is whole (`DROP
/// TABLE`, `CREATE DATABASE`): the parser wanted more at its end. `None`
/// for anything else, as a statement the catalog can't route may be valid
/// SQL the parser doesn't read (SE2010).
pub(crate) fn cut_short(text: &[u8], persona: Persona) -> Option<SprigError> {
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
            // `a MOD b`; `MOD(a, b)` is a function.
            "MOD" if i > 0 && !next_open => Some("the MOD operator"),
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
/// stops at the word after it.
pub(super) fn server_stop(text: &[u8], at: usize) -> Option<usize> {
    let t = tokens(text, Persona::MySql84);
    let Some(k) = t.iter().position(|x| x.start as usize >= at) else {
        return Some(at);
    };
    let up = |x: &Token| String::from_utf8_lossy(x.bytes(text)).to_ascii_uppercase();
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
            "SELECT a MOD 2 FROM t",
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
