//! `NO_BACKSLASH_ESCAPES` end to end on engine databases, on both ports:
//! values written through every path (plain DML, a column default, a view,
//! a stored function and procedure, a trigger, `SET` user variables, `DO`,
//! `GET_LOCK`, SQL `PREPARE`) keep each backslash as the session wrote it;
//! stored definitions read back as both servers show them; and a routine or
//! trigger body runs with the rules it was written under, also when a
//! default session calls or fires it.
//!
//! The expected answers are MariaDB 11.8's and MySQL 8.4's (black-box
//! containers, 29 Nov 2026): both agree on every value. View definitions
//! and `SHOW CREATE TABLE` defaults are shown as default-mode SQL
//! (`'a\\b'`); routine and trigger bodies as written (`'f\g'`) with
//! `NO_BACKSLASH_ESCAPES` in their `sql_mode`; `COLUMN_DEFAULT` is
//! `'d\\e'` on MariaDB and `d\e` on MySQL. When `SPRIG_TEST_REF_MARIADB`
//! and `SPRIG_TEST_REF_MYSQL` (`host:port`, user `root`, password
//! `SPRIG_TEST_REF_PASSWORD`) name such servers, the same script runs there
//! too and the values are compared with theirs.
//!
//! Needs the local stack of `tools/live/stack.sh` and a tenant made by
//! `stack.sh tenant`:
//!
//! ```sh
//! tools/live/stack.sh up 1
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test nbe_roundtrip_live -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! Works in the database `nbe`, dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    missing_docs
)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

async fn conn_to(addr: &str, user: &str, pass: &str, tls: bool) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let mut opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(pass))
        .prefer_socket(false);
    if tls {
        opts = opts.ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    }
    Conn::new(opts).await.unwrap()
}

async fn sprig(addr: &str) -> Conn {
    conn_to(
        addr,
        &var("SPRIG_LIVE_USER"),
        &var("SPRIG_LIVE_PASSWORD"),
        true,
    )
    .await
}

async fn must(c: &mut Conn, q: &str) {
    if let Err(e) = c.query_drop(q).await {
        panic!("{q}: {e}");
    }
}

/// The rows of `q`, each cell as text (`NULL` as `NULL`).
async fn rows(c: &mut Conn, q: &str) -> Vec<Vec<String>> {
    let rs: Vec<Row> = c.query(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
    rs.into_iter()
        .map(|r| {
            (0..r.len())
                .map(|i| match r.as_ref(i) {
                    Some(mysql_async::Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    Some(mysql_async::Value::NULL) | None => "NULL".to_owned(),
                    Some(v) => v.as_sql(true).trim_matches('\'').to_owned(),
                })
                .collect()
        })
        .collect()
}

async fn one(c: &mut Conn, q: &str) -> String {
    rows(c, q).await.remove(0).remove(0)
}

/// A literal mode: an engine-only tenant takes no expression for
/// `sql_mode` (`CONCAT(@@sql_mode, ...)` needs MariaDB today).
const NBE: &str = "SET SESSION sql_mode = 'STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES'";

/// The objects, created by a `NO_BACKSLASH_ESCAPES` session.
const SETUP: &[&str] = &[
    "CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(40), d VARCHAR(10) DEFAULT 'd\\e')",
    "CREATE VIEW vw AS SELECT 'a\\b' AS lit, CONCAT(v, '\\%') AS cv FROM t",
    "CREATE FUNCTION f() RETURNS VARCHAR(10) DETERMINISTIC RETURN 'f\\g'",
    "CREATE PROCEDURE p() INSERT INTO t (id, v) VALUES (2, 'p\\q')",
    "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.v = CONCAT(NEW.v, '\\z')",
    "INSERT INTO t (id, v) VALUES (1, 'x\\y')",
    "CALL p()",
];

/// What both servers answer, after `SETUP` and, from a default session,
/// `DELETE ... id = 2; CALL p(); INSERT ... (3, 'w')`.
const ROWS: &[(&str, &str, &str)] = &[
    ("1", "785C795C7A", "645C65"),
    ("2", "705C715C7A", "645C65"),
    ("3", "775C7A", "645C65"),
];

/// The values the session's own statements write and read, as both
/// servers answer them under `NO_BACKSLASH_ESCAPES`.
async fn session_values(c: &mut Conn) -> Vec<String> {
    must(c, "SET @x = 'a\\b'").await;
    must(c, "DO GET_LOCK('d\\o', 0)").await;
    must(c, "SET @p = 'q\\r'").await;
    must(c, "PREPARE s FROM 'SELECT HEX(''u\\v''), ?'").await;
    let mut out = vec![
        one(c, "SELECT HEX(@x)").await,
        one(c, "SELECT IS_FREE_LOCK('d\\o')").await,
        one(c, "SELECT IS_FREE_LOCK('do')").await,
        one(c, "SELECT RELEASE_LOCK('d\\o')").await,
        one(c, "SELECT GET_LOCK('l\\k', 0)").await,
        one(c, "SELECT IS_FREE_LOCK('l\\k')").await,
        one(c, "SELECT RELEASE_LOCK('l\\k')").await,
    ];
    out.extend(rows(c, "EXECUTE s USING @p").await.remove(0));
    must(c, "DEALLOCATE PREPARE s").await;
    out.push(one(c, "SELECT HEX('\\0\\n')").await);
    out.push(one(c, "SELECT LENGTH('\\\\')").await);
    out
}

const SESSION_VALUES: &[&str] = &[
    "615C62", "0", "1", "1", "1", "0", "1", "755C76", "q\\r", "5C305C6E", "2",
];

/// Runs the script on `c` (a server whose database `nbe` may be used) and
/// returns what it read: the rows, the view's and function's values, and
/// the session values, then the definitions as shown, from an NBE session
/// (`n`) and from a default one (`c`).
async fn script(c: &mut Conn, n: &mut Conn) -> (Vec<Vec<String>>, Vec<String>, Vec<Vec<String>>) {
    for q in SETUP {
        must(n, q).await;
    }
    must(c, "USE nbe").await;
    must(c, "DELETE FROM t WHERE id = 2").await;
    must(c, "CALL p()").await;
    must(c, "INSERT INTO t (id, v) VALUES (3, 'w')").await;
    let mut values = rows(c, "SELECT id, HEX(v), HEX(d) FROM t ORDER BY id").await;
    values.extend(rows(c, "SELECT HEX(lit), HEX(cv) FROM vw ORDER BY cv").await);
    values.push(vec![one(c, "SELECT HEX(f())").await]);
    let session = session_values(n).await;
    let mut shown = Vec::new();
    for s in [&mut *n, &mut *c] {
        shown.push(vec![
            one(s, "SELECT VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_SCHEMA = 'nbe'").await,
            one(s, "SELECT ROUTINE_DEFINITION FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'nbe' AND ROUTINE_NAME = 'f'").await,
            one(s, "SELECT SQL_MODE FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'nbe' AND ROUTINE_NAME = 'p'").await,
            one(s, "SELECT ACTION_STATEMENT FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = 'nbe'").await,
            one(s, "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'nbe' AND TABLE_NAME = 't' AND COLUMN_NAME = 'd'").await,
            rows(s, "SHOW CREATE TABLE nbe.t").await.remove(0).remove(1),
            rows(s, "SHOW CREATE PROCEDURE nbe.p").await.remove(0).remove(2),
        ]);
    }
    (values, session, shown)
}

#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backslashes_keep_their_values_and_definitions_read_back() {
    let ports = [
        (
            "MariaDB",
            var("SPRIG_LIVE_GW1_MARIADB"),
            std::env::var("SPRIG_TEST_REF_MARIADB").ok(),
        ),
        (
            "MySQL",
            var("SPRIG_LIVE_GW1_MYSQL"),
            std::env::var("SPRIG_TEST_REF_MYSQL").ok(),
        ),
    ];
    for (port, addr, reference) in &ports {
        let mut c = sprig(addr).await;
        must(&mut c, "DROP DATABASE IF EXISTS nbe").await;
        must(&mut c, "CREATE DATABASE nbe").await;
        let mut n = sprig(addr).await;
        must(&mut n, NBE).await;
        must(&mut n, "USE nbe").await;
        let (values, session, shown) = script(&mut c, &mut n).await;
        println!("{port}: values {values:?}");
        println!("{port}: session {session:?}");
        // The values, as both servers keep them.
        for (i, (id, v, d)) in ROWS.iter().enumerate() {
            assert_eq!(values[i], vec![*id, *v, *d], "{port}: row {id}");
        }
        assert_eq!(
            values[3],
            vec!["615C62", "705C715C7A5C25"],
            "{port}: the view"
        );
        assert_eq!(values[4], vec!["615C62", "775C7A5C25"], "{port}: the view");
        assert_eq!(
            values[5],
            vec!["615C62", "785C795C7A5C25"],
            "{port}: the view"
        );
        assert_eq!(values[6], vec!["665C67"], "{port}: the function");
        assert_eq!(session, SESSION_VALUES, "{port}: the session's own values");
        // The definitions read back the same from either session, with the
        // values each server shows.
        assert_eq!(
            shown[0], shown[1],
            "{port}: shown alike in an NBE and a default session"
        );
        let s = &shown[0];
        println!("{port}: shown {s:?}");
        assert!(s[0].contains(r"'a\\b'"), "{port}: view definition {}", s[0]);
        assert!(s[1].contains(r"'f\g'"), "{port}: routine body {}", s[1]);
        assert!(
            s[2].contains("NO_BACKSLASH_ESCAPES"),
            "{port}: routine sql_mode {}",
            s[2]
        );
        assert!(s[3].contains(r"'\z'"), "{port}: trigger body {}", s[3]);
        let default = if *port == "MariaDB" {
            r"'d\\e'"
        } else {
            r"d\e"
        };
        assert_eq!(s[4], default, "{port}: COLUMN_DEFAULT");
        assert!(
            s[5].contains(r"DEFAULT 'd\\e'"),
            "{port}: SHOW CREATE TABLE {}",
            s[5]
        );
        assert!(
            s[6].contains(r"'p\q'"),
            "{port}: SHOW CREATE PROCEDURE {}",
            s[6]
        );
        // LIKE: both servers have no default escape under
        // NO_BACKSLASH_ESCAPES ('a%' LIKE 'a\%' is 0). Shown, not asserted.
        let like = rows(&mut n, r"SELECT 'a%' LIKE 'a\%', 'ab' LIKE 'a\%'").await;
        println!("{port}: LIKE under NO_BACKSLASH_ESCAPES {like:?} (servers: [0, 0])");
        // The same script on the reference server, when there is one.
        if let Some(r) = reference {
            let pass = var("SPRIG_TEST_REF_PASSWORD");
            let mut rc = conn_to(r, "root", &pass, false).await;
            must(&mut rc, "DROP DATABASE IF EXISTS nbe").await;
            must(&mut rc, "CREATE DATABASE nbe").await;
            let mut rn = conn_to(r, "root", &pass, false).await;
            must(&mut rn, NBE).await;
            must(&mut rn, "USE nbe").await;
            let (rv, rs, rshown) = script(&mut rc, &mut rn).await;
            assert_eq!(values, rv, "{port}: values against the reference");
            assert_eq!(session, rs, "{port}: session values against the reference");
            assert_eq!(
                shown[0][4], rshown[0][4],
                "{port}: COLUMN_DEFAULT against the reference"
            );
            must(&mut rc, "DROP DATABASE nbe").await;
        }
        must(&mut c, "DROP DATABASE nbe").await;
        println!("{port}: NO_BACKSLASH_ESCAPES round trip PASS");
    }
}
