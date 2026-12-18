//! The error codes clients key on, on both SQL ports of an engine tenant
//! (SE2010–SE2013, SE2090–SE2094, SE2525–SE2527): text that isn't SQL is the server's
//! syntax error (1064, near where it stops), also when the parser reads it
//! (`==`, `LEFT JOIN` without `ON`, a cast type the server doesn't have,
//! one server's syntax on the other's port); SQL the engine doesn't run
//! yet is 39960; a function or database no server has is the servers'
//! 1305 / 1146; a column a `SET` value reads is named in the servers'
//! clause, and a variable only the other port's server has is 1193. Every
//! expectation was taken from `mysql:8.4` (3306) and `mariadb:11.8`
//! (3307).
//!
//! ```sh
//! export SPRIG_TEST_SQLERR=127.0.0.1:<mysql port>,127.0.0.1:<mariadb port>,<user>,<password>
//! cargo test -p sprig-gateway --test sql_errors_live -- --ignored --nocapture
//! ```
//!
//! The user belongs to an engine tenant that may create a database
//! (`tools/live/run.sh gateway` runs it with `acme.app`).

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

const VAR: &str = "SPRIG_TEST_SQLERR";

/// The variable's four parts: MySQL port, MariaDB port, user, password.
fn env() -> Vec<String> {
    let v = std::env::var(VAR)
        .unwrap_or_else(|_| panic!("live test run without {VAR}: see tools/live/README.md"));
    let p: Vec<String> = v.split(',').map(str::to_owned).collect();
    assert_eq!(p.len(), 4, "{VAR}: mysql,mariadb,user,password");
    p
}

async fn login(addr: &str, db: Option<&str>) -> Conn {
    let e = env();
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(e[2].clone()))
        .pass(Some(e[3].clone()))
        .db_name(db)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.expect("login")
}

/// The statement's error: (code, SQLSTATE, message); `None` when it ran.
async fn run(c: &mut Conn, sql: &str) -> Option<(u16, String, String)> {
    match c.query_drop(sql).await {
        Ok(()) => None,
        Err(mysql_async::Error::Server(s)) => Some((s.code, s.state, s.message)),
        Err(e) => panic!("{sql}: {e}"),
    }
}

/// What each port answers for a statement: the code (0: it runs), and a
/// piece of the message.
struct Case {
    sql: &'static str,
    mysql: (u16, &'static str),
    maria: (u16, &'static str),
}

const CASES: &[Case] = &[
    // Text that isn't SQL: 1064 near where the server stops (SE2010).
    Case {
        sql: "SELECT FROM nowhere",
        mysql: (
            1064,
            "MySQL server version for the right syntax to use near 'FROM nowhere' at line 1",
        ),
        maria: (
            1064,
            "MariaDB server version for the right syntax to use near 'FROM nowhere' at line 1",
        ),
    },
    Case {
        sql: "SELECT * FROM t WHERE",
        mysql: (1064, "near '' at line 1"),
        maria: (1064, "near '' at line 1"),
    },
    Case {
        sql: "SELECT a,\n  FROM t",
        mysql: (1064, "near 'FROM t' at line 2"),
        maria: (1064, "near 'FROM t' at line 2"),
    },
    Case {
        sql: "UPDATE t SET a = WHERE id = 1",
        mysql: (1064, "near 'WHERE id = 1' at line 1"),
        maria: (1064, "near 'WHERE id = 1' at line 1"),
    },
    Case {
        sql: "INSERT INTO t VALUES 1, 2",
        mysql: (1064, "near '1, 2' at line 1"),
        maria: (1064, "near '1, 2' at line 1"),
    },
    Case {
        sql: "DROP TABLE",
        mysql: (1064, "near '' at line 1"),
        maria: (1064, "near '' at line 1"),
    },
    Case {
        sql: "SHOW TABLESS",
        mysql: (1064, "near 'TABLESS' at line 1"),
        maria: (1064, "near 'TABLESS' at line 1"),
    },
    Case {
        sql: "CREATE VIEW v AS",
        mysql: (1064, "MySQL server version"),
        maria: (1064, "MariaDB server version"),
    },
    // SQL the server takes and the engine doesn't run yet: 39960.
    Case {
        sql: "HELP 'select'",
        mysql: (39960, "HELP"),
        maria: (39960, "HELP"),
    },
    Case {
        sql: "SELECT 'a' SOUNDS LIKE 'a'",
        mysql: (39960, "SOUNDS LIKE"),
        maria: (39960, "SOUNDS LIKE"),
    },
    Case {
        sql: "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'x'",
        mysql: (39960, "SIGNAL"),
        maria: (39960, "SIGNAL"),
    },
    // One server's syntax: the other's 1064.
    Case {
        sql: "SELECT * FROM t FOR SYSTEM_TIME ALL",
        mysql: (1064, "near"),
        maria: (39960, "system-versioned"),
    },
    Case {
        sql: "LOCK INSTANCE FOR BACKUP",
        mysql: (39960, "LOCK INSTANCE"),
        maria: (1064, "near"),
    },
    // Names (SE2011).
    Case {
        sql: "UPDATE t SET a = nosuch",
        mysql: (1054, "Unknown column 'nosuch' in 'field list'"),
        maria: (1054, "Unknown column 'nosuch' in 'SELECT'"),
    },
    Case {
        sql: "SELECT nosuch FROM t",
        mysql: (1054, "in 'field list'"),
        maria: (1054, "in 'SELECT'"),
    },
    // Variables (SE2012, SE2013).
    Case {
        sql: "SELECT @@tx_isolation",
        mysql: (1193, "Unknown system variable 'tx_isolation'"),
        maria: (0, ""),
    },
    Case {
        sql: "SET SESSION tx_read_only = 0",
        mysql: (1193, "Unknown system variable 'tx_read_only'"),
        maria: (0, ""),
    },
    Case {
        sql: "SELECT @@max_statement_time",
        mysql: (1193, "Unknown system variable 'max_statement_time'"),
        maria: (0, ""),
    },
    Case {
        sql: "SELECT @@session.character_set_collations",
        mysql: (1193, "Unknown system variable 'character_set_collations'"),
        maria: (0, ""),
    },
    Case {
        sql: "SELECT @@innodb_snapshot_isolation",
        mysql: (1193, "Unknown system variable 'innodb_snapshot_isolation'"),
        maria: (0, ""),
    },
    Case {
        sql: "SET max_execution_time = 1",
        mysql: (0, ""),
        maria: (1193, "Unknown system variable 'max_execution_time'"),
    },
    Case {
        sql: "SET sql_select_limit = @@session.sql_select_limit",
        mysql: (0, ""),
        maria: (0, ""),
    },
    Case {
        sql: "SET auto_increment_increment = @@session.auto_increment_increment",
        mysql: (0, ""),
        maria: (0, ""),
    },
    Case {
        sql: "SET sql_select_limit = 'abc'",
        mysql: (1232, "sql_select_limit"),
        maria: (1232, "sql_select_limit"),
    },
    // What the parser reads and the servers refuse (SE2090, SE2091).
    Case {
        sql: "SELECT * FROM t WHERE a == 1",
        mysql: (1064, "near '== 1' at line 1"),
        maria: (1064, "near '= 1' at line 1"),
    },
    Case {
        sql: "SELECT * FROM t LEFT JOIN u WHERE t.id = 1",
        mysql: (1064, "near 'WHERE t.id = 1' at line 1"),
        maria: (1064, "near 'WHERE t.id = 1' at line 1"),
    },
    Case {
        sql: "SELECT * FROM t PROCEDURE",
        mysql: (1064, "near 'PROCEDURE' at line 1"),
        maria: (1064, "near '' at line 1"),
    },
    Case {
        sql: "SELECT a FROM t INTO",
        mysql: (1064, "near '' at line 1"),
        maria: (1064, "near '' at line 1"),
    },
    Case {
        sql: "SELECT MAX() FROM t",
        mysql: (1064, "near ') FROM t' at line 1"),
        maria: (1064, "near ') FROM t' at line 1"),
    },
    Case {
        sql: "SELECT CAST(a AS FOO) FROM t",
        mysql: (1064, "near 'FOO) FROM t' at line 1"),
        maria: (4161, "Unknown data type: 'FOO'"),
    },
    Case {
        sql: "SELECT CAST(a AS INT) FROM t",
        mysql: (1064, "near 'INT) FROM t' at line 1"),
        maria: (0, ""),
    },
    Case {
        sql: "SELECT CAST(a AS JSON) FROM t",
        mysql: (0, ""),
        maria: (1064, "near 'JSON) FROM t' at line 1"),
    },
    Case {
        sql: "SELECT * FROM t LIMIT a",
        mysql: (1327, "Undeclared variable: a"),
        maria: (1327, "Undeclared variable: a"),
    },
    Case {
        sql: "TABLE t",
        mysql: (0, ""),
        maria: (1064, "near 'TABLE t' at line 1"),
    },
    Case {
        sql: "SELECT 1 MEMBER OF ('[1,2]')",
        mysql: (0, ""),
        maria: (1064, "near 'OF ('[1,2]')' at line 1"),
    },
    Case {
        sql: "EXPLAIN FORMAT=TREE SELECT * FROM t",
        mysql: (0, ""),
        maria: (1791, "Unknown EXPLAIN/ANALYZE format name: 'TREE'"),
    },
    // Names no server has (SE2092).
    Case {
        sql: "SELECT nosuch()",
        mysql: (1305, ".nosuch does not exist"),
        maria: (1305, ".nosuch does not exist"),
    },
    Case {
        sql: "SELECT nosuch.f(1)",
        mysql: (1305, "FUNCTION nosuch.f does not exist"),
        maria: (1305, "FUNCTION nosuch.f does not exist"),
    },
    Case {
        sql: "SELECT * FROM nosuchdb.t",
        mysql: (1049, "Unknown database 'nosuchdb'"),
        maria: (1146, "Table 'nosuchdb.t' doesn't exist"),
    },
    // Read as the servers read them (SE2093).
    Case {
        sql: "SELECT GET_FORMAT(DATE, 'USA'), 0b11 FROM t",
        mysql: (0, ""),
        maria: (0, ""),
    },
    // MariaDB's variable tables: not MySQL 8.4's (SE2094).
    Case {
        sql: "SELECT * FROM information_schema.SESSION_VARIABLES LIMIT 1",
        mysql: (
            1109,
            "Unknown table 'SESSION_VARIABLES' in information_schema",
        ),
        maria: (0, ""),
    },
    // Grammar argument counts, reserved aliases, `?` in a text statement,
    // names as written, `db.t.c` (SE2525).
    Case {
        sql: "SELECT * FROM t LIMIT ?",
        mysql: (1064, "near '?' at line 1"),
        maria: (1064, "near '?' at line 1"),
    },
    Case {
        sql: "SELECT 7 MOD",
        mysql: (1064, "near '' at line 1"),
        maria: (1064, "near '' at line 1"),
    },
    Case {
        sql: "SELECT NOW(1, 2)",
        mysql: (1064, "near ', 2)' at line 1"),
        maria: (1064, "near ' 2)' at line 1"),
    },
    Case {
        sql: "SELECT 1 AS select",
        mysql: (1064, "near 'select' at line 1"),
        maria: (1064, "near 'select' at line 1"),
    },
    Case {
        sql: "SELECT abs()",
        mysql: (1582, "native function 'abs'"),
        maria: (1582, "native function 'abs'"),
    },
    Case {
        sql: "SELECT nosuchdb.t.a FROM t",
        mysql: (1054, "Unknown column 'nosuchdb.t.a' in 'field list'"),
        maria: (1054, "Unknown column 'nosuchdb.t.a' in 'SELECT'"),
    },
    // Cast types (SE2526, SE2527).
    Case {
        sql: "SELECT CAST(1 AS SIGNED INT), CAST('a' AS NCHAR(2)), CAST('a' AS CHAR ASCII)",
        mysql: (0, ""),
        maria: (0, ""),
    },
    Case {
        sql: "SELECT CAST(1 AS UNSIGNED ARRAY)",
        mysql: (1235, "CAST( .. AS .. ARRAY)"),
        maria: (1064, "near 'ARRAY)' at line 1"),
    },
    Case {
        sql: "SELECT CAST(a AS DATETIME(7)) FROM t",
        mysql: (
            1426,
            "Too-big precision 7 specified for 'CAST'. Maximum is 6.",
        ),
        maria: (1426, "Too big precision specified for 'a'. Maximum is 6"),
    },
    Case {
        sql: "SELECT CAST(1.5 AS DOUBLE PRECISION)",
        mysql: (0, ""),
        maria: (1064, "near 'PRECISION)' at line 1"),
    },
    Case {
        sql: "SELECT CAST('abcd' AS CHAR(2) COLLATE utf8mb4_bin)",
        mysql: (1064, "near 'COLLATE utf8mb4_bin)' at line 1"),
        maria: (0, ""),
    },
];

/// What the cast forms the dialect reads give (SE2526), when it isn't what
/// the port's server gives.
async fn cast_forms(c: &mut Conn, mysql: bool) -> Option<String> {
    let got: Option<(String, String, String, String)> = c
        .query_first(
            "SELECT COLLATION(CAST('a' AS NCHAR)), CAST('abc' AS NCHAR(2)), \
             COLLATION(CAST('a' AS CHAR(3) ASCII)), CAST(-1 AS UNSIGNED INT)",
        )
        .await
        .unwrap();
    let nchar = if mysql {
        "utf8mb3_general_ci"
    } else {
        "utf8mb3_uca1400_ai_ci"
    };
    let want = (
        nchar.to_owned(),
        "ab".to_owned(),
        "latin1_swedish_ci".to_owned(),
        "18446744073709551615".to_owned(),
    );
    if got.as_ref() != Some(&want) {
        return Some(format!("cast forms: {got:?}"));
    }
    // The `MOD` operator at `*`'s precedence (SE2526).
    let got: Option<(i64, i64, i64, String)> = c
        .query_first("SELECT 7 MOD 3, 1 + 7 MOD 3 * 2, -7 MOD 3, 7.5 mod 2")
        .await
        .unwrap();
    (got != Some((1, 3, -1, "1.5".to_owned()))).then(|| format!("MOD: {got:?}"))
}

async fn port(addr: &str, mysql: bool) {
    // One database per port: the two tests run at once.
    let db = if mysql {
        "sqlerr_live_my"
    } else {
        "sqlerr_live_ma"
    };
    let mut c = login(addr, None).await;
    c.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
        .await
        .unwrap();
    c.query_drop(format!("CREATE DATABASE {db}")).await.unwrap();
    c.query_drop(format!("USE {db}")).await.unwrap();
    c.query_drop("CREATE TABLE t (id INT PRIMARY KEY, a INT, b VARCHAR(20))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO t VALUES (1, 10, 'x')")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE u (id INT PRIMARY KEY, t_id INT)")
        .await
        .unwrap();
    let mut wrong = Vec::new();
    for case in CASES {
        let (code, piece) = if mysql { case.mysql } else { case.maria };
        let got = run(&mut c, case.sql).await;
        let ok = match (&got, code) {
            (None, 0) => true,
            (Some((g, state, msg)), want) if *g == want => {
                (want != 1064 || state == "42000") && msg.contains(piece)
            }
            _ => false,
        };
        if !ok {
            wrong.push(format!("{}: want {code} '{piece}', got {got:?}", case.sql));
        }
        // 3306's `SET max_execution_time = 1` (a case above) would stop
        // the statements after it.
        if mysql && case.sql.starts_with("SET max_execution_time") {
            c.query_drop("SET max_execution_time = 0").await.unwrap();
        }
        // The session goes on after every error.
        let one: Option<i64> = c.query_first("SELECT 1").await.unwrap();
        assert_eq!(one, Some(1));
    }
    // A prepared statement is judged the same way (COM_STMT_PREPARE).
    match c.prep("SELECT FROM nowhere").await {
        Err(mysql_async::Error::Server(s)) => {
            if s.code != 1064 || !s.message.contains("near 'FROM nowhere' at line 1") {
                wrong.push(format!("prepare: {s:?}"));
            }
        }
        other => wrong.push(format!("prepare: {other:?}")),
    }
    // `GET_FORMAT` and `0b..` as both servers answer them (SE2093).
    let got: Option<(String, String, u64)> = c
        .query_first("SELECT GET_FORMAT(DATE, 'USA'), HEX(0b11), 0b101 + 0")
        .await
        .unwrap();
    if got != Some(("%m.%d.%Y".into(), "03".into(), 5)) {
        wrong.push(format!("GET_FORMAT / 0b: {got:?}"));
    }
    // The cast forms' values and character sets, as each server's (SE2526).
    if let Some(w) = cast_forms(&mut c, mysql).await {
        wrong.push(w);
    }
    // A prepared statement too (SE2090).
    match c.prep("SELECT * FROM t LEFT JOIN u").await {
        Err(mysql_async::Error::Server(s)) if s.code == 1064 && s.message.contains("near ''") => {}
        other => wrong.push(format!("prepare LEFT JOIN: {other:?}")),
    }
    match c.prep("SELECT nosuch(?)").await {
        Err(mysql_async::Error::Server(s))
            if s.code == 1305 && s.message == format!("FUNCTION {db}.nosuch does not exist") => {}
        other => wrong.push(format!("prepare nosuch(): {other:?}")),
    }
    // 3306 neither reads nor lists the variables MySQL 8.4 hasn't got.
    let rows: Vec<(String, String)> = c
        .query(
            "SHOW VARIABLES WHERE Variable_name IN ('innodb_snapshot_isolation', \
             'character_set_collations', 'max_statement_time', 'max_execution_time')",
        )
        .await
        .unwrap();
    let names: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
    let want: &[&str] = if mysql {
        &["max_execution_time"]
    } else {
        &[
            "character_set_collations",
            "innodb_snapshot_isolation",
            "max_statement_time",
        ]
    };
    if names != want {
        wrong.push(format!("SHOW VARIABLES: want {want:?}, got {names:?}"));
    }
    c.query_drop(format!("DROP DATABASE {db}")).await.unwrap();
    assert!(wrong.is_empty(), "{}:\n{}", addr, wrong.join("\n"));
}

#[tokio::test]
#[ignore = "live: needs SPRIG_TEST_SQLERR; tools/live/README.md"]
async fn the_mysql_port_answers_mysqls_codes() {
    port(&env()[0], true).await;
}

#[tokio::test]
#[ignore = "live: needs SPRIG_TEST_SQLERR; tools/live/README.md"]
async fn the_mariadb_port_answers_mariadbs_codes() {
    port(&env()[1], false).await;
}

/// review18 #2/#7 (SE2577): a partitioning is judged only where a
/// statement states it, on that statement's port. `HASH (id + x'01')` is
/// taken on 3306 (MySQL reads `x'..'` as a number; MariaDB as a string,
/// 1491); the table then serves SHOW CREATE TABLE, `information_schema`,
/// ALTER, CREATE ... LIKE and RENAME from both ports. Restating an
/// expression either server refuses is still refused.
#[tokio::test]
#[ignore = "live: needs SPRIG_TEST_SQLERR; tools/live/README.md"]
async fn a_partitioning_is_judged_where_a_statement_states_it() {
    let db = "sqlerr_live_part";
    let e = env();
    let mut my = login(&e[0], None).await;
    my.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
        .await
        .unwrap();
    my.query_drop(format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    my.query_drop(format!("USE {db}")).await.unwrap();
    let mut ma = login(&e[1], Some(db)).await;
    let create = "CREATE TABLE h (id INT, a INT) PARTITION BY HASH (id + x'01') PARTITIONS 2";
    let mut wrong = Vec::new();
    match run(&mut ma, create).await {
        Some((1491, ..)) => {}
        other => wrong.push(format!("3307 {create}: {other:?}, want 1491")),
    }
    my.query_drop(create).await.unwrap();
    my.query_drop("INSERT INTO h VALUES (1, 1), (2, 2), (3, 3)")
        .await
        .unwrap();
    for (c, port) in [(&mut my, 3306), (&mut ma, 3307)] {
        match c
            .query_first::<(String, String), _>("SHOW CREATE TABLE h")
            .await
        {
            Ok(Some((_, text))) if text.contains("PARTITION BY HASH") => {}
            other => wrong.push(format!("{port} SHOW CREATE TABLE: {other:?}")),
        }
        let n: Option<i64> = c
            .query_first(format!(
                "SELECT COUNT(*) FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA = '{db}' \
                 AND TABLE_NAME = 'h'"
            ))
            .await
            .unwrap();
        if n != Some(2) {
            wrong.push(format!("{port} information_schema.PARTITIONS rows: {n:?}"));
        }
        for sql in [
            format!("ALTER TABLE h ADD COLUMN c{port} INT"),
            format!("CREATE TABLE l{port} LIKE h"),
            "RENAME TABLE h TO h_renamed".to_owned(),
            "RENAME TABLE h_renamed TO h".to_owned(),
        ] {
            if let Some(got) = run(c, &sql).await {
                wrong.push(format!("{port} {sql}: {got:?}"));
            }
        }
        let sql = "ALTER TABLE h PARTITION BY HASH (id & 3) PARTITIONS 2";
        match run(c, sql).await {
            Some((1564, ..)) => {}
            other => wrong.push(format!("{port} {sql}: {other:?}, want 1564")),
        }
    }
    let sql = "ALTER TABLE h PARTITION BY HASH (id + x'01') PARTITIONS 3";
    match run(&mut ma, sql).await {
        Some((1491, ..)) => {}
        other => wrong.push(format!("3307 {sql}: {other:?}, want 1491")),
    }
    let rows: Option<i64> = my.query_first("SELECT COUNT(*) FROM h").await.unwrap();
    if rows != Some(3) {
        wrong.push(format!("rows after: {rows:?}"));
    }
    my.query_drop(format!("DROP DATABASE {db}")).await.unwrap();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
