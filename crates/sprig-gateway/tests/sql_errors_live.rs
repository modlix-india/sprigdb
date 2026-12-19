//! The error codes clients key on, on both SQL ports of an engine tenant
//! (SE2010–SE2013, SE2090–SE2094, SE2525–SE2527, SE2625–SE2627): text that isn't SQL is
//! the server's syntax error (1064, near where it stops), also when the parser reads it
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
    // A DECIMAL scale over the port's server's limit (SE2627): MariaDB
    // over 38 (a cast ran as 38), MySQL over 30.
    Case {
        sql: "SELECT CAST(1 AS DECIMAL(65,39))",
        mysql: (
            1425,
            "Too big scale 39 specified for column '1'. Maximum is 30.",
        ),
        maria: (1425, "Too big scale specified for '1'. Maximum is 38"),
    },
    Case {
        sql: "CREATE TABLE d39 (x DECIMAL(65,39))",
        mysql: (
            1425,
            "Too big scale 39 specified for column 'x'. Maximum is 30.",
        ),
        maria: (1425, "Too big scale specified for 'x'. Maximum is 38"),
    },
    Case {
        sql: "CREATE TABLE d31 (x DECIMAL(65,31))",
        mysql: (
            1425,
            "Too big scale 31 specified for column 'x'. Maximum is 30.",
        ),
        maria: (0, ""),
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

/// The `partitions` column of each row `EXPLAIN [PARTITIONS] sql` gives.
async fn partitions(c: &mut Conn, mysql: bool, sql: &str) -> Vec<Option<String>> {
    let explain = if mysql {
        "EXPLAIN"
    } else {
        "EXPLAIN PARTITIONS"
    };
    let rows: Vec<mysql_async::Row> = c.query(format!("{explain} {sql}")).await.unwrap();
    rows.iter()
        .map(|r| {
            let i = r
                .columns_ref()
                .iter()
                .position(|col| col.name_str() == "partitions")
                .expect("a partitions column");
            r.get::<Option<String>, _>(i).flatten()
        })
        .collect()
}

/// SE2625 and SE2626 (review18 part A, explain2 lows 1 and 3): on both
/// ports, a `BIGINT UNSIGNED` table takes `RANGE` bounds above
/// `i64::MAX` (it was 1064), routes each row to its partition across the
/// edge (inserts, updates, `PARTITION (p)` reads and writes, `TRUNCATE
/// PARTITION`), lists the servers' partitions in `EXPLAIN`, and prints the
/// bounds as the servers do; `HASH (u)` names its rows as it places them;
/// `RANGE COLUMNS` lists only the partitions a prefix interval reaches.
/// Every expectation from `mysql:8.4` and `mariadb:11.8`
/// (target/delegate/sqlprobe/probe).
#[tokio::test]
#[ignore = "live: needs SPRIG_TEST_SQLERR; tools/live/README.md"]
#[allow(clippy::too_many_lines)] // one check after another, both ports
async fn bigint_unsigned_partitions_route_across_the_i64_edge() {
    let e = env();
    let mut wrong = Vec::new();
    for (addr, mysql) in [(&e[0], true), (&e[1], false)] {
        let port = if mysql { 3306 } else { 3307 };
        let db = format!("sqlerr_live_u{port}");
        let mut c = login(addr, None).await;
        c.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
            .await
            .unwrap();
        c.query_drop(format!("CREATE DATABASE {db}")).await.unwrap();
        c.query_drop(format!("USE {db}")).await.unwrap();
        let ub = "CREATE TABLE ub (u BIGINT UNSIGNED NOT NULL PRIMARY KEY) PARTITION BY RANGE (u) \
                  (PARTITION p0 VALUES LESS THAN (9223372036854775807), \
                  PARTITION p1 VALUES LESS THAN (9223372036854775808), \
                  PARTITION p2 VALUES LESS THAN (10000000000000000000), \
                  PARTITION p3 VALUES LESS THAN (18446744073709551615), \
                  PARTITION p4 VALUES LESS THAN MAXVALUE)";
        if let Some(got) = run(&mut c, ub).await {
            wrong.push(format!("{port} CREATE ub: {got:?}"));
            c.query_drop(format!("DROP DATABASE {db}")).await.unwrap();
            continue;
        }
        c.query_drop(
            "INSERT INTO ub VALUES (0), (1), (9223372036854775806), (9223372036854775807), \
             (9223372036854775808), (9223372036854775809), (9999999999999999999), \
             (10000000000000000000), (18446744073709551614), (18446744073709551615)",
        )
        .await
        .unwrap();
        let mut counts = Vec::new();
        for p in 0..5 {
            let n: Option<i64> = c
                .query_first(format!("SELECT COUNT(*) FROM ub PARTITION (p{p})"))
                .await
                .unwrap();
            counts.push(n.unwrap_or(-1));
        }
        if counts != [3, 1, 3, 2, 1] {
            wrong.push(format!("{port} ub rows per partition: {counts:?}"));
        }
        for (w, want) in [
            ("u = 9223372036854775807", "p1"),
            ("u = 9223372036854775808", "p2"),
            ("u = 18446744073709551615", "p4"),
            ("u < 9223372036854775808", "p0,p1"),
            ("u > 9223372036854775807", "p2,p3,p4"),
            (
                "u BETWEEN 10000000000000000001 AND 11000000000000000000",
                "p3",
            ),
            (
                "u >= 9223372036854775807 AND u <= 9223372036854775808",
                "p1,p2",
            ),
            ("u > 10000000000000000000", "p3,p4"),
        ] {
            let got = partitions(&mut c, mysql, &format!("SELECT * FROM ub WHERE {w}")).await;
            if got != [Some(want.to_owned())] {
                wrong.push(format!("{port} EXPLAIN ub WHERE {w}: {got:?}, want {want}"));
            }
        }
        let text: Option<(String, String)> = c.query_first("SHOW CREATE TABLE ub").await.unwrap();
        if !text.as_ref().is_some_and(|t| {
            t.1.contains("VALUES LESS THAN (18446744073709551615)")
                && t.1.contains("VALUES LESS THAN (9223372036854775808)")
        }) {
            wrong.push(format!("{port} SHOW CREATE TABLE ub: {text:?}"));
        }
        let shown: Vec<String> = c
            .query(format!(
                "SELECT PARTITION_DESCRIPTION FROM information_schema.PARTITIONS WHERE \
                 TABLE_SCHEMA = '{db}' AND TABLE_NAME = 'ub' ORDER BY PARTITION_ORDINAL_POSITION"
            ))
            .await
            .unwrap();
        if shown
            != [
                "MAXVALUE",
                "-9223372036854775808",
                "-8446744073709551616",
                "-1",
                "MAXVALUE",
            ]
        {
            wrong.push(format!("{port} PARTITION_DESCRIPTION: {shown:?}"));
        }
        // Updates move rows across the edge; TRUNCATE PARTITION and a
        // written PARTITION (p) go by the same bounds.
        for sql in [
            "CREATE TABLE ux (u BIGINT UNSIGNED NOT NULL PRIMARY KEY, v INT) PARTITION BY RANGE (u) \
             (PARTITION p0 VALUES LESS THAN (9223372036854775808), \
             PARTITION p1 VALUES LESS THAN MAXVALUE)",
            "INSERT INTO ux VALUES (9223372036854775807, 1), (9223372036854775808, 2), \
             (18446744073709551615, 3)",
            "UPDATE ux SET u = 18446744073709551614 WHERE u = 9223372036854775807",
            "UPDATE ux SET u = 7 WHERE u = 9223372036854775808",
        ] {
            if let Some(got) = run(&mut c, sql).await {
                wrong.push(format!("{port} {sql}: {got:?}"));
            }
        }
        let p1: Vec<u64> = c
            .query("SELECT u FROM ux PARTITION (p1) ORDER BY u")
            .await
            .unwrap();
        if p1 != [18_446_744_073_709_551_614, 18_446_744_073_709_551_615] {
            wrong.push(format!("{port} ux p1: {p1:?}"));
        }
        c.query_drop("ALTER TABLE ux TRUNCATE PARTITION p1")
            .await
            .unwrap();
        let left: Vec<u64> = c.query("SELECT u FROM ux ORDER BY u").await.unwrap();
        if left != [7] {
            wrong.push(format!("{port} ux after TRUNCATE PARTITION p1: {left:?}"));
        }
        match run(
            &mut c,
            "INSERT INTO ux PARTITION (p0) VALUES (9223372036854775808, 9)",
        )
        .await
        {
            Some((1748, ..)) => {}
            other => wrong.push(format!("{port} INSERT PARTITION (p0) 2^63: {other:?}")),
        }
        // HASH (u) names its rows as it places them (the servers hash the
        // wrapped signed value).
        c.query_drop(
            "CREATE TABLE uh (u BIGINT UNSIGNED NOT NULL PRIMARY KEY) PARTITION BY HASH (u) \
             PARTITIONS 7",
        )
        .await
        .unwrap();
        c.query_drop(
            "INSERT INTO uh VALUES (5), (9223372036854775807), (9223372036854775808), \
             (10000000000000000000), (18446744073709551614), (18446744073709551615)",
        )
        .await
        .unwrap();
        let p2: Vec<u64> = c
            .query("SELECT u FROM uh PARTITION (p2) ORDER BY u")
            .await
            .unwrap();
        let p6: Vec<u64> = c
            .query("SELECT u FROM uh PARTITION (p6) ORDER BY u")
            .await
            .unwrap();
        if p2 != [18_446_744_073_709_551_614] || p6 != [10_000_000_000_000_000_000] {
            wrong.push(format!("{port} uh p2 {p2:?} p6 {p6:?}"));
        }
        // LINEAR HASH (u): by the low bits, on both ports.
        c.query_drop(
            "CREATE TABLE uhl (u BIGINT UNSIGNED NOT NULL PRIMARY KEY) PARTITION BY LINEAR HASH \
             (u) PARTITIONS 5",
        )
        .await
        .unwrap();
        c.query_drop(
            "INSERT INTO uhl VALUES (9223372036854775807), (9223372036854775808), \
             (10000000000000000000), (18446744073709551614), (18446744073709551615)",
        )
        .await
        .unwrap();
        let mut held = Vec::new();
        for p in 0..5 {
            let rows: Vec<u64> = c
                .query(format!("SELECT u FROM uhl PARTITION (p{p}) ORDER BY u"))
                .await
                .unwrap();
            held.push(rows);
        }
        let want: [&[u64]; 5] = [
            &[9_223_372_036_854_775_808, 10_000_000_000_000_000_000],
            &[],
            &[18_446_744_073_709_551_614],
            &[9_223_372_036_854_775_807, 18_446_744_073_709_551_615],
            &[],
        ];
        if held != want {
            wrong.push(format!("{port} uhl partitions {held:?}"));
        }
        // RANGE COLUMNS at a bound's prefix (SE2625).
        c.query_drop(
            "CREATE TABLE rc (a INT NOT NULL, b VARCHAR(10) NOT NULL, PRIMARY KEY (a, b)) \
             PARTITION BY RANGE COLUMNS (a, b) (PARTITION q0 VALUES LESS THAN (10, 'm'), \
             PARTITION q1 VALUES LESS THAN (20, MAXVALUE), \
             PARTITION q2 VALUES LESS THAN (MAXVALUE, MAXVALUE))",
        )
        .await
        .unwrap();
        for (w, want) in [
            ("a < 10", "q0"),
            ("a > 10", "q1,q2"),
            ("a = 20", "q1"),
            ("a <= 20", "q0,q1"),
            ("a = 10 AND b > 'm'", "q1"),
        ] {
            let got = partitions(&mut c, mysql, &format!("SELECT * FROM rc WHERE {w}")).await;
            if got != [Some(want.to_owned())] {
                wrong.push(format!("{port} EXPLAIN rc WHERE {w}: {got:?}, want {want}"));
            }
        }
        c.query_drop(format!("DROP DATABASE {db}")).await.unwrap();
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
