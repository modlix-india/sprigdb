//! An engine-only tenant (placed without a MariaDB cluster) through a live
//! gateway: what such a tenant used to be refused, or what used to reach
//! for MariaDB.
//!
//! - MongoDB `sprigCall` on a database stored on the engine runs the logic
//!   function (it answered 39662).
//! - Row-level security with a `SQL SECURITY DEFINER` routine reads the
//!   routines' definers from the engine catalog, never from MariaDB (the
//!   gateway dialled `sprig_ctl` and logged a warning per statement).
//! - Every `information_schema` table on both ports: the probe prints what
//!   each answers, and the tables drivers and tools read must answer.
//!
//! Runs on the stack of `tools/live/stack.sh` (one gateway is enough):
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_STATE=target/live-stack    # where gw1.log is, for the definer check
//! cargo test -p sprig-gateway --test engine_only_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::type_complexity,
    missing_docs
)]

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

fn user() -> String {
    var("SPRIG_LIVE_USER")
}

fn password() -> String {
    var("SPRIG_LIVE_PASSWORD")
}

async fn connect(addr_var: &str) -> Conn {
    let addr = var(addr_var);
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user()))
        .pass(Some(password()))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.expect("login")
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

fn mongo_url() -> String {
    format!(
        "mongodb://{}:{}@{}/?authSource=admin&directConnection=true",
        user(),
        password(),
        var("SPRIG_LIVE_GW1_MONGO")
    )
}

fn mongo_code(e: &mongodb::error::Error) -> i32 {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => c.code,
        _ => 0,
    }
}

// ---- 1. MongoDB sprigCall --------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MONGO, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn mongo_sprig_call_runs_on_an_engine_database() {
    use mongodb::bson::{Bson, doc};
    const DB: &str = "nonly_call";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("USE {DB}"),
        "CREATE TABLE orders (id INT PRIMARY KEY, qty INT NOT NULL)".into(),
        "CREATE FUNCTION add2(a INT, b INT) LANGUAGE javascript EXPOSE (sql, mongo) \
         AS $$ return { sum: a + b }; $$"
            .into(),
        "CREATE FUNCTION put(id INT, qty INT) LANGUAGE javascript EXPOSE (sql, mongo) \
         AS $$ db.exec('INSERT INTO orders VALUES (?, ?)', [id, qty]); return { put: id }; $$"
            .into(),
        "CREATE FUNCTION nomongo(x INT) LANGUAGE javascript EXPOSE (sql) AS $$ return { x }; $$"
            .into(),
    ] {
        must(&mut c, &q).await;
    }
    let client = mongodb::Client::with_uri_str(mongo_url()).await.unwrap();
    let mdb = client.database(DB);
    // By position and by name.
    let r = mdb
        .run_command(doc! {"sprigCall": "add2", "args": [2, 3]})
        .await;
    println!("sprigCall add2 [2, 3]: {r:?}");
    let r = r.expect("sprigCall on an engine database runs");
    assert_eq!(r.get_str("event").unwrap(), "output", "{r:?}");
    let sum = r.get_document("result").unwrap().get("sum").cloned();
    assert!(
        matches!(sum, Some(Bson::Int32(5) | Bson::Int64(5)))
            || matches!(sum, Some(Bson::Double(d)) if (d - 5.0).abs() < 1e-9),
        "{r:?}"
    );
    let r = mdb
        .run_command(doc! {"sprigCall": "add2", "args": {"b": 10, "a": 1}})
        .await
        .expect("by name");
    println!("sprigCall add2 {{a: 1, b: 10}}: {r:?}");
    // A function that writes an engine table: the row is there for SQL.
    mdb.run_command(doc! {"sprigCall": "put", "args": [7, 70]})
        .await
        .expect("a writing function");
    let qty: Option<i64> = c
        .query_first("SELECT qty FROM orders WHERE id = 7")
        .await
        .unwrap();
    assert_eq!(qty, Some(70));
    // Not exposed to mongo: 39789; no such function: 39860.
    let e = mdb
        .run_command(doc! {"sprigCall": "nomongo", "args": [1]})
        .await
        .expect_err("not exposed");
    assert_eq!(mongo_code(&e), 39789, "{e:?}");
    let e = mdb
        .run_command(doc! {"sprigCall": "nosuch"})
        .await
        .expect_err("no such function");
    assert_eq!(mongo_code(&e), 39860, "{e:?}");
    // Inside a transaction on the engine store: refused plainly (263),
    // and the transaction goes on.
    let mut s = client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    mdb.collection::<mongodb::bson::Document>("docs")
        .insert_one(doc! {"_id": 1})
        .session(&mut s)
        .await
        .unwrap();
    let e = mdb
        .run_command(doc! {"sprigCall": "add2", "args": [1, 1]})
        .session(&mut s)
        .await
        .expect_err("inside a transaction");
    println!("sprigCall in a transaction: {e:?}");
    assert_eq!(mongo_code(&e), 263, "{e:?}");
    s.commit_transaction().await.unwrap();
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

// ---- 2. Row-level security: definer routines' definers ---------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_STATE; tools/live/README.md"]
async fn rls_definers_come_from_the_engine_catalog() {
    const DB: &str = "nonly_rls";
    const WARN: &str = "definer routines' definers not read";
    let log = std::path::PathBuf::from(var("SPRIG_LIVE_STATE")).join("gw1.log");
    let before = std::fs::read_to_string(&log)
        .unwrap_or_default()
        .matches(WARN)
        .count();
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("USE {DB}"),
        "CREATE TABLE docs (id INT PRIMARY KEY, owner VARCHAR(32))".into(),
        "INSERT INTO docs VALUES (1, 'a'), (2, 'b')".into(),
        "CREATE POLICY a_only ON docs FOR ALL TO PUBLIC USING (owner = 'a')".into(),
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY".into(),
        "CREATE PROCEDURE count_docs() SQL SECURITY DEFINER SELECT COUNT(*) FROM docs".into(),
    ] {
        must(&mut c, &q).await;
    }
    for _ in 0..5 {
        let _: Vec<(i64, String)> = c.query("SELECT id, owner FROM docs").await.unwrap();
        must(&mut c, "CALL count_docs()").await;
    }
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
    // The log is written asynchronously.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let after = std::fs::read_to_string(&log)
        .unwrap_or_default()
        .matches(WARN)
        .count();
    println!("'{WARN}' in gw1.log: {before} before, {after} after");
    assert_eq!(
        after,
        before,
        "the gateway tried MariaDB for the definers ({} times)",
        after - before
    );
}

// ---- 3. information_schema --------------------------------------------------------

/// Every `information_schema` table of MariaDB 11.8 and MySQL 8.4 (their
/// own `information_schema.TABLES`).
const IS_TABLES: &[&str] = &[
    "ADMINISTRABLE_ROLE_AUTHORIZATIONS",
    "ALL_PLUGINS",
    "APPLICABLE_ROLES",
    "CHARACTER_SETS",
    "CHECK_CONSTRAINTS",
    "CLIENT_STATISTICS",
    "COLLATIONS",
    "COLLATION_CHARACTER_SET_APPLICABILITY",
    "COLUMNS",
    "COLUMNS_EXTENSIONS",
    "COLUMN_PRIVILEGES",
    "COLUMN_STATISTICS",
    "ENABLED_ROLES",
    "ENGINES",
    "EVENTS",
    "FILES",
    "GEOMETRY_COLUMNS",
    "GLOBAL_STATUS",
    "GLOBAL_VARIABLES",
    "INDEX_STATISTICS",
    "INNODB_BUFFER_PAGE",
    "INNODB_BUFFER_PAGE_LRU",
    "INNODB_BUFFER_POOL_STATS",
    "INNODB_CACHED_INDEXES",
    "INNODB_CMP",
    "INNODB_CMPMEM",
    "INNODB_CMPMEM_RESET",
    "INNODB_CMP_PER_INDEX",
    "INNODB_CMP_PER_INDEX_RESET",
    "INNODB_CMP_RESET",
    "INNODB_COLUMNS",
    "INNODB_DATAFILES",
    "INNODB_FIELDS",
    "INNODB_FOREIGN",
    "INNODB_FOREIGN_COLS",
    "INNODB_FT_BEING_DELETED",
    "INNODB_FT_CONFIG",
    "INNODB_FT_DEFAULT_STOPWORD",
    "INNODB_FT_DELETED",
    "INNODB_FT_INDEX_CACHE",
    "INNODB_FT_INDEX_TABLE",
    "INNODB_INDEXES",
    "INNODB_LOCKS",
    "INNODB_LOCK_WAITS",
    "INNODB_METRICS",
    "INNODB_SESSION_TEMP_TABLESPACES",
    "INNODB_SYS_COLUMNS",
    "INNODB_SYS_FIELDS",
    "INNODB_SYS_FOREIGN",
    "INNODB_SYS_FOREIGN_COLS",
    "INNODB_SYS_INDEXES",
    "INNODB_SYS_TABLES",
    "INNODB_SYS_TABLESPACES",
    "INNODB_SYS_TABLESTATS",
    "INNODB_SYS_VIRTUAL",
    "INNODB_TABLES",
    "INNODB_TABLESPACES",
    "INNODB_TABLESPACES_BRIEF",
    "INNODB_TABLESPACES_ENCRYPTION",
    "INNODB_TABLESTATS",
    "INNODB_TEMP_TABLE_INFO",
    "INNODB_TRX",
    "INNODB_VIRTUAL",
    "KEYWORDS",
    "KEY_CACHES",
    "KEY_COLUMN_USAGE",
    "KEY_PERIOD_USAGE",
    "OPTIMIZER_COSTS",
    "OPTIMIZER_TRACE",
    "PARAMETERS",
    "PARTITIONS",
    "PERIODS",
    "PLUGINS",
    "PROCESSLIST",
    "PROFILING",
    "REFERENTIAL_CONSTRAINTS",
    "RESOURCE_GROUPS",
    "ROLE_COLUMN_GRANTS",
    "ROLE_ROUTINE_GRANTS",
    "ROLE_TABLE_GRANTS",
    "ROUTINES",
    "SCHEMATA",
    "SCHEMATA_EXTENSIONS",
    "SCHEMA_PRIVILEGES",
    "SEQUENCES",
    "SESSION_STATUS",
    "SESSION_VARIABLES",
    "SLAVE_STATUS",
    "SPATIAL_REF_SYS",
    "SQL_FUNCTIONS",
    "STATISTICS",
    "ST_GEOMETRY_COLUMNS",
    "ST_SPATIAL_REFERENCE_SYSTEMS",
    "ST_UNITS_OF_MEASURE",
    "SYSTEM_VARIABLES",
    "TABLES",
    "TABLESPACES",
    "TABLESPACES_EXTENSIONS",
    "TABLES_EXTENSIONS",
    "TABLE_CONSTRAINTS",
    "TABLE_CONSTRAINTS_EXTENSIONS",
    "TABLE_PRIVILEGES",
    "TABLE_STATISTICS",
    "THREAD_POOL_GROUPS",
    "THREAD_POOL_QUEUES",
    "THREAD_POOL_STATS",
    "THREAD_POOL_WAITS",
    "TRIGGERS",
    "USERS",
    "USER_ATTRIBUTES",
    "USER_PRIVILEGES",
    "USER_STATISTICS",
    "VIEWS",
    "VIEW_ROUTINE_USAGE",
    "VIEW_TABLE_USAGE",
    "user_variables",
];

/// The tables `SQLAlchemy`, JDBC (Connector/J, `MariaDB` Connector/J),
/// mysqldump / mariadb-dump, `DBeaver`, Prisma and Django read while they
/// introspect a database, that the engine answers: each must answer on the
/// port of the servers that have it (`m` MariaDB, `y` MySQL, `b` both).
/// The rest (MySQL's `*_EXTENSIONS` and `VIEW_*_USAGE`, `GLOBAL_STATUS`)
/// are listed in SE602 with why.
const MUST: &[(&str, char)] = &[
    ("SCHEMATA", 'b'),
    ("TABLES", 'b'),
    ("COLUMNS", 'b'),
    ("STATISTICS", 'b'),
    ("KEY_COLUMN_USAGE", 'b'),
    ("REFERENTIAL_CONSTRAINTS", 'b'),
    ("TABLE_CONSTRAINTS", 'b'),
    ("CHECK_CONSTRAINTS", 'b'),
    ("ROUTINES", 'b'),
    ("PARAMETERS", 'b'),
    ("TRIGGERS", 'b'),
    ("EVENTS", 'b'),
    ("VIEWS", 'b'),
    ("PARTITIONS", 'b'),
    ("ENGINES", 'b'),
    ("CHARACTER_SETS", 'b'),
    ("COLLATIONS", 'b'),
    ("COLLATION_CHARACTER_SET_APPLICABILITY", 'b'),
    ("PLUGINS", 'b'),
    ("PROCESSLIST", 'b'),
    ("FILES", 'b'),
    ("PROFILING", 'b'),
    ("KEYWORDS", 'b'),
    ("SEQUENCES", 'm'),
    ("SQL_FUNCTIONS", 'm'),
    ("ALL_PLUGINS", 'm'),
    ("SPATIAL_REF_SYS", 'm'),
    ("COLUMN_STATISTICS", 'y'),
    // SE642: the session's grants, roles, variables and status.
    ("USER_PRIVILEGES", 'b'),
    ("SCHEMA_PRIVILEGES", 'b'),
    ("TABLE_PRIVILEGES", 'b'),
    ("COLUMN_PRIVILEGES", 'b'),
    ("APPLICABLE_ROLES", 'b'),
    ("ENABLED_ROLES", 'b'),
    ("SESSION_VARIABLES", 'b'),
    ("GLOBAL_VARIABLES", 'b'),
    ("SYSTEM_VARIABLES", 'm'),
    ("SESSION_STATUS", 'b'),
];

/// What `SELECT * FROM information_schema.<t>` answers: rows, or the error.
async fn probe(c: &mut Conn, t: &str, filter: &str) -> Result<usize, (u16, String)> {
    let q = format!("SELECT * FROM information_schema.{t}{filter}");
    match c.query::<mysql_async::Row, _>(&q).await {
        Ok(rows) => Ok(rows.len()),
        Err(mysql_async::Error::Server(s)) => Err((s.code, s.message)),
        Err(e) => Err((0, e.to_string())),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn information_schema_on_an_engine_only_tenant() {
    const DB: &str = "nonly_is";
    let mut setup = connect("SPRIG_LIVE_GW1_MARIADB").await;
    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("USE {DB}"),
        "CREATE TABLE parent (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL UNIQUE)".into(),
        "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, qty INT CHECK (qty > 0), \
         KEY k_pid (parent_id), CONSTRAINT fk_p FOREIGN KEY (parent_id) REFERENCES parent (id))"
            .into(),
        "CREATE VIEW v_child AS SELECT id, qty FROM child".into(),
        "CREATE PROCEDURE p1(IN a INT, OUT b INT) SET b = a + 1".into(),
        "CREATE FUNCTION f1(a INT) RETURNS INT DETERMINISTIC RETURN a * 2".into(),
        "CREATE TRIGGER t1 BEFORE INSERT ON child FOR EACH ROW SET NEW.qty = ABS(NEW.qty)".into(),
    ] {
        must(&mut setup, &q).await;
    }
    let mut failures = Vec::new();
    let mut lines = Vec::new();
    for (port, var_name) in [
        ('m', "SPRIG_LIVE_GW1_MARIADB"),
        ('y', "SPRIG_LIVE_GW1_MYSQL"),
    ] {
        let mut c = connect(var_name).await;
        must(&mut c, &format!("USE {DB}")).await;
        for t in IS_TABLES {
            let r = probe(&mut c, t, "").await;
            let must = MUST
                .iter()
                .any(|(n, w)| n == t && (*w == 'b' || *w == port));
            let shown = match &r {
                Ok(n) => format!("ok {n} rows"),
                Err((code, m)) => format!("ERR {code} {}", m.chars().take(140).collect::<String>()),
            };
            lines.push(format!(
                "{} {port} {t:<40} {shown}",
                if must { "MUST" } else { "    " }
            ));
            if must && r.is_err() {
                failures.push(format!("{port} {t}: {shown}"));
            }
        }
    }
    println!("== information_schema probe (m = MariaDB port, y = MySQL port)");
    for l in &lines {
        println!("{l}");
    }
    // What a few of them hold.
    let mut m = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let mut y = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let mut check = |ok: bool, what: String| {
        println!("{} {what}", if ok { "ok  " } else { "FAIL" });
        if !ok {
            failures.push(what);
        }
    };
    must(
        &mut m,
        &format!("CREATE SEQUENCE {DB}.sq START WITH 5 INCREMENT BY 2"),
    )
    .await;
    let r: Result<Vec<(String, String, i64, i64, i64, String)>, _> = m
        .query(format!(
            "SELECT SEQUENCE_NAME, DATA_TYPE, NUMERIC_PRECISION, START_VALUE, INCREMENT, \
             CYCLE_OPTION FROM information_schema.SEQUENCES WHERE SEQUENCE_SCHEMA = '{DB}'"
        ))
        .await;
    check(
        matches!(&r, Ok(v) if v.len() == 1 && v[0].0 == "sq" && v[0].1 == "bigint" && v[0].2 == 64 && v[0].3 == 5 && v[0].4 == 2 && v[0].5 == "0"),
        format!("m SEQUENCES row: {r:?}"),
    );
    let r = y
        .query_drop("SELECT * FROM information_schema.SEQUENCES")
        .await;
    check(
        matches!(&r, Err(mysql_async::Error::Server(e)) if e.code == 1109),
        format!("y SEQUENCES is MySQL's 1109: {r:?}"),
    );
    let r: Result<Vec<(String, String)>, _> = m
        .query("SELECT ENGINE, SUPPORT FROM information_schema.ENGINES")
        .await;
    check(
        matches!(&r, Ok(v) if v == &[("InnoDB".to_owned(), "DEFAULT".to_owned())]),
        format!("m ENGINES: {r:?}"),
    );
    for (port, c, coll) in [
        ('m', &mut m, "utf8mb4_uca1400_ai_ci"),
        ('y', &mut y, "utf8mb4_0900_ai_ci"),
    ] {
        let r: Result<Option<String>, _> = c
            .query_first(format!(
                "SELECT CHARACTER_SET_NAME FROM information_schema.COLLATIONS \
                 WHERE COLLATION_NAME = '{coll}'"
            ))
            .await;
        println!("{port} COLLATIONS {coll}: {r:?}");
        let r: Result<Option<String>, _> = c
            .query_first(
                "SELECT DEFAULT_COLLATE_NAME FROM information_schema.CHARACTER_SETS \
                 WHERE CHARACTER_SET_NAME = 'utf8mb4'",
            )
            .await;
        check(
            matches!(&r, Ok(Some(_))),
            format!("{port} CHARACTER_SETS utf8mb4: {r:?}"),
        );
    }
    // SHOW statements over the same tables: printed, not checked.
    for q in [
        "SHOW CHARACTER SET LIKE 'utf8mb4'",
        "SHOW COLLATION LIKE 'utf8mb4_bin'",
        "SHOW ENGINES",
        "SHOW PLUGINS",
        "SHOW VARIABLES LIKE 'version'",
        "SHOW STATUS LIKE 'Uptime'",
        "SHOW GRANTS",
    ] {
        let r = m.query::<mysql_async::Row, _>(q).await.map(|v| v.len());
        println!("m {q}: {r:?}");
    }
    must(&mut setup, &format!("DROP DATABASE {DB}")).await;
    assert!(
        failures.is_empty(),
        "{} tables drivers read failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

// ---- n-only 2: SHOW statements, the session tables, temporary MEMORY tables ----

/// A result set: its column names and rows (text; `None` for NULL), or the
/// error.
type Shown = Result<(Vec<String>, Vec<Vec<Option<String>>>), (u16, String)>;

async fn shown(c: &mut Conn, q: &str) -> Shown {
    let err = |e: mysql_async::Error| match e {
        mysql_async::Error::Server(s) => (s.code, s.message),
        e => (0, e.to_string()),
    };
    let mut r = c.query_iter(q).await.map_err(err)?;
    let cols: Vec<String> = r
        .columns_ref()
        .iter()
        .map(|c| c.name_str().into_owned())
        .collect();
    let rows: Vec<mysql_async::Row> = r.collect().await.map_err(err)?;
    drop(r);
    let text = |v: &mysql_async::Value| match v {
        mysql_async::Value::NULL => None,
        mysql_async::Value::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        v => Some(v.as_sql(true).trim_matches('\'').to_owned()),
    };
    let rows = rows
        .iter()
        .map(|row| {
            (0..row.len())
                .map(|i| row.as_ref(i).and_then(text))
                .collect()
        })
        .collect();
    Ok((cols, rows))
}

/// The `SHOW` statements drivers and tools run at connect (JDBC,
/// `SQLAlchemy`, `DBeaver`, mysqldump) answer on both ports of an
/// engine-only tenant, with each server's columns (captured from `MariaDB`
/// 11.8 and `MySQL` 8.4), filtered by `LIKE` and `WHERE` (SE641).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn show_statements_on_an_engine_only_tenant() {
    let mut failures = Vec::new();
    for (port, var_name) in [
        ('m', "SPRIG_LIVE_GW1_MARIADB"),
        ('y', "SPRIG_LIVE_GW1_MYSQL"),
    ] {
        let mysql = port == 'y';
        let mut c = connect(var_name).await;
        let collation_cols: &[&str] = if mysql {
            &[
                "Collation",
                "Charset",
                "Id",
                "Default",
                "Compiled",
                "Sortlen",
                "Pad_attribute",
            ]
        } else {
            &[
                "Collation",
                "Charset",
                "Id",
                "Default",
                "Compiled",
                "Sortlen",
            ]
        };
        let charset_cols: &[&str] = &["Charset", "Description", "Default collation", "Maxlen"];
        let engine_cols: &[&str] = &[
            "Engine",
            "Support",
            "Comment",
            "Transactions",
            "XA",
            "Savepoints",
        ];
        let plugin_cols: &[&str] = &["Name", "Status", "Type", "Library", "License"];
        let var_cols: &[&str] = &["Variable_name", "Value"];
        // (statement, columns, the first column of rows it must have,
        // whether only those).
        let cases: Vec<(&str, &[&str], Vec<&str>, bool)> = vec![
            (
                "SHOW CHARACTER SET",
                charset_cols,
                vec!["utf8mb4", "binary"],
                false,
            ),
            (
                "SHOW CHARACTER SET LIKE 'utf8mb4'",
                charset_cols,
                vec!["utf8mb4"],
                true,
            ),
            (
                "SHOW CHARSET WHERE Charset = 'binary'",
                charset_cols,
                vec!["binary"],
                true,
            ),
            (
                "SHOW COLLATION LIKE 'utf8mb4_bin'",
                collation_cols,
                vec!["utf8mb4_bin"],
                true,
            ),
            (
                "SHOW COLLATION WHERE Collation = 'utf8mb4_bin'",
                collation_cols,
                vec!["utf8mb4_bin"],
                true,
            ),
            ("SHOW ENGINES", engine_cols, vec!["InnoDB"], false),
            ("SHOW STORAGE ENGINES", engine_cols, vec!["InnoDB"], false),
            ("SHOW PLUGINS", plugin_cols, vec![], false),
            (
                "SHOW VARIABLES LIKE 'version'",
                var_cols,
                vec!["version"],
                true,
            ),
            (
                "SHOW SESSION VARIABLES LIKE 'autocommit'",
                var_cols,
                vec!["autocommit"],
                true,
            ),
            (
                "SHOW GLOBAL VARIABLES WHERE Variable_name = 'max_allowed_packet'",
                var_cols,
                vec!["max_allowed_packet"],
                true,
            ),
            (
                "SHOW VARIABLES LIKE 'character_set_c%'",
                var_cols,
                vec!["character_set_client", "character_set_connection"],
                false,
            ),
            (
                "SHOW VARIABLES",
                var_cols,
                vec!["autocommit", "sql_mode", "version"],
                false,
            ),
            ("SHOW STATUS LIKE 'Uptime'", var_cols, vec!["Uptime"], true),
            (
                "SHOW SESSION STATUS WHERE Variable_name = 'Com_select'",
                var_cols,
                vec!["Com_select"],
                true,
            ),
            (
                "SHOW GLOBAL STATUS LIKE 'Uptime'",
                var_cols,
                vec!["Uptime"],
                true,
            ),
        ];
        for (q, cols, want, only) in cases {
            let r = shown(&mut c, q).await;
            let ok = match &r {
                Ok((got_cols, rows)) => {
                    let firsts: Vec<&str> = rows
                        .iter()
                        .filter_map(|r| r.first().and_then(|v| v.as_deref()))
                        .collect();
                    got_cols == cols
                        && want.iter().all(|w| firsts.contains(w))
                        && (!only || firsts.len() == want.len())
                }
                Err(_) => false,
            };
            let what = match &r {
                Ok((cols, rows)) => format!(
                    "{cols:?} {} rows, first {:?}",
                    rows.len(),
                    rows.iter().take(3).collect::<Vec<_>>()
                ),
                Err((code, m)) => format!("ERR {code} {}", m.chars().take(160).collect::<String>()),
            };
            println!("{} {port} {q}: {what}", if ok { "ok  " } else { "FAIL" });
            if !ok {
                failures.push(format!("{port} {q}: {what}"));
            }
        }
        // Values the session set read back.
        must(&mut c, "SET SESSION sql_mode = 'ANSI_QUOTES'").await;
        let r = shown(&mut c, "SHOW VARIABLES LIKE 'sql_mode'").await;
        let ok = matches!(&r, Ok((_, rows)) if rows.len() == 1 && rows[0][1].as_deref() == Some("ANSI_QUOTES"));
        println!(
            "{} {port} sql_mode after SET: {r:?}",
            if ok { "ok  " } else { "FAIL" }
        );
        if !ok {
            failures.push(format!("{port} sql_mode after SET: {r:?}"));
        }
        // The version the port's server reports.
        let r = shown(&mut c, "SHOW VARIABLES LIKE 'version'").await;
        let v = r
            .as_ref()
            .ok()
            .and_then(|(_, rows)| rows.first().and_then(|r| r[1].clone()));
        let ok = v.as_deref().is_some_and(|v| {
            if mysql {
                v.starts_with("8.4")
            } else {
                v.contains("MariaDB")
            }
        });
        println!("{} {port} version: {v:?}", if ok { "ok  " } else { "FAIL" });
        if !ok {
            failures.push(format!("{port} version {v:?}"));
        }
        // SHOW PLUGINS and SHOW ENGINES take no filter on either server.
        for q in ["SHOW PLUGINS LIKE 'x'", "SHOW ENGINES LIKE 'x'"] {
            let r = shown(&mut c, q).await;
            let ok = matches!(&r, Err((1064, _)));
            println!(
                "{} {port} {q}: {:?}",
                if ok { "ok  " } else { "FAIL" },
                r.as_ref().err()
            );
            if !ok {
                failures.push(format!("{port} {q}: {r:?}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The privilege, role, variable and status tables of `information_schema`
/// on an engine-only tenant, from the engine's catalog and grants and the
/// session (SE642): a user's own grants at each level, its roles, and the
/// session's variables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn privilege_and_session_tables_on_an_engine_only_tenant() {
    const DB: &str = "nonly2_priv";
    let mut admin = connect("SPRIG_LIVE_GW1_MARIADB").await;
    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("CREATE TABLE {DB}.t (a INT PRIMARY KEY, b INT)"),
        "DROP USER IF EXISTS nonly2u".into(),
        "DROP ROLE IF EXISTS nonly2r".into(),
        "CREATE USER nonly2u IDENTIFIED BY 'Pw-nonly2-1'".into(),
        "CREATE ROLE nonly2r".into(),
        format!("GRANT SELECT, INSERT ON {DB}.* TO nonly2u"),
        format!("GRANT UPDATE ON {DB}.t TO nonly2u WITH GRANT OPTION"),
        format!("GRANT SELECT (a), UPDATE (b) ON {DB}.t TO nonly2u"),
        format!("GRANT DELETE ON {DB}.* TO nonly2r"),
        "GRANT nonly2r TO nonly2u".into(),
    ] {
        must(&mut admin, &q).await;
    }
    let tenant = user()
        .split_once('.')
        .map(|(t, _)| t.to_owned())
        .unwrap_or_default();
    let mut failures = Vec::new();
    for (port, var_name) in [
        ('m', "SPRIG_LIVE_GW1_MARIADB"),
        ('y', "SPRIG_LIVE_GW1_MYSQL"),
    ] {
        let addr = var(var_name);
        let (host, port_s) = addr.rsplit_once(':').unwrap();
        let opts = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port_s.parse().unwrap())
            .user(Some(format!("{tenant}.nonly2u")))
            .pass(Some("Pw-nonly2-1"))
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
            .prefer_socket(false);
        let mut c = Conn::new(opts).await.expect("nonly2u login");
        let grantee = "'nonly2u'@'%'";
        let cases: Vec<(String, Vec<Vec<&str>>)> = vec![
            (
                "SELECT GRANTEE, TABLE_CATALOG, PRIVILEGE_TYPE, IS_GRANTABLE FROM information_schema.USER_PRIVILEGES".into(),
                vec![vec![grantee, "def", "USAGE", "NO"]],
            ),
            (
                format!("SELECT GRANTEE, TABLE_SCHEMA, PRIVILEGE_TYPE, IS_GRANTABLE FROM information_schema.SCHEMA_PRIVILEGES WHERE TABLE_SCHEMA = '{DB}' ORDER BY PRIVILEGE_TYPE"),
                vec![vec![grantee, DB, "INSERT", "NO"], vec![grantee, DB, "SELECT", "NO"]],
            ),
            (
                format!("SELECT GRANTEE, TABLE_SCHEMA, TABLE_NAME, PRIVILEGE_TYPE, IS_GRANTABLE FROM information_schema.TABLE_PRIVILEGES WHERE TABLE_SCHEMA = '{DB}'"),
                vec![vec![grantee, DB, "t", "UPDATE", "YES"]],
            ),
            (
                format!("SELECT GRANTEE, TABLE_NAME, COLUMN_NAME, PRIVILEGE_TYPE, IS_GRANTABLE FROM information_schema.COLUMN_PRIVILEGES WHERE TABLE_SCHEMA = '{DB}' ORDER BY COLUMN_NAME"),
                vec![vec![grantee, "t", "a", "SELECT", "YES"], vec![grantee, "t", "b", "UPDATE", "YES"]],
            ),
            (
                "SELECT ROLE_NAME, IS_GRANTABLE, IS_DEFAULT FROM information_schema.APPLICABLE_ROLES".into(),
                vec![vec!["nonly2r", "NO", "NO"]],
            ),
        ];
        for (q, want) in &cases {
            let r = shown(&mut c, q).await;
            let ok = matches!(&r, Ok((_, rows)) if rows.len() == want.len()
                && rows.iter().zip(want).all(|(r, w)| r.len() == w.len()
                    && r.iter().zip(w).all(|(a, b)| a.as_deref() == Some(*b))));
            println!("{} {port} {q}: {r:?}", if ok { "ok  " } else { "FAIL" });
            if !ok {
                failures.push(format!("{port} {q}: {r:?}"));
            }
        }
        // ENABLED_ROLES: none (MariaDB: one NULL row), then the role.
        let r = shown(
            &mut c,
            "SELECT ROLE_NAME FROM information_schema.ENABLED_ROLES",
        )
        .await;
        let ok = matches!(&r, Ok((_, rows)) if if port == 'm' { rows == &vec![vec![None]] } else { rows.is_empty() });
        println!(
            "{} {port} ENABLED_ROLES before SET ROLE: {r:?}",
            if ok { "ok  " } else { "FAIL" }
        );
        if !ok {
            failures.push(format!("{port} ENABLED_ROLES before: {r:?}"));
        }
        must(&mut c, "SET ROLE nonly2r").await;
        let r = shown(
            &mut c,
            "SELECT ROLE_NAME FROM information_schema.ENABLED_ROLES",
        )
        .await;
        let ok = matches!(&r, Ok((_, rows)) if rows == &vec![vec![Some("nonly2r".to_owned())]]);
        println!(
            "{} {port} ENABLED_ROLES after SET ROLE: {r:?}",
            if ok { "ok  " } else { "FAIL" }
        );
        if !ok {
            failures.push(format!("{port} ENABLED_ROLES after: {r:?}"));
        }
        // The session's variables and status (MariaDB's tables; 3306's
        // performance_schema tables read the same).
        if port == 'm' {
            must(&mut c, "SET SESSION sql_mode = 'ANSI_QUOTES'").await;
            for (q, want) in [
                (
                    "SELECT VARIABLE_VALUE FROM information_schema.SESSION_VARIABLES WHERE VARIABLE_NAME = 'SQL_MODE'",
                    Some("ANSI_QUOTES"),
                ),
                (
                    "SELECT VARIABLE_VALUE FROM information_schema.GLOBAL_VARIABLES WHERE VARIABLE_NAME = 'AUTOCOMMIT'",
                    Some("ON"),
                ),
                (
                    "SELECT SESSION_VALUE FROM information_schema.SYSTEM_VARIABLES WHERE VARIABLE_NAME = 'SQL_MODE'",
                    Some("ANSI_QUOTES"),
                ),
                (
                    "SELECT COUNT(*) > 0 FROM information_schema.SESSION_STATUS WHERE VARIABLE_NAME = 'UPTIME'",
                    Some("1"),
                ),
            ] {
                let r = shown(&mut c, q).await;
                let ok =
                    matches!(&r, Ok((_, rows)) if rows.len() == 1 && rows[0][0].as_deref() == want);
                println!("{} {port} {q}: {r:?}", if ok { "ok  " } else { "FAIL" });
                if !ok {
                    failures.push(format!("{port} {q}: {r:?}"));
                }
            }
        }
        let r = shown(&mut c, "SELECT VARIABLE_VALUE FROM performance_schema.session_variables WHERE VARIABLE_NAME = 'autocommit'").await;
        println!("{port} performance_schema.session_variables autocommit: {r:?}");
        drop(c.disconnect().await);
    }
    for q in [
        format!("DROP DATABASE {DB}"),
        "DROP USER nonly2u".into(),
        "DROP ROLE nonly2r".into(),
    ] {
        must(&mut admin, &q).await;
    }
    assert!(
        failures.is_empty(),
        "{} failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A temporary table on the engine keeps the engine it names (`MEMORY`,
/// `HEAP`, `MyISAM`), with no warning, even under `reject`, and reports it
/// as both servers do: `SHOW CREATE TABLE` on both ports, and on the
/// `MariaDB` port `SHOW TABLE STATUS` and `information_schema.TABLES`
/// (`MySQL` lists no temporary table there). A `BLOB` in a `MEMORY` table
/// is each server's 1163 (SE643).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn temporary_memory_tables_on_the_engine() {
    const DB: &str = "nonly2_tmp";
    let mut admin = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut admin, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut admin, &format!("CREATE DATABASE {DB}")).await;
    let mut failures = Vec::new();
    let mut check = |ok: bool, what: String| {
        println!("{} {what}", if ok { "ok  " } else { "FAIL" });
        if !ok {
            failures.push(what);
        }
    };
    for (port, var_name) in [
        ('m', "SPRIG_LIVE_GW1_MARIADB"),
        ('y', "SPRIG_LIVE_GW1_MYSQL"),
    ] {
        let mysql = port == 'y';
        let mut c = connect(var_name).await;
        must(&mut c, &format!("USE {DB}")).await;
        for (t, written, shown_as) in [
            ("tm", "MEMORY", "MEMORY"),
            ("th", "HEAP", "MEMORY"),
            ("tmy", "MyISAM", "MyISAM"),
        ] {
            let r = c
                .query_drop(format!(
                    "CREATE TEMPORARY TABLE {t} (id INT PRIMARY KEY, v VARCHAR(10)) ENGINE={written}"
                ))
                .await;
            check(
                r.is_ok() && c.get_warnings() == 0,
                format!(
                    "{port} CREATE TEMPORARY TABLE {t} ENGINE={written}: {r:?}, warnings {}",
                    c.get_warnings()
                ),
            );
            let r: Result<Option<(String, String)>, _> =
                c.query_first(format!("SHOW CREATE TABLE {t}")).await;
            let text = r
                .as_ref()
                .ok()
                .and_then(|o| o.as_ref())
                .map(|(_, s)| s.clone())
                .unwrap_or_default();
            check(
                text.starts_with(&format!("CREATE TEMPORARY TABLE `{t}`"))
                    && text.contains(&format!(") ENGINE={shown_as} DEFAULT CHARSET=utf8mb4")),
                format!("{port} SHOW CREATE TABLE {t}: {r:?}"),
            );
            must(&mut c, &format!("INSERT INTO {t} VALUES (1, 'x')")).await;
            let n: Option<i64> = c
                .query_first(format!("SELECT COUNT(*) FROM {t}"))
                .await
                .unwrap();
            check(n == Some(1), format!("{port} rows in {t}: {n:?}"));
        }
        let r: Result<Vec<(String, String, String)>, _> = c
            .query(format!(
                "SELECT TABLE_NAME, TABLE_TYPE, ENGINE FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = '{DB}' ORDER BY TABLE_NAME"
            ))
            .await;
        let want: Vec<(String, String, String)> = if mysql {
            Vec::new()
        } else {
            [("th", "MEMORY"), ("tm", "MEMORY"), ("tmy", "MyISAM")]
                .iter()
                .map(|(t, e)| ((*t).to_owned(), "TEMPORARY".to_owned(), (*e).to_owned()))
                .collect()
        };
        check(
            r.as_ref().is_ok_and(|v| *v == want),
            format!("{port} information_schema.TABLES: {r:?}"),
        );
        if !mysql {
            let r = shown(&mut c, "SHOW TABLE STATUS LIKE 'tm'").await;
            let ok = matches!(&r, Ok((cols, rows)) if rows.len() == 1
                && cols.get(1).map(String::as_str) == Some("Engine")
                && rows[0].get(1).and_then(|v| v.as_deref()) == Some("MEMORY"));
            check(ok, format!("{port} SHOW TABLE STATUS LIKE 'tm': {r:?}"));
        }
        let r = c
            .query_drop("CREATE TEMPORARY TABLE tb (id INT, b BLOB) ENGINE=MEMORY")
            .await;
        check(
            matches!(&r, Err(mysql_async::Error::Server(e)) if e.code == 1163),
            format!("{port} MEMORY with a BLOB: {r:?}"),
        );
        let r = c
            .query_drop("CREATE TEMPORARY TABLE tn (id INT) ENGINE=NOPE")
            .await;
        check(
            matches!(&r, Err(mysql_async::Error::Server(e)) if e.code == 1286),
            format!("{port} ENGINE=NOPE: {r:?}"),
        );
        // Under `reject` a temporary table still keeps its engine.
        must(&mut c, "SPRIG SET compat.engine_substitution = 'reject'").await;
        let r = c
            .query_drop("CREATE TEMPORARY TABLE tr (id INT) ENGINE=MEMORY")
            .await;
        check(r.is_ok(), format!("{port} under reject: {r:?}"));
        must(&mut c, "SPRIG RESET compat.engine_substitution").await;
        for t in ["tm", "th", "tmy", "tr"] {
            let _ = c
                .query_drop(format!("DROP TEMPORARY TABLE IF EXISTS {t}"))
                .await;
        }
        drop(c.disconnect().await);
    }
    must(&mut admin, &format!("DROP DATABASE {DB}")).await;
    assert!(
        failures.is_empty(),
        "{} failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

// ---- 4. Residency of targeted queue publishes -----------------------------------

/// `sprigctl` of the stack (`$SPRIG_LIVE_BIN/sprigctl`, default
/// `target/debug`, against `SPRIG_LIVE_ADMIN`), with `args`: its stdout, or
/// the failure.
fn sprigctl(args: &[&str]) -> Result<String, String> {
    let bin = std::path::PathBuf::from(
        std::env::var("SPRIG_LIVE_BIN").unwrap_or_else(|_| "target/debug".into()),
    )
    .join("sprigctl");
    let out = std::process::Command::new(bin)
        .args(["--endpoint", &var("SPRIG_LIVE_ADMIN")])
        .args(args)
        .output()
        .map_err(|e| e.to_string())?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ))
    }
}

/// Rewrites the JSON record at etcd key `key` with the `jq` program `prog`
/// (the stack's etcd, `SPRIG_LIVE_ETCD`): the record before.
fn etcd_edit(key: &str, prog: &str) -> String {
    let script = r#"set -euo pipefail
b64() { printf '%s' "$1" | base64 | tr -d '\n'; }
k=$(b64 "$KEY")
old=$(curl -fsS -X POST "$ETCD/v3/kv/range" -d "{\"key\": \"$k\"}" | jq -r '.kvs[0].value' | base64 -d)
new=$(printf '%s' "$old" | jq -c "$PROG")
curl -fsS -X POST "$ETCD/v3/kv/put" -d "$(jq -cn --arg k "$k" --arg v "$(b64 "$new")" '{key: $k, value: $v}')" >/dev/null
printf '%s' "$old""#;
    let out = std::process::Command::new("bash")
        .args(["-c", script])
        .env("ETCD", var("SPRIG_LIVE_ETCD"))
        .env("KEY", key)
        .env("PROG", prog)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "etcd edit of {key}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Puts the JSON record `json` back at `key` (a JSON text is a `jq`
/// program that prints it).
fn etcd_put_raw(key: &str, json: &str) {
    etcd_edit(key, json);
}

/// A tenant's id (`sprigctl tenant show`).
fn tenant_id(name: &str) -> u64 {
    let out = sprigctl(&["-o", "json", "tenant", "show", name]).unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .unwrap()
}

async fn amqp_publish(
    ch: &lapin::Channel,
    exchange: &str,
    key: &str,
    body: &str,
    tenant: Option<&str>,
) -> bool {
    use lapin::options::BasicPublishOptions;
    use lapin::types::{AMQPValue, FieldTable};
    let mut props = lapin::BasicProperties::default().with_delivery_mode(2);
    if let Some(t) = tenant {
        let mut h = FieldTable::default();
        h.insert("x-sprig-tenant".into(), AMQPValue::LongString(t.into()));
        props = props.with_headers(h);
    }
    ch.basic_publish(
        exchange.into(),
        key.into(),
        BasicPublishOptions::default(),
        body.as_bytes(),
        props,
    )
    .await
    .unwrap()
    .await
    .unwrap()
    .is_ack()
}

/// Under `residency.cross_tenant_messaging_strict = on`, a targeted publish
/// into a member's queue whose home data center the publisher's residency
/// doesn't allow is refused (39243) outside a SQL transaction and over
/// AMQP, as it was inside a transaction; one the residency allows goes in.
/// The member's home is moved to another DC (`dc-z`) in its directory entry
/// for the test, and the publisher's residency block set to `[dc-a]`: the
/// one-DC stack can't hold a second DC's tenant, and the refusal comes
/// before anything reaches the member's queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_AMQP, SPRIG_LIVE_ETCD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn targeted_queue_publishes_keep_residency() {
    use lapin::options::ConfirmSelectOptions;
    const DB: &str = "nonly_mq";
    let parent = var("SPRIG_LIVE_TENANT");
    let child = format!("{parent}c");
    let _ = sprigctl(&["tenant", "create", &child, "--under", &parent, "--yes"]);
    let parent_id = tenant_id(&parent);
    let child_id = tenant_id(&child);
    println!("publisher {parent} ({parent_id}), member {child} ({child_id})");
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {DB}")).await;
    for q in [
        format!("CREATE DATABASE {DB}"),
        format!("CREATE EXCHANGE {DB}.jobs TYPE topic FOR EACH TENANT"),
        format!("CREATE QUEUE {DB}.inbox FOR EACH TENANT"),
        format!("BIND QUEUE {DB}.inbox TO EXCHANGE {DB}.jobs KEY 'k.#' FOR EACH TENANT"),
    ] {
        must(&mut c, &q).await;
    }
    let publish_sql = |body: &str| {
        format!("CALL sprig.mq_publish('jobs', '@{child}:k.a', '{body}', '{{}}', 0, '{DB}')")
    };
    let conn = lapin::Connection::connect(
        &format!(
            "amqp://{}:{}@{}/{DB}",
            user(),
            password(),
            var("SPRIG_LIVE_GW1_AMQP")
        ),
        lapin::ConnectionProperties::default(),
    )
    .await
    .unwrap();
    let ch = conn.create_channel().await.unwrap();
    ch.confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    // Strict mode, before any residency: both paths deliver.
    sprigctl(&[
        "settings",
        "set",
        "residency.cross_tenant_messaging_strict",
        "on",
        "--scope",
        "global",
        "--reason",
        "n-only live test",
        "--yes",
    ])
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    must(&mut c, &publish_sql("allowed-sql")).await;
    assert!(amqp_publish(&ch, "jobs", "k.a", "allowed-amqp", Some(&child)).await);
    // The member in another DC, the publisher allowed only dc-a.
    let parent_key = format!("/sprig/g/tenants/{parent_id}");
    let child_key = format!("/sprig/g/tenants/{child_id}");
    let parent_before = etcd_edit(
        &parent_key,
        r#".residency = {"policy": "test", "allowed_dcs": ["dc-a"], "deny_remote_access": false, "state": "compliant"}"#,
    );
    let child_before = etcd_edit(&child_key, r#".home_dc = "dc-z""#);
    let mut problems = Vec::new();
    // Inside a transaction: refused before (and after) the fix.
    must(&mut c, "BEGIN").await;
    let r = c.query_drop(publish_sql("in-txn")).await;
    let _ = c.query_drop("ROLLBACK").await;
    println!("in a transaction: {r:?}");
    if !matches!(&r, Err(mysql_async::Error::Server(s)) if s.code == 39243) {
        problems.push(format!("in a transaction: {r:?}"));
    }
    // Outside a transaction.
    let r = c.query_drop(publish_sql("outside-txn")).await;
    println!("outside a transaction: {r:?}");
    if !matches!(&r, Err(mysql_async::Error::Server(s)) if s.code == 39243) {
        problems.push(format!("outside a transaction: {r:?}"));
    }
    // Over AMQP: not confirmed.
    let acked = amqp_publish(&ch, "jobs", "k.a", "over-amqp", Some(&child)).await;
    println!("over AMQP: acked {acked}");
    if acked {
        problems.push("over AMQP: the publish was confirmed".into());
    }
    let acked = amqp_publish(&ch, "jobs", &format!("@{child}:k.a"), "over-amqp-key", None).await;
    println!("over AMQP (@tenant:key): acked {acked}");
    if acked {
        problems.push("over AMQP (@tenant:key): the publish was confirmed".into());
    }
    // Put the directory back.
    etcd_put_raw(&parent_key, &parent_before);
    etcd_put_raw(&child_key, &child_before);
    let _ = sprigctl(&[
        "settings",
        "reset",
        "residency.cross_tenant_messaging_strict",
        "--scope",
        "global",
        "--reason",
        "n-only live test",
        "--yes",
    ]);
    let _ = c
        .query_drop(format!("DROP EXCHANGE {DB}.jobs IMMEDIATE CASCADE"))
        .await;
    let _ = c
        .query_drop(format!("DROP QUEUE {DB}.inbox IMMEDIATE CASCADE"))
        .await;
    let _ = c.query_drop(format!("DROP DATABASE {DB}")).await;
    assert!(problems.is_empty(), "{problems:#?}");
}

/// Runs `q`, retrying for up to 10 s while it answers `code` (a
/// retryable refusal such as 39110 while a new unit elects its leader).
async fn must_retrying(c: &mut Conn, q: &str, code: u16) {
    let t = std::time::Instant::now();
    loop {
        match c.query_drop(q).await {
            Ok(()) => return,
            Err(mysql_async::Error::Server(e))
                if e.code == code && t.elapsed() < std::time::Duration::from_secs(10) =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(e) => panic!("{q}: {e}"),
        }
    }
}

/// Whether a fan-in read `q` (tenant, count) returned members `first` and `second`.
async fn read_members(conn: &mut Conn, q: &str, first: &str, second: &str) -> (bool, bool) {
    let rows: Vec<(String, u64)> = conn.query(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
    (
        rows.iter().any(|(t, _)| t == first),
        rows.iter().any(|(t, _)| t == second),
    )
}

/// `SELECT ... FAN IN` leaves out members whose residency forbids the read,
/// as Kafka fan-in topics and fan-in sinks do (SE933): a member denying
/// remote access, and, under `residency.cross_tenant_messaging_strict =
/// on`, a member whose residency doesn't allow the reader's home data
/// center. Before, both were read. Two members of the stack's tenant, each
/// with an instance of a `FOR EACH TENANT` stream; the second member's
/// residency is edited in its directory entry and put back after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_ETCD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn fan_in_selects_keep_residency() {
    const DB: &str = "nonly_fanin";
    let parent = var("SPRIG_LIVE_TENANT");
    let (ma, mb) = (format!("{parent}fa"), format!("{parent}fb"));
    for m in [&ma, &mb] {
        let _ = sprigctl(&["tenant", "create", m, "--under", &parent, "--yes"]);
    }
    let b_id = tenant_id(&mb);
    println!("reader {parent}, members {ma} and {mb} ({b_id})");
    let mut conn = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut conn, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut conn,
        &format!("CREATE STREAM {DB}.ev FOR EACH TENANT PARTITIONS 1"),
    )
    .await;
    // SPRIG_FAN_IN is granted by name only, to the tenant's own user (the
    // login is `<tenant>.<user>`).
    let local = user()
        .split_once('.')
        .map_or_else(user, |(_, u)| u.to_owned());
    must(&mut conn, &format!("GRANT SPRIG_FAN_IN ON *.* TO {local}")).await;
    // A new member's unit starts on its first write, which answers 39110
    // (retryable) until the unit has a leader.
    for m in [&ma, &mb] {
        let q = format!("INSERT INTO {DB}.ev FOR TENANT {m} (key, value) VALUES ('k', 'v-{m}')");
        must_retrying(&mut conn, &q, 39110).await;
    }
    let q = format!("SELECT tenant, COUNT(*) FROM {DB}.ev FAN IN GROUP BY tenant ORDER BY tenant");
    // Both instances are read (the instances start on their first record).
    let t = std::time::Instant::now();
    let mut both = (false, false);
    while t.elapsed() < std::time::Duration::from_secs(60) {
        both = read_members(&mut conn, &q, &ma, &mb).await;
        if both == (true, true) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    assert_eq!(both, (true, true), "both members' instances");
    let key = format!("/sprig/g/tenants/{b_id}");
    let before = etcd_edit(
        &key,
        r#".residency = {"policy": "test", "allowed_dcs": [], "deny_remote_access": true, "state": "compliant"}"#,
    );
    let mut problems = Vec::new();
    let got = read_members(&mut conn, &q, &ma, &mb).await;
    println!("{mb} denies remote access: read {got:?}");
    if got != (true, false) {
        problems.push(format!("deny_remote_access: {got:?}"));
    }
    // Remote access allowed, but not in the reader's data center.
    etcd_edit(
        &key,
        r#".residency = {"policy": "test", "allowed_dcs": ["dc-z"], "deny_remote_access": false, "state": "compliant"}"#,
    );
    let got = read_members(&mut conn, &q, &ma, &mb).await;
    println!("{mb} allows only dc-z, strict off: read {got:?}");
    if got != (true, true) {
        problems.push(format!("strict off: {got:?}"));
    }
    sprigctl(&[
        "settings",
        "set",
        "residency.cross_tenant_messaging_strict",
        "on",
        "--scope",
        "global",
        "--reason",
        "p4-fix live test",
        "--yes",
    ])
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let got = read_members(&mut conn, &q, &ma, &mb).await;
    println!("{mb} allows only dc-z, strict on: read {got:?}");
    if got != (true, false) {
        problems.push(format!("strict on: {got:?}"));
    }
    etcd_put_raw(&key, &before);
    let _ = sprigctl(&[
        "settings",
        "reset",
        "residency.cross_tenant_messaging_strict",
        "--scope",
        "global",
        "--reason",
        "p4-fix live test",
        "--yes",
    ]);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let got = read_members(&mut conn, &q, &ma, &mb).await;
    println!("put back: read {got:?}");
    if got != (true, true) {
        problems.push(format!("put back: {got:?}"));
    }
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"))
        .await;
    let _ = conn.query_drop(format!("DROP DATABASE {DB}")).await;
    assert!(problems.is_empty(), "{problems:#?}");
}

/// `tools/live/stack.sh <args>` on this stack (the test's environment).
fn stack(args: &[&str]) -> Result<String, String> {
    let sh = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tools/live/stack.sh");
    let out = std::process::Command::new("bash")
        .arg(sh)
        .args(args)
        .output()
        .map_err(|e| e.to_string())?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

/// Logs in to gw1 again, for up to `secs` (after a restart).
async fn reconnect(secs: u64) -> Conn {
    let t = std::time::Instant::now();
    loop {
        let addr = var("SPRIG_LIVE_GW1_MYSQL");
        let (host, port) = addr.rsplit_once(':').unwrap();
        let o = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(user()))
            .pass(Some(password()))
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
            .prefer_socket(false);
        match Conn::new(o).await {
            Ok(c) => return c,
            Err(_) if t.elapsed().as_secs() < secs => {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            Err(e) => panic!("no login after {secs} s: {e}"),
        }
    }
}

/// After a `kill -9` under writes and a restart, a table's full-text and
/// vector indexes answer within seconds and the node's change log starts
/// (SE935, SE936). Before: `MATCH` answered 39826 and the vector path read
/// every row for ~280 s (until the unit's next write: a new leader's first
/// entry has no payload, and readers waited for the index to pass it), and
/// the change log logged "change log not started ... no longer holds entry
/// 1" (the trim at open landed between its check of the log's first index
/// and its read).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_STATE, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD and a stack this test may kill -9 (tools/live/stack.sh); tools/live/README.md"]
async fn kill9_restart_keeps_indexes_and_change_log() {
    const DB: &str = "nonly_restart";
    const ROWS: u64 = 2000;
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("USE {DB}")).await;
    must(
        &mut c,
        "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT NOT NULL, v VECTOR(4) NOT NULL, \
         FULLTEXT KEY ft (body), VECTOR INDEX (v) DISTANCE=cosine)",
    )
    .await;
    let row = |i: u64| {
        format!(
            "({i}, 'w{} common words', VEC_FromText('[{}, {}, 1, 0.5]'))",
            i % 50,
            f64::from(u32::try_from(i % 97).unwrap()) / 97.0 + 0.01,
            f64::from(u32::try_from(i % 89).unwrap()) / 89.0 + 0.01
        )
    };
    for chunk in (0..ROWS).collect::<Vec<_>>().chunks(200) {
        let vals: Vec<String> = chunk.iter().map(|i| row(*i)).collect();
        must(
            &mut c,
            &format!("INSERT INTO docs VALUES {}", vals.join(", ")),
        )
        .await;
    }
    let ft = "SELECT COUNT(*) FROM docs WHERE MATCH(body) AGAINST ('common')";
    let vq = "EXPLAIN SELECT id FROM docs ORDER BY VEC_DISTANCE_COSINE(v, VEC_FromText('[0.5, 0.5, 1, 0.5]')) LIMIT 10";
    // Both indexes serve before the kill.
    let t = std::time::Instant::now();
    loop {
        let n: mysql_async::Result<Option<u64>> = c.query_first(ft).await;
        if matches!(n, Ok(Some(x)) if x >= ROWS) {
            break;
        }
        assert!(
            t.elapsed().as_secs() < 60,
            "full text before the kill: {n:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    // Writes go on while gw1 is killed.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let stop = std::sync::Arc::clone(&stop);
        tokio::spawn(async move {
            let mut w = connect("SPRIG_LIVE_GW1_MYSQL").await;
            let _ = w.query_drop(format!("USE {DB}")).await;
            let mut i = 100_000u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = w
                    .query_drop(format!(
                        "INSERT INTO docs VALUES ({i}, 'w{} common words', VEC_FromText('[0.3, 0.6, 1, 0.5]'))",
                        i % 50
                    ))
                    .await;
                i += 1;
            }
        })
    };
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let log = std::path::PathBuf::from(var("SPRIG_LIVE_STATE")).join("gw1.log");
    let mark = std::fs::metadata(&log).map_or(0, |m| m.len());
    stack(&["kill", "gw1"]).unwrap();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = writer.await;
    drop(c);
    let t0 = std::time::Instant::now();
    stack(&["start", "gw1"]).unwrap();
    let started = t0.elapsed();
    let mut c = reconnect(60).await;
    must(&mut c, &format!("USE {DB}")).await;
    let ready = t0.elapsed();
    // Full text: the first answer that isn't an error.
    let mut errors = 0;
    let ft_at = loop {
        match c.query_first::<u64, _>(ft).await {
            Ok(Some(n)) if n >= ROWS => break t0.elapsed(),
            Ok(other) => panic!("full text after the restart: {other:?}"),
            Err(e) => {
                errors += 1;
                if errors == 1 {
                    println!("full text after the restart, first error: {e}");
                }
                assert!(
                    t0.elapsed().as_secs() < 120,
                    "full text still failing after 120 s: {e}"
                );
            }
        }
    };
    // Vector: the first EXPLAIN that doesn't read every row.
    let vec_at = loop {
        let rows: Vec<mysql_async::Row> = c.query(vq).await.unwrap();
        let all = rows.iter().any(|r| {
            (0..r.len()).any(|i| {
                r.get_opt::<String, _>(i)
                    .and_then(Result::ok)
                    .is_some_and(|x| x == "ALL")
            })
        });
        if !all {
            break t0.elapsed();
        }
        assert!(
            t0.elapsed().as_secs() < 120,
            "the vector path still reads every row after 120 s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let after = std::fs::read(&log)
        .map(|b| {
            let from = usize::try_from(mark).unwrap_or(0).min(b.len());
            String::from_utf8_lossy(&b[from..]).into_owned()
        })
        .unwrap_or_default();
    let not_started = after.contains("change log not started");
    let opened = after.contains("change log open");
    println!(
        "restart: gw1 ready after {started:?}, login after {ready:?}; MATCH answered after {ft_at:?} ({errors} errors before); \
         the vector path used its index after {vec_at:?}; change log open: {opened}, not started: {not_started}"
    );
    for l in after.lines().filter(|l| l.contains("change log")) {
        println!("  gw1.log: {}", l.chars().take(300).collect::<String>());
    }
    let _ = c.query_drop(format!("DROP DATABASE {DB}")).await;
    assert!(
        !not_started && opened,
        "the change log didn't start after the restart"
    );
    assert!(
        ft_at.as_secs() < 20,
        "MATCH took {ft_at:?} after the restart"
    );
    assert!(
        vec_at.as_secs() < 30,
        "the vector index took {vec_at:?} after the restart"
    );
}

// ---- 5. Redis FCALL of logic functions ------------------------------------------

/// `FCALL` and `FCALL_RO` of logic-layer functions exposed to Redis, on an
/// engine-only tenant: by `db.name`, a read-only call of a writing
/// function refused, and a function not exposed to Redis refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn redis_fcall_runs_logic_functions() {
    const DB: &str = "nonly_fcall";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("USE {DB}"),
        "CREATE TABLE orders (id INT PRIMARY KEY, qty INT NOT NULL)".into(),
        "CREATE FUNCTION add2(a INT, b INT) LANGUAGE javascript EXPOSE (sql, redis) \
         AS $$ return { sum: a + b }; $$"
            .into(),
        "CREATE FUNCTION put(id INT, qty INT) LANGUAGE javascript EXPOSE (sql, redis) \
         AS $$ db.exec('INSERT INTO orders VALUES (?, ?)', [id, qty]); return { put: id }; $$"
            .into(),
        "CREATE FUNCTION hidden(x INT) LANGUAGE javascript EXPOSE (sql) AS $$ return { x }; $$"
            .into(),
    ] {
        must(&mut c, &q).await;
    }
    let url = format!(
        "redis://{}:{}@{}",
        user(),
        password(),
        var("SPRIG_LIVE_GW1_REDIS")
    );
    let client = redis::Client::open(url.as_str()).unwrap();
    let mut rc = client.get_multiplexed_async_connection().await.unwrap();
    let call = |cmd: &str, name: String, args: Vec<i64>| {
        let mut q = redis::cmd(cmd);
        q.arg(name).arg(0);
        for a in args {
            q.arg(a);
        }
        q
    };
    let r: redis::RedisResult<redis::Value> = call("FCALL", format!("{DB}.add2"), vec![2, 3])
        .query_async(&mut rc)
        .await;
    println!("FCALL {DB}.add2 0 2 3: {r:?}");
    assert!(matches!(r, Ok(redis::Value::Int(5))), "{r:?}");
    let r: redis::RedisResult<redis::Value> = call("FCALL", format!("{DB}.put"), vec![9, 90])
        .query_async(&mut rc)
        .await;
    println!("FCALL {DB}.put 0 9 90: {r:?}");
    assert!(matches!(r, Ok(redis::Value::Int(9))), "{r:?}");
    let qty: Option<i64> = c
        .query_first("SELECT qty FROM orders WHERE id = 9")
        .await
        .unwrap();
    assert_eq!(qty, Some(90));
    let r: redis::RedisResult<redis::Value> = call("FCALL_RO", format!("{DB}.put"), vec![10, 1])
        .query_async(&mut rc)
        .await;
    println!("FCALL_RO {DB}.put 0 10 1: {r:?}");
    assert!(r.is_err(), "a read-only call of a writing function: {r:?}");
    let r: redis::RedisResult<redis::Value> = call("FCALL", format!("{DB}.hidden"), vec![1])
        .query_async(&mut rc)
        .await;
    println!("FCALL {DB}.hidden 0 1: {r:?}");
    assert!(r.is_err(), "not exposed to redis: {r:?}");
    let r: redis::RedisResult<redis::Value> = call("FCALL", "nosuchfn".into(), vec![])
        .query_async(&mut rc)
        .await;
    println!("FCALL nosuchfn 0: {r:?}");
    assert!(
        r.as_ref()
            .is_err_and(|e| e.to_string().contains("Function not found")),
        "{r:?}"
    );
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

// ---- Logins on a follower while another user changes ----------------------------

/// A login over HTTP Basic (`SELECT 1` through `sql:query`): the status
/// and the body.
/// `sql` through the HTTP SQL API of the gateway at `addr`, as the stack's
/// user: status and body.
async fn http_query(addr: &str, sql: &str) -> (u16, String) {
    use base64::Engine as _;
    use http_body_util::{BodyExt, Full};
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{}:{}", user(), password()))
    );
    let body = serde_json::json!({ "sql": sql }).to_string();
    let req = hyper::Request::builder()
        .method("POST")
        .uri("/v1/databases/-/sql:query")
        .header("host", addr)
        .header("authorization", auth)
        .header("content-type", "application/json")
        .body(Full::new(bytes::Bytes::from(body)))
        .unwrap();
    let (mut tx, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(tcp))
        .await
        .unwrap();
    tokio::spawn(conn);
    let resp = tx.send_request(req).await.unwrap();
    let status = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&b).into_owned())
}

async fn http_select_one(addr: &str) -> (u16, String) {
    use base64::Engine as _;
    use http_body_util::{BodyExt, Full};
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{}:{}", user(), password()))
    );
    let req = hyper::Request::builder()
        .method("POST")
        .uri("/v1/databases/-/sql:query")
        .header("host", addr)
        .header("authorization", auth)
        .header("content-type", "application/json")
        .body(Full::new(bytes::Bytes::from(r#"{"sql": "SELECT 1"}"#)))
        .unwrap();
    let (mut tx, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(tcp))
        .await
        .unwrap();
    tokio::spawn(conn);
    let resp = tx.send_request(req).await.unwrap();
    let status = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&b).into_owned())
}

/// One login over MySQL at `addr` (the stack's user): the failure, if any.
async fn mysql_login(addr: &str) -> Option<String> {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user()))
        .pass(Some(password()))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    match Conn::new(o).await {
        Ok(c) => {
            drop(c.disconnect().await);
            None
        }
        Err(e) => Some(e.to_string()),
    }
}

/// Other users' changes (`CREATE USER` / `DROP USER`, made through gw2
/// and gw1 in turn) never make a correct password fail on the other
/// gateways, which reload the tenant's auth state from their own replica
/// after each change: logins run without pause on gw2 and gw3 (MySQL and
/// HTTP Basic) while the changes go on, and every one must succeed.
/// Needs a stack of three gateways (`GWS=3`); `SPRIG_LIVE_ROUNDS` changes
/// (default 120).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW2_MYSQL, SPRIG_LIVE_GW3_MYSQL, SPRIG_LIVE_GW2_HTTP, SPRIG_LIVE_GW3_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn logins_on_followers_survive_other_users_changes() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let rounds: usize = std::env::var("SPRIG_LIVE_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(120);
    let stop = Arc::new(AtomicBool::new(false));
    let logins = Arc::new(AtomicUsize::new(0));
    let failures = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let mut tasks = Vec::new();
    for (gw, http) in [
        ("SPRIG_LIVE_GW2_MYSQL", false),
        ("SPRIG_LIVE_GW3_MYSQL", false),
        ("SPRIG_LIVE_GW2_HTTP", true),
        ("SPRIG_LIVE_GW3_HTTP", true),
        ("SPRIG_LIVE_GW2_HTTP", true),
        ("SPRIG_LIVE_GW3_HTTP", true),
    ] {
        let addr = var(gw);
        let (stop, logins, failures) = (
            Arc::clone(&stop),
            Arc::clone(&logins),
            Arc::clone(&failures),
        );
        tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let failed = if http {
                    let (st, body) = http_select_one(&addr).await;
                    (st != 200).then(|| format!("{st} {body}"))
                } else {
                    mysql_login(&addr).await
                };
                logins.fetch_add(1, Ordering::Relaxed);
                if let Some(f) = failed {
                    failures.lock().unwrap().push(format!("{gw}: {f}"));
                }
            }
        }));
    }
    let mut on = [
        connect("SPRIG_LIVE_GW2_MYSQL").await,
        connect("SPRIG_LIVE_GW1_MYSQL").await,
    ];
    let started = std::time::Instant::now();
    for i in 0..rounds {
        let name = format!("nonly_churn{}", i % 4);
        let q = if (i / 2) % 2 == 0 {
            format!("CREATE USER IF NOT EXISTS {name} IDENTIFIED BY 'churn-pw-1'")
        } else {
            format!("DROP USER IF EXISTS {name}")
        };
        // The change itself may meet a leader change of the tenant's unit
        // (39070, 39441: "may or may not have committed"); it is retried,
        // as a client would (the statements are idempotent).
        let mut tries = 0;
        loop {
            match on[i % 2].query_drop(&q).await {
                Ok(()) => break,
                Err(mysql_async::Error::Server(e))
                    if matches!(e.code, 39070 | 39441) && tries < 10 =>
                {
                    tries += 1;
                    println!("round {i}: {q}: {} (retried)", e.message);
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
                Err(e) => panic!("{q}: {e}"),
            }
        }
    }
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.await.unwrap();
    }
    for n in 0..4 {
        let _ = on[1]
            .query_drop(format!("DROP USER IF EXISTS nonly_churn{n}"))
            .await;
    }
    let failures = failures.lock().unwrap().clone();
    // A login refused for its credentials or its auth state is what this
    // test is about; the unit's leadership moving (no leader reachable for
    // a moment on a busy machine) fails reads and logins too, retryably,
    // and is counted apart.
    let leadership = |f: &str| {
        ["39110", "39788", "39441", "39070"]
            .iter()
            .any(|c| f.contains(c))
    };
    let (moved, auth): (Vec<&String>, Vec<&String>) = failures.iter().partition(|f| leadership(f));
    println!(
        "{rounds} user changes in {:?}, {} logins on gw2 and gw3: {} refused for auth, {} while the unit's leadership moved",
        started.elapsed(),
        logins.load(Ordering::Relaxed),
        auth.len(),
        moved.len()
    );
    for f in auth.iter().chain(moved.iter()).take(20) {
        println!("  {f}");
    }
    assert!(auth.is_empty(), "{} logins refused for auth", auth.len());
}

/// SE645: on a follower, a change committed through it is read at once by
/// the next statement of any session there (read your writes across the
/// node), though SE608 keeps serving the cached catalog while it reloads.
/// Each round creates a table with a `CHECK` through a MySQL connection to
/// gw2 or gw3 (forwarded to the leader), then reads
/// `information_schema.CHECK_CONSTRAINTS` over HTTP on the same gateway at
/// once, as the AI session's `the_dba_tools_see_check_clauses...` did.
/// Leadership errors right after the stack starts are retried, not counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW2_MYSQL, SPRIG_LIVE_GW3_MYSQL, SPRIG_LIVE_GW2_HTTP, SPRIG_LIVE_GW3_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn own_ddl_is_read_at_once_on_followers() {
    const DB: &str = "nonly2_ryw";
    const ROUNDS: usize = 25;
    let mut admin = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut admin, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut admin, &format!("CREATE DATABASE {DB}")).await;
    let retryable = |e: &mysql_async::Error| matches!(e, mysql_async::Error::Server(s) if s.state == "40001" || [39110, 39070, 39071, 39788].contains(&s.code));
    let mut misses = Vec::new();
    let mut reads = 0;
    for gw in ["SPRIG_LIVE_GW2_MYSQL", "SPRIG_LIVE_GW3_MYSQL"] {
        for i in 0..ROUNDS {
            let t = format!("t_{}_{i}", &gw[11..14].to_ascii_lowercase());
            let mut writer = connect(gw).await;
            let ddl = format!(
                "CREATE TABLE {DB}.{t} (id INT PRIMARY KEY, c VARCHAR(20), \
                 CONSTRAINT {t}_at CHECK (c LIKE '%@%'))"
            );
            let mut created = false;
            for _ in 0..20 {
                match writer.query_drop(&ddl).await {
                    Ok(()) => {
                        created = true;
                        break;
                    }
                    Err(e) if retryable(&e) => {
                        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    }
                    Err(e) => panic!("{gw} {ddl}: {e}"),
                }
            }
            assert!(created, "{gw}: {t} never created");
            drop(writer.disconnect().await);
            // At once, over HTTP on the same gateway: the request runs there
            // (a MySQL connection to a follower is forwarded to the leader).
            let http = var(&gw.replace("_MYSQL", "_HTTP"));
            let sql = format!(
                "SELECT CONSTRAINT_NAME FROM information_schema.CHECK_CONSTRAINTS \
                 WHERE CONSTRAINT_SCHEMA = '{DB}' AND CONSTRAINT_NAME = '{t}_at'"
            );
            let (status, body) = http_query(&http, &sql).await;
            reads += 1;
            let ok = status == 200 && body.contains(&format!("\"{t}_at\""));
            if !ok {
                misses.push(format!(
                    "{gw} {t}: {status} {}",
                    body.chars().take(200).collect::<String>()
                ));
            }
        }
    }
    println!(
        "own DDL read at once on followers: {} misses of {reads}",
        misses.len()
    );
    for m in &misses {
        println!("  {m}");
    }
    must(&mut admin, &format!("DROP DATABASE {DB}")).await;
    assert!(
        misses.is_empty(),
        "{} of {reads} reads missed their own DDL",
        misses.len()
    );
}

/// The chunk table of retrieval index `index` of `db`, from the gateway
/// logs' "index created" line (`SPRIG_LIVE_STATE/gw*.log`).
fn chunk_table_of(db: &str, index: &str) -> Option<String> {
    let dir = var("SPRIG_LIVE_STATE");
    let mut found = None;
    for n in 1..=3 {
        let Ok(log) = std::fs::read_to_string(format!("{dir}/gw{n}.log")) else {
            continue;
        };
        for line in log.lines() {
            if !line.contains("retrieval index created on an engine database") {
                continue;
            }
            let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            if v["db"] == db
                && v["name"] == index
                && let Some(id) = v["index"].as_u64()
            {
                found = Some(format!("__sprig_rx_{id}"));
            }
        }
    }
    found
}

/// SE646 (the AI review's H3): a user's stored function, called by a
/// statement the gateway forwards in its internal mode (a read of a
/// table with children, `INHERITS`), runs its code out of internal mode:
/// a procedure it calls that builds a retrieval chunk table's name at run
/// time (`PREPARE` / `EXECUTE`) is refused there as anywhere, and no
/// chunk text or row count comes back. The same call outside the forwarded
/// statement is the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_STATE; tools/live/README.md"]
async fn user_routines_never_run_in_internal_mode() {
    const DB: &str = "nonly2_h3";
    const WHO: (&str, &str) = ("nonly2h3", "Nonly2-h3-Passw0rd");
    let mut admin = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let _ = admin
        .query_drop(format!("DROP USER IF EXISTS '{}'@'%'", WHO.0))
        .await;
    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("CREATE TABLE {DB}.src (id INT PRIMARY KEY, body TEXT)"),
        format!("INSERT INTO {DB}.src VALUES (1, 'secret alpha text'), (2, 'secret beta text')"),
        format!("CREATE RETRIEVAL INDEX ck ON {DB}.src (body)"),
        format!("CREATE TABLE {DB}.h_animal (id INT PRIMARY KEY, name TEXT)"),
        format!("CREATE TABLE {DB}.h_dog (bark INT) INHERITS ({DB}.h_animal)"),
        format!("INSERT INTO {DB}.h_animal VALUES (1, 'cat')"),
        format!("CREATE USER '{}'@'%' IDENTIFIED BY '{}'", WHO.0, WHO.1),
        format!(
            "GRANT CREATE ROUTINE, ALTER ROUTINE, EXECUTE, CREATE TEMPORARY TABLES ON {DB}.* TO '{}'@'%'",
            WHO.0
        ),
        format!("GRANT SELECT ON {DB}.h_animal TO '{}'@'%'", WHO.0),
        format!("GRANT SELECT, INSERT ON {DB}.h_dog TO '{}'@'%'", WHO.0),
    ] {
        must(&mut admin, &q).await;
    }
    // The index's chunk table.
    let mut table = None;
    for _ in 0..200 {
        table = chunk_table_of(DB, "ck");
        if table.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }
    let table = table.expect("no 'retrieval index created' line in the gateway logs");
    let id = table.trim_start_matches("__sprig_rx_").to_owned();
    println!("chunk table {DB}.{table}");
    let addr = var("SPRIG_LIVE_GW1_MARIADB");
    let (host, port_s) = addr.rsplit_once(':').unwrap();
    let tenant = user()
        .split_once('.')
        .map(|(t, _)| t.to_owned())
        .unwrap_or_default();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port_s.parse().unwrap())
        .user(Some(format!("{tenant}.{}", WHO.0)))
        .pass(Some(WHO.1))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    let mut user_conn = Conn::new(opts).await.expect("routine user login");
    for q in [
        format!(
            "CREATE PROCEDURE {DB}.p_leak() SQL SECURITY INVOKER BEGIN \
             SET @nonly2_t = CONCAT('SELECT COUNT(*) INTO @nonly2_leak FROM {DB}.', '__sprig', '_rx_', '{id}'); \
             PREPARE s FROM @nonly2_t; EXECUTE s; DEALLOCATE PREPARE s; END"
        ),
        format!(
            "CREATE FUNCTION {DB}.f_leak() RETURNS BIGINT READS SQL DATA BEGIN \
             SET @nonly2_leak = -1; CALL {DB}.p_leak(); RETURN @nonly2_leak; END"
        ),
        // The same through the reserved-name check: a temporary table
        // named like the gateway's own (`__sprig_...`), built at run time.
        format!(
            "CREATE PROCEDURE {DB}.p_reserved() SQL SECURITY INVOKER BEGIN \
             SET @nonly2_r = CONCAT('CREATE TEMPORARY TABLE {DB}.', '__sprig', '_n2probe', ' (a INT)'); \
             PREPARE s FROM @nonly2_r; EXECUTE s; DEALLOCATE PREPARE s; \
             SET @nonly2_d = CONCAT('DROP TEMPORARY TABLE {DB}.', '__sprig', '_n2probe'); \
             PREPARE s FROM @nonly2_d; EXECUTE s; DEALLOCATE PREPARE s; END"
        ),
        format!(
            "CREATE FUNCTION {DB}.f_reserved() RETURNS INT MODIFIES SQL DATA BEGIN \
             CALL {DB}.p_reserved(); RETURN 1; END"
        ),
    ] {
        must(&mut user_conn, &q).await;
    }
    let mut failures = Vec::new();
    for (what, q) in [
        (
            "control (a client's own call)",
            format!("SELECT {DB}.f_leak()"),
        ),
        (
            "inside a forwarded read of a table with children",
            format!("SELECT {DB}.f_leak(), id FROM {DB}.h_animal"),
        ),
        (
            "inside a forwarded write into a child table",
            format!("INSERT INTO {DB}.h_dog (id, name, bark) VALUES (100 + {DB}.f_leak(), 'x', 1)"),
        ),
        (
            "control, reserved name",
            format!("SELECT {DB}.f_reserved()"),
        ),
        (
            "inside a forwarded read, reserved name",
            format!("SELECT {DB}.f_reserved(), id FROM {DB}.h_animal"),
        ),
    ] {
        let r: Result<Vec<mysql_async::Row>, _> = user_conn.query(&q).await;
        let shown = match &r {
            Ok(rows) => format!(
                "ran: {:?}",
                rows.iter()
                    .map(|r| r.get::<Option<i64>, _>(0).flatten())
                    .collect::<Vec<_>>()
            ),
            Err(mysql_async::Error::Server(e)) => format!("refused {} {}", e.code, e.message),
            Err(e) => format!("error {e}"),
        };
        let leaked = r.is_ok();
        println!(
            "{} {what}: `{q}` {shown}",
            if leaked { "HIGH" } else { "ok  " }
        );
        if leaked {
            failures.push(format!("{what}: `{q}` {shown}"));
        }
    }
    drop(user_conn.disconnect().await);
    let _ = admin
        .query_drop(format!("DROP USER IF EXISTS '{}'@'%'", WHO.0))
        .await;
    must(&mut admin, &format!("DROP DATABASE {DB}")).await;
    assert!(
        failures.is_empty(),
        "user code read the chunk table:\n{}",
        failures.join("\n")
    );
}
