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
/// The rest (privileges, roles, variables and status, MySQL's
/// `*_EXTENSIONS` and `VIEW_*_USAGE`) are listed in SE602 with why.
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
