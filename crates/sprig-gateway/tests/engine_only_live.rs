//! An engine-only tenant (placed without a MariaDB cluster) through a live
//! gateway: what such a tenant used to be refused, or what used to reach
//! for MariaDB.
//!
//! - MongoDB `sprigCall` on a database stored on the engine runs the logic
//!   function (it answered 39662).
//! - SQL's `DROP DATABASE` drops the database's MongoDB collections: one
//!   created again under the name starts empty.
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

/// SQL's `DROP DATABASE` drops the database's MongoDB collections with
/// their indexes: the document store keys them by the database's name, and
/// a database created again under it held the old documents (SE1256).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MONGO, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn drop_database_drops_its_mongo_collections() {
    use mongodb::bson::{Document, doc};
    const DB: &str = "nonly_dropcoll";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    let client = mongodb::Client::with_uri_str(mongo_url()).await.unwrap();
    let mdb = client.database(DB);
    let people = mdb.collection::<Document>("people");
    people
        .insert_many([
            doc! {"_id": 1, "name": "Asha"},
            doc! {"_id": 2, "name": "Ben"},
        ])
        .await
        .unwrap();
    mdb.run_command(doc! {"createIndexes": "people", "indexes": [{"key": {"name": 1}, "name": "by_name", "unique": true}]})
        .await
        .unwrap();
    assert_eq!(people.count_documents(doc! {}).await.unwrap(), 2);
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    // Nothing of the old database: no collection, no document, no index.
    let names = mdb.list_collection_names().await.unwrap();
    println!("collections after DROP and CREATE DATABASE: {names:?}");
    assert!(names.is_empty(), "{names:?}");
    assert_eq!(people.count_documents(doc! {}).await.unwrap(), 0);
    // The same _id and the formerly unique name insert again; the index
    // came back only with the collection's own `_id_`.
    people
        .insert_many([
            doc! {"_id": 1, "name": "Asha"},
            doc! {"_id": 3, "name": "Asha"},
        ])
        .await
        .expect("no old document or unique index left");
    let idx = mdb
        .run_command(doc! {"listIndexes": "people"})
        .await
        .unwrap();
    let first = idx
        .get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .clone();
    println!("indexes after: {first:?}");
    assert_eq!(first.len(), 1, "only _id_: {first:?}");
    // SQL reads the new collection only.
    let n: Option<u64> = c
        .query_first(format!("SELECT COUNT(*) FROM {DB}.people"))
        .await
        .unwrap();
    assert_eq!(n, Some(2));
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

/// A stream created after another was dropped takes appends, and so does
/// one of a dropped name in a database created again (SE1257: dropped
/// markers outlived their tenant's unit and refused a reused id with
/// "the stream was dropped").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn streams_take_appends_after_others_were_dropped() {
    const DB: &str = "nonly_streams";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let ins =
        |s: &str| format!("INSERT INTO {DB}.{s} (`key`, `value`) VALUES ('k', '{{\"n\": 1}}')");
    let count = |s: &str| format!("SELECT COUNT(*) FROM {DB}.{s}");
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("CREATE STREAM {DB}.a PARTITIONS 2")).await;
    must(&mut c, &ins("a")).await;
    must(&mut c, &format!("DROP STREAM {DB}.a")).await;
    must(&mut c, &format!("CREATE STREAM {DB}.b PARTITIONS 2")).await;
    must(&mut c, &ins("b")).await;
    let n: Option<u64> = c.query_first(count("b")).await.unwrap();
    assert_eq!(n, Some(1));
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("CREATE STREAM {DB}.a PARTITIONS 2")).await;
    must(&mut c, &ins("a")).await;
    let n: Option<u64> = c.query_first(count("a")).await.unwrap();
    assert_eq!(n, Some(1), "only the new stream's record");
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

/// `ALTER TABLE t <changes>, RENAME TO u` runs both, as MySQL and MariaDB
/// do; a rename it can't make changes nothing (SE1261: it was refused with
/// 39960).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn alter_table_with_changes_and_a_rename() {
    const DB: &str = "nonly_altren";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("USE {DB}")).await;
    must(&mut c, "CREATE TABLE t (id INT PRIMARY KEY, v INT)").await;
    must(&mut c, "INSERT INTO t VALUES (1, 10), (2, 20)").await;
    must(
        &mut c,
        "ALTER TABLE t ADD COLUMN z INT DEFAULT 7, RENAME TO t2",
    )
    .await;
    let rows: Vec<(i64, i64, i64)> = c
        .query("SELECT id, v, z FROM t2 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10, 7), (2, 20, 7)]);
    let e = c
        .query_drop("SELECT * FROM t")
        .await
        .expect_err("t is renamed");
    assert!(e.to_string().contains("1146"), "{e}");
    // The rename first, then other changes; and AS.
    must(&mut c, "ALTER TABLE t2 RENAME AS t3, DROP COLUMN z").await;
    let cols: Vec<String> = c
        .query(format!(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{DB}' AND TABLE_NAME = 't3' ORDER BY ORDINAL_POSITION"
        ))
        .await
        .unwrap();
    assert_eq!(cols, vec!["id".to_owned(), "v".to_owned()]);
    // A name that is taken: 1050, and the table keeps its definition.
    must(&mut c, "CREATE TABLE taken (a INT)").await;
    let e = c
        .query_drop("ALTER TABLE t3 ADD COLUMN w INT, RENAME TO taken")
        .await
        .expect_err("the name is taken");
    assert!(e.to_string().contains("1050"), "{e}");
    let n: Option<u64> = c
        .query_first(format!(
            "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{DB}' AND TABLE_NAME = 't3' AND COLUMN_NAME = 'w'"
        ))
        .await
        .unwrap();
    assert_eq!(n, Some(0));
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

/// A long answer goes to the client as the plan finds it (SE1259): a
/// CROSS JOIN of a million rows reads to its end through the text protocol
/// on a gateway whose engine has 64 MB (`SPRIGDB_ENGINE_MB=64` for the
/// stack), where collecting it first was refused with 39003.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, a stack started with SPRIGDB_ENGINE_MB=64; tools/live/README.md"]
async fn a_long_answer_streams_to_the_client() {
    const DB: &str = "nonly_stream_answer";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut c,
        &format!("CREATE TABLE {DB}.big (id INT PRIMARY KEY, note VARCHAR(100) NOT NULL)"),
    )
    .await;
    for b in 0..10 {
        let vals: Vec<String> = (0..100)
            .map(|i| format!("({}, REPEAT('x', 60))", b * 100 + i))
            .collect();
        must(
            &mut c,
            &format!("INSERT INTO {DB}.big VALUES {}", vals.join(", ")),
        )
        .await;
    }
    let started = std::time::Instant::now();
    let mut r = c
        .query_iter(format!(
            "SELECT a.id, b.note FROM {DB}.big a CROSS JOIN {DB}.big b"
        ))
        .await
        .expect("the statement starts");
    let mut n = 0u64;
    while let Some(row) = r.next().await.expect("the rows read to the end") {
        let _ = row;
        n += 1;
    }
    drop(r);
    println!("{n} rows in {:?}", started.elapsed());
    assert_eq!(n, 1_000_000);
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

/// A long prepared (binary-protocol) answer streams too (SE1372): the same
/// million-row CROSS JOIN through `COM_STMT_EXECUTE` on a gateway whose
/// engine has 64 MB (`SPRIGDB_ENGINE_MB=64`), where collecting it first was
/// refused with 39003.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, a stack started with SPRIGDB_ENGINE_MB=64; tools/live/README.md"]
async fn a_long_prepared_answer_streams_to_the_client() {
    const DB: &str = "nonly_stream_prepared";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut c,
        &format!("CREATE TABLE {DB}.big (id INT PRIMARY KEY, note VARCHAR(100) NOT NULL)"),
    )
    .await;
    for b in 0..10 {
        let vals: Vec<String> = (0..100)
            .map(|i| format!("({}, REPEAT('x', 60))", b * 100 + i))
            .collect();
        must(
            &mut c,
            &format!("INSERT INTO {DB}.big VALUES {}", vals.join(", ")),
        )
        .await;
    }
    let started = std::time::Instant::now();
    let mut r = c
        .exec_iter(
            format!("SELECT a.id, b.note FROM {DB}.big a CROSS JOIN {DB}.big b WHERE a.id >= ?"),
            (0,),
        )
        .await
        .expect("the statement starts");
    let mut n = 0u64;
    let mut ids = 0u64;
    while let Some(row) = r.next().await.expect("the rows read to the end") {
        let id: u32 = row.get(0).expect("an id");
        ids += u64::from(id);
        n += 1;
    }
    drop(r);
    println!("{n} prepared rows in {:?}", started.elapsed());
    assert_eq!(n, 1_000_000);
    // Each id appears once per row of b: 1000 * (0 + ... + 999).
    assert_eq!(ids, 1000 * 999 * 1000 / 2);
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}

/// Reserved words that call a function without parentheses
/// (`CURRENT_USER`, `UTC_DATE`, `UTC_TIME`, `UTC_TIMESTAMP`) in a view and a
/// table's query, as MySQL and MariaDB take them (SE1260: 1054 "Unknown
/// column").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn functions_without_parentheses_in_views_and_queries() {
    const DB: &str = "nonly_niladic";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("CREATE TABLE {DB}.t (a INT PRIMARY KEY)")).await;
    must(&mut c, &format!("INSERT INTO {DB}.t VALUES (1)")).await;
    must(
        &mut c,
        &format!(
            "CREATE VIEW {DB}.v AS SELECT CURRENT_USER AS cu, UTC_DATE AS d, UTC_TIME AS tm, \
             UTC_TIMESTAMP AS ts, CURRENT_USER() AS cu2"
        ),
    )
    .await;
    let row: Option<(String, String, String, String, String)> = c
        .query_first(format!(
            "SELECT cu, CAST(d AS CHAR), CAST(tm AS CHAR), CAST(ts AS CHAR), cu2 FROM {DB}.v"
        ))
        .await
        .unwrap();
    let (cu, d, tm, ts, cu2) = row.unwrap();
    println!("view: {cu} {d} {tm} {ts} {cu2}");
    assert_eq!(cu, cu2);
    assert!(ts.starts_with(&d), "{d} {ts}");
    assert_eq!(tm.len(), 8, "{tm}");
    let n: Option<u64> = c
        .query_first(format!(
            "SELECT COUNT(*) FROM {DB}.t WHERE UTC_DATE = UTC_DATE() AND CURRENT_USER = CURRENT_USER()"
        ))
        .await
        .unwrap();
    assert_eq!(n, Some(1));
    // A quoted name is a column, as before.
    let e = c
        .query_drop(format!("SELECT `UTC_DATE` FROM {DB}.t"))
        .await
        .expect_err("a quoted name is a column");
    assert!(e.to_string().contains("1054"), "{e}");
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
    // SESSION_VARIABLES, GLOBAL_VARIABLES and SESSION_STATUS: MySQL 8.4 has
    // them in performance_schema only, so 3306 answers 1109 (checked below,
    // SE2094).
    ("SESSION_VARIABLES", 'm'),
    ("GLOBAL_VARIABLES", 'm'),
    ("SYSTEM_VARIABLES", 'm'),
    ("SESSION_STATUS", 'm'),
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
    // MySQL 8.4 removed these from information_schema (SE2094).
    for t in ["GLOBAL_VARIABLES", "SESSION_VARIABLES", "SESSION_STATUS"] {
        let r = y
            .query_drop(format!("SELECT * FROM information_schema.{t}"))
            .await;
        check(
            matches!(&r, Err(mysql_async::Error::Server(e)) if e.code == 1109),
            format!("y {t} is MySQL's 1109: {r:?}"),
        );
    }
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

/// Logs in to gw1 again, for up to `secs` (after a restart). Each try is
/// bounded too: a gateway that accepts a connection and never answers
/// fails the test instead of holding it.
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
        let tried = tokio::time::timeout(std::time::Duration::from_secs(10), Conn::new(o))
            .await
            .unwrap_or_else(|_| {
                Err(mysql_async::Error::Other(
                    "the login got no answer in 10 s".into(),
                ))
            });
        match tried {
            Ok(c) => return c,
            Err(_) if t.elapsed().as_secs() < secs => {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            Err(e) => panic!("no login after {secs} s: {e}"),
        }
    }
}

/// Runs a test's body for at most `secs`, so a step that waits without end
/// fails the test with `what` and the last step it reached, instead of
/// holding the whole run until its outer timeout.
async fn bounded<F: std::future::Future<Output = ()>>(
    secs: u64,
    what: &str,
    step: &std::sync::Arc<std::sync::Mutex<&'static str>>,
    body: F,
) {
    if tokio::time::timeout(std::time::Duration::from_secs(secs), body)
        .await
        .is_err()
    {
        let at = *step
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        panic!("{what}: not done after {secs} s; last step: {at}");
    }
}

/// Whether `c`'s connection still answers (a planned move of the tenant's
/// leadership closes forwarded sessions, SE1840).
async fn alive(c: &mut Conn) -> bool {
    matches!(
        tokio::time::timeout(std::time::Duration::from_secs(5), c.ping()).await,
        Ok(Ok(()))
    )
}

/// After a `kill -9` under writes and a restart, a table's full-text and
/// vector indexes answer within seconds and the node's change log starts
/// (SE935, SE936). Before: `MATCH` answered 39826 and the vector path read
/// every row for ~280 s (until the unit's next write: a new leader's first
/// entry has no payload, and readers waited for the index to pass it), and
/// the change log logged "change log not started ... no longer holds entry
/// 1" (the trim at open landed between its check of the log's first index
/// and its read).
///
/// With units placed per tenant (the default, SE1619) the tenant's unit is
/// led by its home, and a home that restarts asks for the leadership back
/// about 10 s later, closing sessions forwarded to the interim leader
/// (SE1840). The test starts and ends with settled leaderships
/// ([`settle_leaders`]), reconnects a session such a move closed, and is
/// bounded: before SE1620 its writer retried a closed session in a loop
/// that never yielded, which starved the test's runtime and held the run
/// until its 30-minute timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_STATE, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD and a stack this test may kill -9 (tools/live/stack.sh); tools/live/README.md"]
async fn kill9_restart_keeps_indexes_and_change_log() {
    settle_leaders("before kill9_restart_keeps_indexes_and_change_log").await;
    let step = std::sync::Arc::new(std::sync::Mutex::new("start"));
    bounded(
        300,
        "kill9_restart_keeps_indexes_and_change_log",
        &step,
        kill9_restart_body(std::sync::Arc::clone(&step)),
    )
    .await;
}

async fn kill9_restart_body(progress: std::sync::Arc<std::sync::Mutex<&'static str>>) {
    const DB: &str = "nonly_restart";
    const ROWS: u64 = 2000;
    let at = |s: &'static str| {
        *progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = s;
    };
    at("setup");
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
    at("full text before the kill");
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
    // Writes go on while gw1 is killed. A failed write waits a little: a
    // session closed under it fails every later statement at once, without
    // any I/O, and a loop of those never yields its thread.
    at("writes before the kill");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let stop = std::sync::Arc::clone(&stop);
        tokio::spawn(async move {
            let mut w = connect("SPRIG_LIVE_GW1_MYSQL").await;
            let _ = w.query_drop(format!("USE {DB}")).await;
            let mut i = 100_000u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let wrote = w
                    .query_drop(format!(
                        "INSERT INTO docs VALUES ({i}, 'w{} common words', VEC_FromText('[0.3, 0.6, 1, 0.5]'))",
                        i % 50
                    ))
                    .await;
                i += 1;
                if wrote.is_err() {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        })
    };
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let log = std::path::PathBuf::from(var("SPRIG_LIVE_STATE")).join("gw1.log");
    let mark = std::fs::metadata(&log).map_or(0, |m| m.len());
    at("kill");
    stack(&["kill", "gw1"]).unwrap();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    tokio::time::timeout(std::time::Duration::from_secs(30), writer)
        .await
        .expect("the writer didn't stop within 30 s of the kill")
        .unwrap();
    drop(c);
    let t0 = std::time::Instant::now();
    at("restart");
    stack(&["start", "gw1"]).unwrap();
    let started = t0.elapsed();
    let mut c = reconnect(60).await;
    must(&mut c, &format!("USE {DB}")).await;
    let ready = t0.elapsed();
    // A session the tenant's leadership moving closed (the restarted home
    // takes it back, SE1619) logs in again, as a client would.
    let again = |e: &mysql_async::Error| !matches!(e, mysql_async::Error::Server(_));
    // Full text: the first answer that isn't an error.
    at("full text after the restart");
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
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                if again(&e) && !alive(&mut c).await {
                    c = reconnect(30).await;
                    must(&mut c, &format!("USE {DB}")).await;
                }
            }
        }
    };
    // Vector: the first EXPLAIN that doesn't read every row.
    at("vector index after the restart");
    let vec_at = loop {
        let rows: Vec<mysql_async::Row> = match c.query(vq).await {
            Ok(r) => r,
            Err(err) if again(&err) && t0.elapsed().as_secs() < 120 => {
                println!("vector path after the restart: {err}; logging in again");
                c = reconnect(30).await;
                must(&mut c, &format!("USE {DB}")).await;
                continue;
            }
            Err(err) => panic!("{vq}: {err}"),
        };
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
    at("settling after the restart");
    settle_leaders("after kill9_restart_keeps_indexes_and_change_log").await;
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

/// `units` report of gateway `n` (`SPRIG_LIVE_GW<n>_HTTP`): each unit's
/// leader as that gateway knows it, and the gateway's own Raft node id.
async fn units_of(n: u32) -> (Option<u64>, std::collections::HashMap<u64, Option<u64>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = var(&format!("SPRIG_LIVE_GW{n}_HTTP"));
    let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
    s.write_all(format!("GET /admin/v1/engine/units HTTP/1.0\r\nHost: {addr}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut b = Vec::new();
    s.read_to_end(&mut b).await.unwrap();
    let text = String::from_utf8_lossy(&b);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("{}");
    let v: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
    let units = v["units"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|u| Some((u["unit"].as_u64()?, u["leader"].as_u64())))
                .collect()
        })
        .unwrap_or_default();
    (v["node"].as_u64(), units)
}

/// Waits until every tenant unit and shard unit with a home is led where
/// its gateways say it should be (`preferred` in each gateway's units
/// report), for up to 60 s, else fails naming the units that aren't.
///
/// With units placed per tenant (the default since SE1619) a unit is led by
/// its descriptor's home, and a home that restarts asks for the leadership
/// back about 10 s after its start, closing the sessions forwarded to the
/// interim leader (SE1840). A test that kills and restarts a gateway calls
/// this before and after, so neither it nor the next test meets a move of
/// the leadership it didn't cause. With placement off no unit has a home:
/// nothing to wait for (partition groups, bit 62 of the unit id, spread
/// their leaders either way and are left out).
async fn settle_leaders(when: &str) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let t = std::time::Instant::now();
    let limit = std::time::Duration::from_secs(60);
    loop {
        let mut unsettled = Vec::new();
        for n in 1..=3u32 {
            let Some(addr) = std::env::var(format!("SPRIG_LIVE_GW{n}_HTTP"))
                .ok()
                .filter(|a| !a.is_empty())
            else {
                continue;
            };
            let report = async {
                let mut s = tokio::net::TcpStream::connect(&addr).await.ok()?;
                s.write_all(
                    format!("GET /admin/v1/engine/units HTTP/1.0\r\nHost: {addr}\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .ok()?;
                let mut b = Vec::new();
                s.read_to_end(&mut b).await.ok()?;
                let text = String::from_utf8_lossy(&b).into_owned();
                serde_json::from_str::<serde_json::Value>(text.split("\r\n\r\n").nth(1)?).ok()
            };
            let Ok(Some(v)) = tokio::time::timeout(std::time::Duration::from_secs(5), report).await
            else {
                unsettled.push(format!("gw{n}: no units report"));
                continue;
            };
            for u in v["units"].as_array().into_iter().flatten() {
                let (Some(unit), Some(home)) = (u["unit"].as_u64(), u["home"].as_u64()) else {
                    continue;
                };
                if unit & (1 << 62) != 0 {
                    continue;
                }
                let (leader, preferred) = (u["leader"].as_u64(), u["preferred"].as_u64());
                if leader.is_none() || preferred.is_some_and(|p| Some(p) != leader) {
                    unsettled.push(format!(
                        "gw{n}: unit {unit} home {home} preferred {preferred:?} leader {leader:?}"
                    ));
                }
            }
        }
        if unsettled.is_empty() {
            if t.elapsed() >= std::time::Duration::from_secs(1) {
                println!("{when}: leaderships settled after {:?}", t.elapsed());
            }
            return;
        }
        assert!(
            t.elapsed() < limit,
            "{when}: leaderships not settled after {limit:?}: {unsettled:#?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// Runs `qs` in order, retrying all of them on 39110 for up to 15 s:
/// (ok, attempts, last error).
async fn xt_attempt(c: &mut Conn, qs: &[String]) -> (bool, u32, String) {
    let t = std::time::Instant::now();
    let mut n = 0;
    loop {
        n += 1;
        let mut last = String::new();
        let mut ok = true;
        for q in qs {
            if let Err(e) = c.query_drop(q).await {
                last = e.to_string();
                ok = false;
                let _ = c.query_drop("ROLLBACK").await;
                break;
            }
        }
        if ok {
            return (true, n, String::new());
        }
        if !last.contains("39110") || t.elapsed() > std::time::Duration::from_secs(15) {
            return (false, n, last);
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// SE939 (reproduction): on 3 gateways, the parent tenant's session writes
/// into members' units that another gateway may lead: `INSERT ... FOR
/// TENANT` outside and inside a transaction, and a targeted queue publish.
/// Each is retried on 39110 for up to 15 s (what a driver's retry would
/// do). A write refused for as long as its member's leader sits elsewhere
/// is the bug.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a 3-gateway stack (SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1..3_HTTP, SPRIG_LIVE_ADMIN, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD); tools/live/README.md"]
async fn cross_tenant_writes_reach_members_led_elsewhere() {
    const DB: &str = "nonly_xt";
    let parent = var("SPRIG_LIVE_TENANT");
    let members: Vec<String> = (0..6).map(|i| format!("{parent}x{i}")).collect();
    for m in &members {
        let _ = sprigctl(&["tenant", "create", m, "--under", &parent, "--yes"]);
    }
    let ids: Vec<u64> = members.iter().map(|m| tenant_id(m)).collect();
    let mut conn = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    for q in [
        format!("CREATE DATABASE {DB}"),
        format!("CREATE STREAM {DB}.ev FOR EACH TENANT PARTITIONS 1"),
        format!("CREATE EXCHANGE {DB}.jobs TYPE topic FOR EACH TENANT"),
        format!("CREATE QUEUE {DB}.inbox FOR EACH TENANT"),
        format!("BIND QUEUE {DB}.inbox TO EXCHANGE {DB}.jobs KEY 'k.#' FOR EACH TENANT"),
    ] {
        must(&mut conn, &q).await;
    }
    let mut bad = Vec::new();
    // Writes that succeeded only after a 39110 (SE981's bar: none once the
    // groups' leaders are known).
    let mut retried: Vec<String> = Vec::new();
    for (m, id) in members.iter().zip(&ids) {
        let outside = vec![format!(
            "INSERT INTO {DB}.ev FOR TENANT {m} (key, value) VALUES ('k', 'outside')"
        )];
        let inside = vec![
            "BEGIN".to_owned(),
            format!("INSERT INTO {DB}.ev FOR TENANT {m} (key, value) VALUES ('k', 'inside')"),
            "COMMIT".to_owned(),
        ];
        let queue = vec![format!(
            "CALL sprig.mq_publish('jobs', '@{m}:k.a', 'q', '{{}}', 0, '{DB}')"
        )];
        let mut leaders = Vec::new();
        for n in 1..=3 {
            let (node, units) = units_of(n).await;
            leaders.push(format!(
                "gw{n}(node {node:?}) sees leader {:?}",
                units.get(id).copied().flatten()
            ));
        }
        for (what, qs) in [
            ("outside", &outside),
            ("inside", &inside),
            ("queue", &queue),
        ] {
            let (ok, n, last) = xt_attempt(&mut conn, qs).await;
            println!(
                "XT {m} ({id}) {what}: ok {ok} after {n} attempts {last}; {}",
                leaders.join(", ")
            );
            if !ok {
                bad.push(format!("{m} {what}: {last}"));
            } else if n > 1 {
                retried.push(format!("{m} {what}: {n} attempts"));
            }
        }
    }
    // The parent's own stream: 6 partitions spread over the groups, keyed
    // (each key to its partition) and keyless, outside and inside a
    // transaction.
    must(&mut conn, &format!("CREATE STREAM {DB}.own PARTITIONS 6")).await;
    for k in 0..12 {
        for (what, qs) in [
            (
                "own keyed outside",
                vec![format!(
                    "INSERT INTO {DB}.own (key, value) VALUES ('k{k}', 'v')"
                )],
            ),
            (
                "own keyed inside",
                vec![
                    "BEGIN".to_owned(),
                    format!("INSERT INTO {DB}.own (key, value) VALUES ('k{k}', 'v')"),
                    "COMMIT".to_owned(),
                ],
            ),
            (
                "own keyless outside",
                vec![format!("INSERT INTO {DB}.own (value) VALUES ('v{k}')")],
            ),
            (
                "own keyless inside",
                vec![
                    "BEGIN".to_owned(),
                    format!("INSERT INTO {DB}.own (value) VALUES ('w{k}')"),
                    "COMMIT".to_owned(),
                ],
            ),
        ] {
            let (ok, n, last) = xt_attempt(&mut conn, &qs).await;
            println!("XT own k{k} {what}: ok {ok} after {n} attempts {last}");
            if !ok {
                bad.push(format!("own k{k} {what}: {last}"));
            } else if n > 1 {
                retried.push(format!("own k{k} {what}: {n} attempts"));
            }
        }
    }
    // Rolled back: never lands, in a member's instance or the own stream
    // (the outbox's rows go with the transaction, SE982).
    for m in &members {
        let qs = vec![
            "BEGIN".to_owned(),
            format!("INSERT INTO {DB}.ev FOR TENANT {m} (key, value) VALUES ('k', 'rolledback')"),
            "ROLLBACK".to_owned(),
        ];
        let (ok, _, last) = xt_attempt(&mut conn, &qs).await;
        if !ok {
            bad.push(format!("{m} rollback: {last}"));
        }
    }
    for k in 0..6 {
        let qs = vec![
            "BEGIN".to_owned(),
            format!("INSERT INTO {DB}.own (key, value) VALUES ('k{k}', 'rolledback')"),
            "ROLLBACK".to_owned(),
        ];
        let (ok, _, last) = xt_attempt(&mut conn, &qs).await;
        if !ok {
            bad.push(format!("own k{k} rollback: {last}"));
        }
    }
    // A broadcast reaches every member's instance (read back by fan-in).
    let _ = conn.query_drop("GRANT SPRIG_FAN_IN ON *.* TO app").await;
    let (ok, n, last) = xt_attempt(
        &mut conn,
        &[format!(
            "INSERT INTO {DB}.ev FOR ALL TENANTS (key, value) VALUES ('b', 'broadcast')"
        )],
    )
    .await;
    println!("XT broadcast: ok {ok} after {n} attempts {last}");
    if ok {
        let t = std::time::Instant::now();
        let q = format!(
            "SELECT tenant, COUNT(*) FROM {DB}.ev FAN IN WHERE CAST(value AS CHAR) = 'broadcast' GROUP BY tenant"
        );
        let mut got = 0;
        while t.elapsed() < std::time::Duration::from_secs(30) {
            let rows: Vec<(String, u64)> = conn.query(q.as_str()).await.unwrap_or_default();
            got = rows.len();
            if got >= members.len() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        println!(
            "XT broadcast delivered to {got} of {} members in {:?}",
            members.len(),
            t.elapsed()
        );
        if got < members.len() {
            bad.push(format!(
                "broadcast reached {got} of {} members",
                members.len()
            ));
        }
    } else {
        bad.push(format!("broadcast: {last}"));
    }
    // Every committed write once, none rolled back (after the outbox's
    // forwards, which the broadcast's wait covered).
    let fanned: Vec<(String, String, u64)> = conn
        .query(format!(
            "SELECT tenant, CAST(value AS CHAR), COUNT(*) FROM {DB}.ev FAN IN \
             GROUP BY tenant, CAST(value AS CHAR)"
        ))
        .await
        .unwrap_or_default();
    let own: Vec<(String, u64)> = conn
        .query(format!(
            "SELECT CAST(value AS CHAR), COUNT(*) FROM {DB}.own GROUP BY CAST(value AS CHAR)"
        ))
        .await
        .unwrap_or_default();
    for (t, v, n) in &fanned {
        if v == "rolledback" || (v != "broadcast" && *n != 1) {
            bad.push(format!("{t}: '{v}' read {n} times"));
        }
    }
    for (v, n) in &own {
        let want = if v == "v" { 24 } else { 1 };
        if v == "rolledback" || *n != want {
            bad.push(format!("own stream: '{v}' read {n} times (want {want})"));
        }
    }
    println!(
        "XT read back: {} (member, value) pairs by fan-in, {} distinct values in the own stream",
        fanned.len(),
        own.len()
    );
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.own IMMEDIATE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP EXCHANGE {DB}.jobs IMMEDIATE CASCADE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP QUEUE {DB}.inbox IMMEDIATE CASCADE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"))
        .await;
    let _ = conn.query_drop(format!("DROP DATABASE {DB}")).await;
    println!("XT retried after a 39110: {} {retried:?}", retried.len());
    assert!(bad.is_empty(), "{bad:#?}");
}

/// SQL publishes into partitions whose groups other gateways lead keep
/// order and land once through a `kill -9` of one of them (SE981, SE982):
/// a keyed loop from gw1, outside and inside transactions, over 6
/// partitions; gw2 is killed a third of the way and started again at two
/// thirds. Every acknowledged record is read back exactly once, in its
/// key's order; a statement that failed is there at most once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a 3-gateway stack this test may kill -9 (tools/live/stack.sh up 3); tools/live/README.md"]
async fn routed_stream_publishes_keep_order_and_land_once_through_a_kill() {
    const DB: &str = "nonly_ord";
    const N: u32 = 300;
    settle_leaders("before routed_stream_publishes_keep_order_and_land_once_through_a_kill").await;
    let mut conn = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ord IMMEDIATE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut conn, &format!("CREATE DATABASE {DB}")).await;
    must(&mut conn, &format!("CREATE STREAM {DB}.ord PARTITIONS 6")).await;
    let mut acked: Vec<(String, u32)> = Vec::new();
    let mut failed: Vec<(String, u32, String)> = Vec::new();
    for i in 0..N {
        if i == N / 3 {
            stack(&["kill", "gw2"]).unwrap();
        }
        if i == 2 * N / 3 {
            stack(&["start", "gw2"]).unwrap();
        }
        let key = format!("k{}", i % 6);
        let ins = format!("INSERT INTO {DB}.ord (key, value) VALUES ('{key}', '{i}')");
        let r = if i % 3 == 2 {
            async {
                conn.query_drop("BEGIN").await?;
                conn.query_drop(&ins).await?;
                conn.query_drop("COMMIT").await
            }
            .await
        } else {
            conn.query_drop(&ins).await
        };
        match r {
            Ok(()) => acked.push((key, i)),
            Err(e) => {
                failed.push((key, i, e.to_string()));
                if conn.query_drop("ROLLBACK").await.is_err() {
                    // The session was handed to the killed gateway.
                    conn = reconnect(30).await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
    }
    // The outbox's rows go within seconds.
    let want: std::collections::HashSet<u32> = acked.iter().map(|a| a.1).collect();
    let t = std::time::Instant::now();
    let mut rows: Vec<(String, String, u64, u64)> = Vec::new();
    while t.elapsed() < std::time::Duration::from_secs(30) {
        rows = conn
            .query(format!(
                "SELECT CAST(key AS CHAR), CAST(value AS CHAR), partition_no, offset_no \
                 FROM {DB}.ord ORDER BY partition_no, offset_no"
            ))
            .await
            .unwrap_or_default();
        let have: std::collections::HashSet<u32> =
            rows.iter().filter_map(|r| r.1.parse().ok()).collect();
        if want.is_subset(&have) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    let mut problems = Vec::new();
    let mut seen: std::collections::HashMap<u32, usize> = std::collections::HashMap::new();
    let mut last: std::collections::HashMap<String, u32> = std::collections::HashMap::new();
    for (k, v, p, o) in &rows {
        let Ok(v) = v.parse::<u32>() else { continue };
        *seen.entry(v).or_default() += 1;
        if let Some(prev) = last.insert(k.clone(), v)
            && prev > v
        {
            problems.push(format!("{k}: {v} after {prev} (partition {p} offset {o})"));
        }
    }
    for (k, i) in &acked {
        match seen.get(i).copied().unwrap_or(0) {
            1 => {}
            n => problems.push(format!("acknowledged {k}={i} read {n} times")),
        }
    }
    for (k, i, _) in &failed {
        if seen.get(i).copied().unwrap_or(0) > 1 {
            problems.push(format!("failed {k}={i} read more than once"));
        }
    }
    println!(
        "ORD acknowledged {} failed {} read {} rows; failures: {:?}",
        acked.len(),
        failed.len(),
        rows.len(),
        failed
            .iter()
            .map(|f| f.2.chars().take(120).collect::<String>())
            .collect::<Vec<_>>()
    );
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ord IMMEDIATE"))
        .await;
    let _ = conn.query_drop(format!("DROP DATABASE {DB}")).await;
    settle_leaders("after routed_stream_publishes_keep_order_and_land_once_through_a_kill").await;
    assert!(problems.is_empty(), "{problems:#?}");
    assert!(
        failed.len() < (N / 10) as usize,
        "{} of {N} publishes failed",
        failed.len()
    );
}

/// Logs in to gateway `n` (`SPRIG_LIVE_GW<n>_MYSQL`), for up to `secs`.
async fn connect_gw(n: u32, secs: u64) -> Conn {
    let t = std::time::Instant::now();
    loop {
        let addr = var(&format!("SPRIG_LIVE_GW{n}_MYSQL"));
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
            Err(e) => panic!("no login at gw{n} after {secs} s: {e}"),
        }
    }
}

/// Runs `q` on `c`, a session logged in at gateway `n`, as a client that
/// follows the documented answers does, for up to 60 s. When the tenant's
/// unit moves to another node, a session served at `n` closes at a safe
/// point with 39502 `ER_SPRIG_SESSION_MOVED` (before `q` ran), and a
/// session `n` forwarded to the old leader just closes (docs: operate/
/// failover.md); either way it logs in at gateway `n` again, which hands
/// the session to the unit's leader, and runs `q` there. 39110 (a unit
/// electing its leader) runs `q` again on the same session. Any other
/// error is returned.
async fn run_following(conn: &mut Conn, gw: u32, q: &str) -> mysql_async::Result<()> {
    let started = std::time::Instant::now();
    let limit = std::time::Duration::from_secs(60);
    loop {
        match conn.query_drop(q).await {
            Err(mysql_async::Error::Server(e)) if e.code == 39502 && started.elapsed() < limit => {
                println!("{q}: 39502 at gw{gw} ({}); logging in again", e.message);
                *conn = connect_gw(gw, 60).await;
            }
            Err(mysql_async::Error::Server(e)) if e.code == 39110 && started.elapsed() < limit => {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            Err(
                e @ (mysql_async::Error::Io(_)
                | mysql_async::Error::Driver(mysql_async::DriverError::ConnectionClosed)),
            ) if started.elapsed() < limit => {
                println!("{q}: the connection at gw{gw} closed ({e}); logging in again");
                *conn = connect_gw(gw, 60).await;
            }
            done => return done,
        }
    }
}

/// [`run_following`], failing the test on any other error.
async fn must_following(conn: &mut Conn, gw: u32, q: &str) {
    run_following(conn, gw, q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// The gateway (1..=3) whose node leads unit `unit` now, as the gateways
/// report it.
async fn gateway_leading(unit: u64) -> Option<u32> {
    let t = std::time::Instant::now();
    while t.elapsed() < std::time::Duration::from_secs(20) {
        let mut nodes = Vec::new();
        let mut leader = None;
        for n in 1..=3 {
            let (node, units) = units_of(n).await;
            nodes.push((n, node));
            if leader.is_none() {
                leader = units.get(&unit).copied().flatten();
            }
        }
        if let Some(l) = leader
            && let Some((n, _)) = nodes.iter().find(|(_, node)| *node == Some(l))
        {
            return Some(*n);
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    None
}

/// Each (member, value) of `db.ev` read by fan-in, with its count.
async fn fan_in_counts(c: &mut Conn, db: &str) -> Result<Vec<(String, String, u64)>, String> {
    c.query(format!(
        "SELECT tenant, CAST(value AS CHAR), COUNT(*) FROM {db}.ev FAN IN \
         GROUP BY tenant, CAST(value AS CHAR)"
    ))
    .await
    .map_err(|e| e.to_string())
}

/// A broadcast's fan-out survives a `kill -9` of the gateway running it
/// (SE983): broadcasts from a session, and the gateway leading the
/// declarer's unit (where the fan-out runs) is killed a third of the way
/// and started again at the end. Every acknowledged broadcast reaches
/// every member exactly once (read back by fan-in); a broadcast whose
/// statement failed reaches a member at most once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a 3-gateway stack this test may kill -9 (tools/live/stack.sh up 3); tools/live/README.md"]
async fn broadcast_fan_out_survives_a_kill_of_its_gateway() {
    const DB: &str = "nonly_bk";
    const N: u32 = 45;
    settle_leaders("before broadcast_fan_out_survives_a_kill_of_its_gateway").await;
    let parent = var("SPRIG_LIVE_TENANT");
    let members: Vec<String> = (0..6).map(|i| format!("{parent}x{i}")).collect();
    for m in &members {
        let _ = sprigctl(&["tenant", "create", m, "--under", &parent, "--yes"]);
    }
    let mut conn = connect_gw(1, 30).await;
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut conn, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut conn,
        &format!("CREATE STREAM {DB}.ev FOR EACH TENANT PARTITIONS 3"),
    )
    .await;
    let _ = conn.query_drop("GRANT SPRIG_FAN_IN ON *.* TO app").await;
    // The members' instances first (a broadcast makes them), so the kill
    // falls in the fan-out, not in instance creation.
    must_retrying(
        &mut conn,
        &format!("INSERT INTO {DB}.ev FOR ALL TENANTS (key, value) VALUES ('w', 'warm')"),
        39110,
    )
    .await;
    let t = std::time::Instant::now();
    while t.elapsed() < std::time::Duration::from_secs(30) {
        let rows = fan_in_counts(&mut conn, DB).await.unwrap_or_default();
        if rows.iter().filter(|r| r.1 == "warm").count() >= members.len() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let fan = gateway_leading(tenant_id(&parent))
        .await
        .expect("no gateway leads the parent's unit");
    println!("BK the fan-out runs on gw{fan}");
    let mut acked: Vec<u32> = Vec::new();
    let mut failed: Vec<(u32, String)> = Vec::new();
    let mut at = 1u32;
    for i in 0..N {
        if i == N / 3 {
            stack(&["kill", &format!("gw{fan}")]).unwrap();
            println!("BK killed gw{fan} after {i} broadcasts");
        }
        let q = format!("INSERT INTO {DB}.ev FOR ALL TENANTS (key, value) VALUES ('b{i}', 'b{i}')");
        match conn.query_drop(&q).await {
            Ok(()) => acked.push(i),
            Err(e) => {
                failed.push((i, e.to_string()));
                if conn.query_drop("SELECT 1").await.is_err() {
                    // The session's gateway (or the one it was handed to)
                    // was killed: another one.
                    at = (1..=3).find(|n| *n != fan).unwrap_or(1);
                    conn = connect_gw(at, 30).await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
    }
    let killed_at = std::time::Instant::now();
    stack(&["start", &format!("gw{fan}")]).unwrap();
    // Every acknowledged broadcast in every member, within seconds.
    let t = std::time::Instant::now();
    let mut rows: Vec<(String, String, u64)> = Vec::new();
    let full = |rows: &[(String, String, u64)]| {
        acked
            .iter()
            .all(|i| rows.iter().filter(|r| r.1 == format!("b{i}")).count() >= members.len())
    };
    while t.elapsed() < std::time::Duration::from_secs(60) {
        match fan_in_counts(&mut conn, DB).await {
            Ok(r) => rows = r,
            Err(_) => conn = connect_gw(at, 30).await,
        }
        if full(&rows) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let took = killed_at.elapsed();
    let mut problems = Vec::new();
    for i in &acked {
        let v = format!("b{i}");
        let per: Vec<&(String, String, u64)> = rows.iter().filter(|r| r.1 == v).collect();
        if per.len() < members.len() {
            problems.push(format!(
                "acknowledged {v} reached {} of {} members",
                per.len(),
                members.len()
            ));
        }
        for r in per {
            if r.2 != 1 {
                problems.push(format!("acknowledged {v} read {} times in {}", r.2, r.0));
            }
        }
    }
    for (i, _) in &failed {
        let v = format!("b{i}");
        for r in rows.iter().filter(|r| r.1 == v) {
            if r.2 > 1 {
                problems.push(format!("failed {v} read {} times in {}", r.2, r.0));
            }
        }
    }
    println!(
        "BK acknowledged {} failed {}; every acknowledged one in all {} members: {} ({:?} after the restart began); failures: {:?}",
        acked.len(),
        failed.len(),
        members.len(),
        full(&rows),
        took,
        failed
            .iter()
            .map(|f| f.1.chars().take(120).collect::<String>())
            .collect::<Vec<_>>()
    );
    let _ = conn
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"))
        .await;
    let _ = conn.query_drop(format!("DROP DATABASE {DB}")).await;
    settle_leaders("after broadcast_fan_out_survives_a_kill_of_its_gateway").await;
    assert!(problems.is_empty(), "{problems:#?}");
    assert!(
        failed.len() < (N / 5) as usize,
        "{} of {N} broadcasts failed",
        failed.len()
    );
}

/// A Kafka connection to `addr` logged in as the live user (SCRAM-SHA-256,
/// else PLAIN).
async fn kafka_conn(addr: &str) -> sprig_proto_kafka::client::Client<tokio::net::TcpStream> {
    use sprig_proto_kafka::client::Client;
    let s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut c = Client::new(s, "se939");
    if c.sasl_scram(
        sprig_proto_kafka::sasl::ScramMechanism::Sha256,
        &user(),
        &password(),
    )
    .await
    .is_ok()
    {
        return c;
    }
    let s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut c = Client::new(s, "se939");
    c.sasl_plain(&user(), &password()).await.unwrap();
    c
}

/// Kafka produces and SQL inserts into the same partition, at once
/// (SE981): the partition's group is led by another gateway than the SQL
/// session's, so each SQL batch goes through `StreamPeer.Append` to the
/// gateway the Kafka producer writes to. An idempotent producer with
/// `acks = -1` gets every batch acknowledged on the first try with
/// increasing offsets (no change for Kafka), and the partition holds each
/// producer's records once, each in its own order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs a 3-gateway stack (tools/live/stack.sh up 3) with Kafka listeners; tools/live/README.md"]
async fn kafka_and_sql_publishes_interleave_on_one_partition() {
    use sprig_proto_kafka::messages::*;
    use sprig_proto_kafka::records::{Record, RecordBatch};
    const DB: &str = "nonly_kx";
    const N: i32 = 200;
    let topic = format!("{DB}.kx");
    let mut conn = connect_gw(1, 30).await;
    let _ = conn
        .query_drop(format!("DROP STREAM {topic} IMMEDIATE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut conn, &format!("CREATE DATABASE {DB}")).await;
    must(&mut conn, &format!("CREATE STREAM {topic} PARTITIONS 6")).await;
    // Metadata: each partition's leader, and gw1's broker id.
    // The SQL session runs where the tenant's unit is led (a session is
    // handed there): pick a partition whose group another gateway leads.
    let home = gateway_leading(tenant_id(&var("SPRIG_LIVE_TENANT")))
        .await
        .expect("no gateway leads the tenant's unit");
    let home_kafka = var(&format!("SPRIG_LIVE_GW{home}_KAFKA"));
    let req = MetadataRequest {
        topics: Some(vec![metadata_request::MetadataRequestTopic {
            name: Some(topic.clone()),
            ..Default::default()
        }]),
        ..Default::default()
    };
    let (part, leader_addr, me) = {
        let t = std::time::Instant::now();
        let mut first = true;
        loop {
            // Every gateway's answer (the first time: printed).
            let mut answers = Vec::new();
            for n in 1..=3u32 {
                let addr = var(&format!("SPRIG_LIVE_GW{n}_KAFKA"));
                let mut c = kafka_conn(&addr).await;
                let m: MetadataResponse = c.call(12, &req).await.unwrap();
                answers.push((addr, m));
            }
            if first {
                for (a, m) in &answers {
                    println!(
                        "KX Metadata at {a}: {:?}",
                        m.topics
                            .iter()
                            .map(|t| (t.error_code, t.partitions.len()))
                            .collect::<Vec<_>>()
                    );
                }
                first = false;
            }
            let found = answers.iter().find_map(|(_, m)| {
                let brokers: std::collections::HashMap<i32, String> = m
                    .brokers
                    .iter()
                    .map(|b| (b.node_id, format!("{}:{}", b.host, b.port)))
                    .collect();
                let home_port = home_kafka.rsplit_once(':').unwrap().1;
                let me = brokers
                    .iter()
                    .find(|(_, a)| a.ends_with(&format!(":{home_port}")))
                    .map(|(n, _)| *n)?;
                let p = m
                    .topics
                    .iter()
                    .flat_map(|t| t.partitions.iter())
                    .find(|p| p.error_code == 0 && p.leader_id >= 0 && p.leader_id != me)?;
                Some((p.partition_index, brokers.get(&p.leader_id)?.clone(), me))
            });
            if let Some(f) = found {
                break f;
            }
            assert!(
                t.elapsed() < std::time::Duration::from_secs(30),
                "no partition led away from gw{home}: {:?}",
                answers
                    .iter()
                    .map(|(a, m)| (a.clone(), m.topics.clone()))
                    .collect::<Vec<_>>()
            );
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    };
    println!(
        "KX partition {part} led at {leader_addr}; the SQL session runs on gw{home} (broker {me})"
    );
    let mut prod = kafka_conn(&leader_addr).await;
    let ip: InitProducerIdResponse = prod
        .call(
            4,
            &InitProducerIdRequest {
                transactional_id: None,
                transaction_timeout_ms: -1,
                producer_id: -1,
                producer_epoch: -1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ip.error_code, 0, "InitProducerId");
    let (pid, epoch) = (ip.producer_id, ip.producer_epoch);
    let topic2 = topic.clone();
    let kafka = tokio::spawn(async move {
        let mut offsets = Vec::new();
        let mut errors = Vec::new();
        let mut retried = 0u32;
        for i in 0..N {
            let batch = RecordBatch {
                last_offset_delta: 0,
                producer_id: pid,
                producer_epoch: epoch,
                base_sequence: i,
                records: vec![Record {
                    offset_delta: 0,
                    value: Some(format!("k{i}").into_bytes()),
                    ..Record::default()
                }],
                ..RecordBatch::default()
            }
            .to_bytes()
            .unwrap();
            let req = ProduceRequest {
                acks: -1,
                timeout_ms: 10_000,
                topic_data: vec![produce_request::TopicProduceData {
                    name: topic2.clone(),
                    partition_data: vec![produce_request::PartitionProduceData {
                        index: part,
                        records: Some(batch),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            // A retriable answer (the partition's leadership still moving
            // just after a gateway's restart: NOT_LEADER_OR_FOLLOWER,
            // LEADER_NOT_AVAILABLE) is retried with the same sequence, as
            // a Kafka producer does, for up to 10 s.
            let t = std::time::Instant::now();
            loop {
                let r: ProduceResponse = prod.call(9, &req).await.unwrap();
                let p = &r.responses[0].partition_responses[0];
                if p.error_code == 0 {
                    offsets.push(p.base_offset);
                } else if [5, 6].contains(&p.error_code)
                    && t.elapsed() < std::time::Duration::from_secs(10)
                {
                    retried += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                } else {
                    errors.push((i, p.error_code));
                }
                break;
            }
        }
        (offsets, errors, retried)
    });
    let mut sql_failed = Vec::new();
    for j in 0..N {
        let q =
            format!("INSERT INTO {topic} (partition_no, key, value) VALUES ({part}, 's', 's{j}')");
        if let Err(e) = conn.query_drop(&q).await {
            sql_failed.push((j, e.to_string()));
        }
    }
    let (offsets, kafka_errors, kafka_retried) = kafka.await.unwrap();
    // The partition, read back through SQL.
    let rows: Vec<(String, u64)> = conn
        .query(format!(
            "SELECT CAST(value AS CHAR), offset_no FROM {topic} WHERE partition_no = {part} \
             ORDER BY offset_no"
        ))
        .await
        .unwrap();
    let mut problems = Vec::new();
    let (mut last_k, mut last_s) = (-1i64, -1i64);
    let mut seen: std::collections::HashMap<String, u32> = std::collections::HashMap::new();
    let mut kafka_at: std::collections::HashMap<i64, String> = std::collections::HashMap::new();
    for (v, o) in &rows {
        *seen.entry(v.clone()).or_default() += 1;
        kafka_at.insert(i64::try_from(*o).unwrap(), v.clone());
        let (tag, n) = v.split_at(1);
        let Ok(n) = n.parse::<i64>() else { continue };
        let last = if tag == "k" { &mut last_k } else { &mut last_s };
        if n <= *last {
            problems.push(format!("{v} at offset {o} after {tag}{last}"));
        }
        *last = n;
    }
    for i in 0..N {
        for tag in ["k", "s"] {
            let v = format!("{tag}{i}");
            if seen.get(&v).copied().unwrap_or(0) != 1 {
                problems.push(format!(
                    "{v} read {} times",
                    seen.get(&v).copied().unwrap_or(0)
                ));
            }
        }
    }
    // Each Kafka acknowledgement names its record's offset, increasing.
    for (i, o) in offsets.iter().enumerate() {
        if kafka_at.get(o).map(String::as_str) != Some(&format!("k{i}")) {
            problems.push(format!(
                "k{i} acknowledged at offset {o}, which holds {:?}",
                kafka_at.get(o)
            ));
        }
    }
    if offsets.windows(2).any(|w| w[1] <= w[0]) {
        problems.push("Kafka acknowledgements' offsets don't increase".to_owned());
    }
    let interleaved = rows
        .windows(2)
        .filter(|w| w[0].0.as_bytes()[0] != w[1].0.as_bytes()[0])
        .count();
    println!(
        "KX {} rows, Kafka acks {} errors {kafka_errors:?} (retried answers {kafka_retried}), SQL failed {sql_failed:?}, producer switches {interleaved}",
        rows.len(),
        offsets.len()
    );
    let _ = conn
        .query_drop(format!("DROP STREAM {topic} IMMEDIATE"))
        .await;
    let _ = conn.query_drop(format!("DROP DATABASE {DB}")).await;
    assert!(
        kafka_errors.is_empty(),
        "Kafka produce errors: {kafka_errors:?}"
    );
    assert!(sql_failed.is_empty(), "SQL inserts failed: {sql_failed:?}");
    assert!(problems.is_empty(), "{problems:#?}");
}

/// A Kafka login at `addr`, retried for up to `secs` (a gateway starting).
async fn kafka_conn_within(
    addr: &str,
    secs: u64,
) -> sprig_proto_kafka::client::Client<tokio::net::TcpStream> {
    let t = std::time::Instant::now();
    loop {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return kafka_conn(addr).await;
        }
        assert!(
            t.elapsed().as_secs() < secs,
            "no Kafka listener at {addr} after {secs} s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// Kafka Metadata (v12) for `topics` at `c`.
async fn kafka_metadata(
    c: &mut sprig_proto_kafka::client::Client<tokio::net::TcpStream>,
    topics: &[&str],
) -> sprig_proto_kafka::messages::MetadataResponse {
    use sprig_proto_kafka::messages::{MetadataRequest, metadata_request};
    let req = MetadataRequest {
        topics: Some(
            topics
                .iter()
                .map(|t| metadata_request::MetadataRequestTopic {
                    name: Some((*t).to_owned()),
                    ..Default::default()
                })
                .collect(),
        ),
        ..Default::default()
    };
    c.call(12, &req).await.unwrap()
}

/// Whether `m` lists `topic` with `parts` partitions, each with a leader.
fn kafka_listed(
    m: &sprig_proto_kafka::messages::MetadataResponse,
    topic: &str,
    parts: usize,
) -> bool {
    m.topics.iter().any(|t| {
        t.name.as_deref() == Some(topic)
            && t.error_code == 0
            && t.partitions.len() == parts
            && t.partitions
                .iter()
                .all(|p| p.error_code == 0 && p.leader_id >= 0)
    })
}

/// How long after now each gateway (1..=3) takes to list `topic` with
/// `parts` partitions in Kafka Metadata, polled every 25 ms by each
/// gateway's own connection; `None`: not within `limit`. Also the last
/// answer of a gateway that never listed it.
async fn kafka_seen_everywhere(
    topic: &str,
    parts: usize,
    limit: std::time::Duration,
) -> Vec<(u32, Option<std::time::Duration>, String)> {
    kafka_seen_at(&[1, 2, 3], topic, parts, limit).await
}

/// [`kafka_seen_everywhere`] on gateways `gws` only.
async fn kafka_seen_at(
    gws: &[u32],
    topic: &str,
    parts: usize,
    limit: std::time::Duration,
) -> Vec<(u32, Option<std::time::Duration>, String)> {
    let started = std::time::Instant::now();
    let mut tasks = Vec::new();
    for &n in gws {
        let topic = topic.to_owned();
        tasks.push(tokio::spawn(async move {
            let addr = var(&format!("SPRIG_LIVE_GW{n}_KAFKA"));
            let mut c = kafka_conn_within(&addr, 30).await;
            loop {
                let m = kafka_metadata(&mut c, &[&topic]).await;
                if kafka_listed(&m, &topic, parts) {
                    return (n, Some(started.elapsed()), String::new());
                }
                if started.elapsed() > limit {
                    let last = m
                        .topics
                        .iter()
                        .map(|t| {
                            format!("error {} partitions {}", t.error_code, t.partitions.len())
                        })
                        .collect::<Vec<_>>()
                        .join("; ");
                    return (n, None, last);
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }));
    }
    let mut out = Vec::new();
    for t in tasks {
        out.push(t.await.unwrap());
    }
    out
}

/// Brokers of `m` by id: `host:port`.
fn kafka_brokers(
    m: &sprig_proto_kafka::messages::MetadataResponse,
) -> std::collections::HashMap<i32, String> {
    m.brokers
        .iter()
        .map(|b| (b.node_id, format!("{}:{}", b.host, b.port)))
        .collect()
}

/// Each partition's leader address for `topic`, as a client bootstrapped at
/// gateway `n` learns it.
async fn kafka_leaders(n: u32, topic: &str) -> std::collections::BTreeMap<i32, String> {
    let addr = var(&format!("SPRIG_LIVE_GW{n}_KAFKA"));
    let mut c = kafka_conn(&addr).await;
    let m = kafka_metadata(&mut c, &[topic]).await;
    let brokers = kafka_brokers(&m);
    m.topics
        .iter()
        .flat_map(|t| t.partitions.iter())
        .filter_map(|p| Some((p.partition_index, brokers.get(&p.leader_id)?.clone())))
        .collect()
}

/// A stream made by SQL is in Kafka Metadata on every gateway within about
/// a second, not only on the gateway leading the tenant's unit (SE985):
/// before, when the tenant read a `FOR EACH TENANT` stream by fan-in, a
/// gateway that didn't lead the unit failed its whole topic listing (a
/// fan-in topic's id is given on first listing, a write it can't make) and
/// answered `UNKNOWN_TOPIC_OR_PARTITION` for every topic until the leader
/// listed them, 30 s and more when nobody asked there. Also after a
/// `kill -9` and restart of a gateway that doesn't lead the unit, and of the
/// one that does. Then a producer bootstrapped at gw2 and a consumer
/// bootstrapped at gw3 write and read it, and `CreateTopics` answers 17
/// `INVALID_TOPIC_EXCEPTION` for a name without its database (SE987) while
/// `<database>.<stream>` names are made and listed everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs a 3-gateway stack (tools/live/stack.sh up 3) with Kafka listeners, SPRIG_LIVE_STATE and a stack this test may kill -9; tools/live/README.md"]
async fn kafka_metadata_finds_sql_streams_on_every_gateway() {
    use sprig_proto_kafka::messages::*;
    use sprig_proto_kafka::records::{Record, RecordBatch};
    const DB: &str = "nonly_kmd";
    const LIMIT: std::time::Duration = std::time::Duration::from_secs(15);
    const FAST: std::time::Duration = std::time::Duration::from_millis(1500);
    settle_leaders("before kafka_metadata_finds_sql_streams_on_every_gateway").await;
    let mut conn = connect_gw(1, 30).await;
    // Every statement follows 39502 (the tenant's unit moved: log in
    // again), as clients do: this test moves the unit's leadership itself.
    let _ = run_following(
        &mut conn,
        1,
        &format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"),
    )
    .await;
    let _ = run_following(&mut conn, 1, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must_following(&mut conn, 1, &format!("CREATE DATABASE {DB}")).await;
    let home = gateway_leading(tenant_id(&var("SPRIG_LIVE_TENANT")))
        .await
        .expect("no gateway leads the tenant's unit");
    println!("KM the tenant's unit is led at gw{home}");
    let mut problems = Vec::new();
    let check = |problems: &mut Vec<String>,
                 what: &str,
                 seen: &[(u32, Option<std::time::Duration>, String)]| {
        println!("KM {what}: {seen:?}");
        for (n, d, last) in seen {
            match d {
                Some(d) if *d <= FAST => {}
                Some(d) => problems.push(format!("{what}: gw{n} listed it after {d:?}")),
                None => problems.push(format!("{what}: gw{n} never listed it: {last}")),
            }
        }
    };
    // 0. The tenant reads a FOR EACH TENANT stream's members by fan-in
    // (SPRIG_FAN_IN), so its listing has fan-in topics whose ids are given
    // on first listing. Asked only at the gateways that don't lead the unit
    // (nobody lists at the leader), a new SQL stream must still show up.
    let parent = var("SPRIG_LIVE_TENANT");
    let members: Vec<String> = (0..2).map(|i| format!("{parent}k{i}")).collect();
    for m in &members {
        let _ = sprigctl(&["tenant", "create", m, "--under", &parent, "--yes"]);
    }
    must_following(
        &mut conn,
        1,
        &format!("CREATE STREAM {DB}.ev FOR EACH TENANT PARTITIONS 2"),
    )
    .await;
    let _ = run_following(&mut conn, 1, "GRANT SPRIG_FAN_IN ON *.* TO app").await;
    must_following(
        &mut conn,
        1,
        &format!("INSERT INTO {DB}.ev FOR ALL TENANTS (key, value) VALUES ('w', 'warm')"),
    )
    .await;
    let t = std::time::Instant::now();
    while t.elapsed() < std::time::Duration::from_secs(30) {
        let rows = fan_in_counts(&mut conn, DB).await.unwrap_or_default();
        if rows.iter().filter(|r| r.1 == "warm").count() >= members.len() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let followers: Vec<u32> = (1..=3).filter(|n| *n != home).collect();
    let topic = format!("{DB}.f0");
    must_following(&mut conn, 1, &format!("CREATE STREAM {topic} PARTITIONS 3")).await;
    let seen = kafka_seen_at(&followers, &topic, 3, LIMIT).await;
    check(
        &mut problems,
        &format!("{topic} asked only at the followers (fan-in topics in the tenant)"),
        &seen,
    );
    // This test's members' fan-in topics: once the leader has listed them
    // (their ids given there), on every gateway.
    let mine: Vec<String> = members.iter().map(|m| format!("__t.{m}.{DB}.ev")).collect();
    let fan_in_names = |m: &MetadataResponse| {
        m.topics
            .iter()
            .filter_map(|t| t.name.clone())
            .filter(|n| mine.contains(n))
            .count()
    };
    let all_topics = MetadataRequest {
        topics: None,
        ..Default::default()
    };
    let mut order = vec![home];
    order.extend(followers.iter().copied());
    for n in order {
        let mut c = kafka_conn(&var(&format!("SPRIG_LIVE_GW{n}_KAFKA"))).await;
        let t = std::time::Instant::now();
        let limit = if n == home { LIMIT } else { FAST };
        loop {
            let m: MetadataResponse = c.call(12, &all_topics).await.unwrap();
            let k = fan_in_names(&m);
            if k == mine.len() {
                println!(
                    "KM gw{n} lists this test's {k} fan-in topics after {:?}",
                    t.elapsed()
                );
                break;
            }
            if t.elapsed() > limit {
                problems.push(format!(
                    "gw{n} lists {k} of this test's {} fan-in topics",
                    mine.len()
                ));
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    // 1. Streams made by SQL through gw1 (the session runs where the unit
    // is led), looked for on every gateway at once.
    for i in 0..5 {
        let topic = format!("{DB}.s{i}");
        must_following(&mut conn, 1, &format!("CREATE STREAM {topic} PARTITIONS 3")).await;
        let seen = kafka_seen_everywhere(&topic, 3, LIMIT).await;
        check(&mut problems, &topic, &seen);
    }
    // 2. kill -9 and restart a gateway that doesn't lead the unit; once it
    // lists an older stream again, new streams show up there as fast.
    let victim = if home == 2 { 3 } else { 2 };
    let vname = format!("gw{victim}");
    stack(&["kill", &vname]).unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    stack(&["start", &vname]).unwrap();
    let restarted = std::time::Instant::now();
    {
        let addr = var(&format!("SPRIG_LIVE_GW{victim}_KAFKA"));
        let mut c = kafka_conn_within(&addr, 60).await;
        loop {
            let m = kafka_metadata(&mut c, &[&format!("{DB}.s0")]).await;
            if kafka_listed(&m, &format!("{DB}.s0"), 3) {
                break;
            }
            assert!(
                restarted.elapsed() < std::time::Duration::from_secs(60),
                "{vname} never listed {DB}.s0 after its restart: {:?}",
                m.topics
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    println!(
        "KM {vname} restarted; it lists {DB}.s0 again {:?} after the start",
        restarted.elapsed()
    );
    let mut conn = connect_gw(1, 60).await;
    for i in 5..8 {
        let topic = format!("{DB}.s{i}");
        must_following(&mut conn, 1, &format!("CREATE STREAM {topic} PARTITIONS 3")).await;
        let seen = kafka_seen_everywhere(&topic, 3, LIMIT).await;
        check(
            &mut problems,
            &format!("{topic} after {vname}'s restart"),
            &seen,
        );
    }
    // 2b. kill -9 and restart the gateway leading the unit (as a broadcast
    // kill test does): the unit's leadership moves, the old leader comes back
    // as a follower (with placement on it takes the unit back about 10 s
    // after its start, SE1840), and new streams still show up on every
    // gateway.
    let old_home = gateway_leading(tenant_id(&var("SPRIG_LIVE_TENANT")))
        .await
        .expect("no gateway leads the tenant's unit");
    let hname = format!("gw{old_home}");
    stack(&["kill", &hname]).unwrap();
    let other = if old_home == 1 { 2 } else { 1 };
    let mut conn = connect_gw(other, 60).await;
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    stack(&["start", &hname]).unwrap();
    let restarted = std::time::Instant::now();
    {
        let addr = var(&format!("SPRIG_LIVE_GW{old_home}_KAFKA"));
        let mut c = kafka_conn_within(&addr, 60).await;
        loop {
            let m = kafka_metadata(&mut c, &[&format!("{DB}.s0")]).await;
            if kafka_listed(&m, &format!("{DB}.s0"), 3) {
                break;
            }
            assert!(
                restarted.elapsed() < std::time::Duration::from_secs(60),
                "{hname} never listed {DB}.s0 after its restart: {:?}",
                m.topics
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    let new_home = gateway_leading(tenant_id(&var("SPRIG_LIVE_TENANT"))).await;
    println!(
        "KM {hname} (the unit's leader) killed and restarted; it lists {DB}.s0 again {:?} after the start; the unit is now led at {new_home:?}",
        restarted.elapsed()
    );
    for i in 8..12 {
        let topic = format!("{DB}.s{i}");
        // When the old leader takes the unit back, the session here gets
        // 39502 and logs in again.
        must_following(
            &mut conn,
            other,
            &format!("CREATE STREAM {topic} PARTITIONS 3"),
        )
        .await;
        let seen = kafka_seen_everywhere(&topic, 3, LIMIT).await;
        check(
            &mut problems,
            &format!("{topic} after {hname}'s (the leader's) restart"),
            &seen,
        );
    }
    // The old leader takes the unit back about 10 s after its start (with
    // placement on; nothing moves with it off): wait for that, so the
    // session here always meets the move.
    settle_leaders("kafka_metadata: after the leader's restart").await;
    // 3. A producer bootstrapped at gw2 and a consumer bootstrapped at gw3,
    // on a stream they haven't seen before.
    let topic = format!("{DB}.pc");
    must_following(
        &mut conn,
        other,
        &format!("CREATE STREAM {topic} PARTITIONS 3"),
    )
    .await;
    let made = std::time::Instant::now();
    let mut produced = 0usize;
    let mut produce_errors = Vec::new();
    let mut first_ack = None;
    for p in 0..3i32 {
        for i in 0..10 {
            let value = format!("p{p}v{i}");
            let mut done = false;
            while made.elapsed() < LIMIT {
                let leaders = kafka_leaders(2, &topic).await;
                let Some(addr) = leaders.get(&p) else {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue;
                };
                let mut c = kafka_conn(addr).await;
                let batch = RecordBatch {
                    last_offset_delta: 0,
                    records: vec![Record {
                        offset_delta: 0,
                        value: Some(value.clone().into_bytes()),
                        ..Record::default()
                    }],
                    ..RecordBatch::default()
                }
                .to_bytes()
                .unwrap();
                let req = ProduceRequest {
                    acks: -1,
                    timeout_ms: 10_000,
                    topic_data: vec![produce_request::TopicProduceData {
                        name: topic.clone(),
                        partition_data: vec![produce_request::PartitionProduceData {
                            index: p,
                            records: Some(batch),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let r: ProduceResponse = c.call(9, &req).await.unwrap();
                let code = r.responses[0].partition_responses[0].error_code;
                if code == 0 {
                    first_ack.get_or_insert(made.elapsed());
                    produced += 1;
                    done = true;
                    break;
                }
                produce_errors.push((p, i, code));
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            assert!(done, "{value} never acknowledged: {produce_errors:?}");
        }
    }
    let mut consumed: Vec<String> = Vec::new();
    for (p, addr) in kafka_leaders(3, &topic).await {
        let mut c = kafka_conn(&addr).await;
        let r: FetchResponse = c
            .call(
                11,
                &FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 0,
                    min_bytes: 1,
                    max_bytes: 1 << 20,
                    isolation_level: 1,
                    session_epoch: -1,
                    topics: vec![fetch_request::FetchTopic {
                        topic: topic.clone(),
                        partitions: vec![fetch_request::FetchPartition {
                            partition: p,
                            current_leader_epoch: -1,
                            fetch_offset: 0,
                            partition_max_bytes: 1 << 20,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let fp = &r.responses[0].partitions[0];
        assert_eq!(fp.error_code, 0, "fetch {topic}/{p} at {addr}");
        for b in
            RecordBatch::decode_all(fp.records.as_deref().unwrap_or(&[]), 1 << 26, true).unwrap()
        {
            for rec in b.records {
                consumed.push(String::from_utf8(rec.value.unwrap_or_default()).unwrap());
            }
        }
    }
    consumed.sort();
    let mut want: Vec<String> = (0..3)
        .flat_map(|p| (0..10).map(move |i| format!("p{p}v{i}")))
        .collect();
    want.sort();
    println!(
        "KM {topic}: produced {produced} through gw2's metadata (first ack {first_ack:?} after CREATE STREAM, retried errors {produce_errors:?}), consumed {} through gw3's",
        consumed.len()
    );
    if consumed != want {
        problems.push(format!("{topic}: consumed {consumed:?}"));
    }
    if first_ack.is_none_or(|d| d > FAST) {
        problems.push(format!(
            "{topic}: first produce acknowledged after {first_ack:?}"
        ));
    }
    // 4. CreateTopics at the controller gw2's Metadata names: a bare name
    // answers 17 naming the rule, a `<database>.<stream>` name is made.
    let made_name = format!("{DB}.k1");
    let ctl = {
        let mut c = kafka_conn(&var("SPRIG_LIVE_GW2_KAFKA")).await;
        let m = kafka_metadata(&mut c, &[]).await;
        kafka_brokers(&m)[&m.controller_id].clone()
    };
    let mut c = kafka_conn(&ctl).await;
    let r: CreateTopicsResponse = c
        .call(
            7,
            &CreateTopicsRequest {
                topics: ["kmd_bare", made_name.as_str()]
                    .iter()
                    .map(|n| create_topics_request::CreatableTopic {
                        name: (*n).to_owned(),
                        num_partitions: 2,
                        replication_factor: -1,
                        ..Default::default()
                    })
                    .collect(),
                timeout_ms: 30_000,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let res: Vec<(String, i16, Option<String>)> = r
        .topics
        .iter()
        .map(|t| (t.name.clone(), t.error_code, t.error_message.clone()))
        .collect();
    println!("KM CreateTopics at {ctl}: {res:?}");
    let bare = res.iter().find(|t| t.0 == "kmd_bare").unwrap();
    assert_eq!(bare.1, 17, "a bare name: {bare:?}");
    assert!(
        bare.2
            .as_deref()
            .is_some_and(|m| m.contains("<database>.<stream>")),
        "{bare:?}"
    );
    let made = res.iter().find(|t| t.0 == made_name).unwrap();
    assert_eq!(made.1, 0, "{made:?}");
    let seen = kafka_seen_everywhere(&made_name, 2, LIMIT).await;
    check(&mut problems, &format!("{made_name} (CreateTopics)"), &seen);
    let _ = run_following(
        &mut conn,
        other,
        &format!("DROP STREAM {DB}.ev IMMEDIATE CASCADE"),
    )
    .await;
    let _ = run_following(&mut conn, other, &format!("DROP DATABASE {DB}")).await;
    settle_leaders("after kafka_metadata_finds_sql_streams_on_every_gateway").await;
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

/// A prepared (binary-protocol) `INSERT INTO <stream>` on an engine
/// database publishes, on both ports (SE1027; it answered 39960): bound
/// keys and values, values the engine evaluates (SE1024: `JSON_OBJECT`,
/// `CONCAT`, a user variable) around bound values, a bound `NULL`, and a
/// publish inside a transaction. Every record is read back once, with the
/// value the text form would have published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs tools/live/stack.sh; tools/live/README.md"]
async fn prepared_stream_publishes_on_both_ports() {
    const DB: &str = "nonly_pst";
    let mut admin = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let _ = admin
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE"))
        .await;
    let _ = admin
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut admin, &format!("CREATE DATABASE {DB}")).await;
    must(&mut admin, &format!("CREATE STREAM {DB}.ev PARTITIONS 2")).await;
    let mut want: Vec<(String, Option<String>)> = Vec::new();
    for (port, tag) in [
        ("SPRIG_LIVE_GW1_MYSQL", "my"),
        ("SPRIG_LIVE_GW1_MARIADB", "ma"),
    ] {
        let mut c = connect(port).await;
        must(&mut c, &format!("USE {DB}")).await;
        // Bound key and value.
        let plain = c
            .prep(format!("INSERT INTO {DB}.ev (key, value) VALUES (?, ?)"))
            .await
            .unwrap_or_else(|e| panic!("{tag}: prepare a plain publish: {e}"));
        for i in 0..3 {
            c.exec_drop(&plain, (format!("{tag}-k{i}"), format!("{tag}-v{i}")))
                .await
                .unwrap_or_else(|e| panic!("{tag}: execute a plain publish: {e}"));
            assert_eq!(c.affected_rows(), 1, "{tag}: one record published");
            want.push((format!("{tag}-k{i}"), Some(format!("{tag}-v{i}"))));
        }
        // A bound integer key, a bound NULL value.
        c.exec_drop(&plain, (7_i64, None::<String>))
            .await
            .unwrap_or_else(|e| panic!("{tag}: execute a NULL publish: {e}"));
        want.push(("7".to_owned(), None));
        // Values evaluated around bound values, with a user variable.
        must(&mut c, &format!("SET @who = '{tag}-var'")).await;
        let expr = c
            .prep(
                "INSERT INTO ev (key, value) VALUES (CONCAT(?, '-e'), \
                 JSON_OBJECT('n', ? + 1, 's', CONCAT(@who, ':', ?)))",
            )
            .await
            .unwrap_or_else(|e| panic!("{tag}: prepare a publish with expressions: {e}"));
        c.exec_drop(&expr, (tag, 41_i64, "x"))
            .await
            .unwrap_or_else(|e| panic!("{tag}: execute a publish with expressions: {e}"));
        let shown: Option<String> = c
            .query_first(format!(
                "SELECT CAST(JSON_OBJECT('n', 41 + 1, 's', CONCAT('{tag}-var', ':', 'x')) AS CHAR)"
            ))
            .await
            .unwrap();
        want.push((format!("{tag}-e"), shown));
        // Inside a transaction, twice with one statement.
        must(&mut c, "BEGIN").await;
        for i in 0..2 {
            c.exec_drop(&plain, (format!("{tag}-t{i}"), format!("{tag}-tv{i}")))
                .await
                .unwrap_or_else(|e| panic!("{tag}: execute a publish in a transaction: {e}"));
            want.push((format!("{tag}-t{i}"), Some(format!("{tag}-tv{i}"))));
        }
        must(&mut c, "COMMIT").await;
        // A rolled-back one never lands.
        must(&mut c, "BEGIN").await;
        c.exec_drop(&plain, (format!("{tag}-rb"), "gone"))
            .await
            .unwrap_or_else(|e| panic!("{tag}: execute a publish to roll back: {e}"));
        must(&mut c, "ROLLBACK").await;
        c.close(plain).await.unwrap();
        c.close(expr).await.unwrap();
        drop(c.disconnect().await);
    }
    // In-transaction publishes into groups led elsewhere land after the
    // commit (the outbox), within seconds.
    let t = std::time::Instant::now();
    let mut rows: Vec<(String, Option<String>)> = Vec::new();
    while t.elapsed() < std::time::Duration::from_secs(20) {
        rows = admin
            .query(format!(
                "SELECT CAST(key AS CHAR), CAST(value AS CHAR) FROM {DB}.ev \
                 ORDER BY partition_no, offset_no"
            ))
            .await
            .unwrap();
        if rows.len() >= want.len() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    println!("PST {} records read: {rows:?}", rows.len());
    let mut got = rows.clone();
    got.sort();
    let mut expect = want.clone();
    expect.sort();
    let _ = admin
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE"))
        .await;
    let _ = admin.query_drop(format!("DROP DATABASE {DB}")).await;
    assert_eq!(got, expect, "each prepared publish read back once");
}

/// SE1175, SE1243: on a replicated node, a new stream's first produce to
/// each partition is acknowledged on its first try. The partition's group
/// had no replica started yet: its first write started it on the gateway
/// Metadata named the leader, and the produce answered
/// `NOT_LEADER_OR_FOLLOWER` at once while that replica elected itself; a
/// client that doesn't retry (kafka-python's default `retries=0`) failed.
/// As kafka-python does, Metadata is read first and each partition's batch
/// goes to the broker it names, once. Afterwards Metadata names the same
/// leaders (SE1244: the first writes didn't move them). The check is
/// sharpest on a fresh tenant (`stack.sh tenant <new>`), whose partition
/// groups no write has started yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a stack (tools/live/stack.sh up 1 or up 3) with Kafka listeners; tools/live/README.md"]
async fn a_new_streams_first_produce_is_acknowledged_at_once() {
    const DB: &str = "nonly_fp";
    let topic = format!("{DB}.fp");
    let mut conn = connect_gw(1, 30).await;
    let _ = conn
        .query_drop(format!("DROP STREAM {topic} IMMEDIATE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut conn, &format!("CREATE DATABASE {DB}")).await;
    must(&mut conn, &format!("CREATE STREAM {topic} PARTITIONS 3")).await;
    let mut boot = kafka_conn(&var("SPRIG_LIVE_GW1_KAFKA")).await;
    let named = partition_leaders(&mut boot, &topic, 3).await;
    println!("FP named leaders {named:?}");
    let mut codes = Vec::new();
    for (part, (_, addr)) in (0..3).zip(&named) {
        let mut prod = kafka_conn(addr).await;
        let t = std::time::Instant::now();
        codes.push(first_produce(&mut prod, &topic, part).await);
        println!(
            "FP part={part} to={addr} code={:?} took={:?}",
            codes.last(),
            t.elapsed()
        );
    }
    let after = partition_leaders(&mut boot, &topic, 3).await;
    let rows: Vec<String> = conn
        .query(format!(
            "SELECT CAST(value AS CHAR) FROM {topic} ORDER BY partition_no"
        ))
        .await
        .unwrap();
    let _ = conn
        .query_drop(format!("DROP STREAM {topic} IMMEDIATE"))
        .await;
    let _ = conn.query_drop(format!("DROP DATABASE {DB}")).await;
    assert_eq!(codes, [0, 0, 0], "each first produce acknowledged");
    assert_eq!(rows, ["v0", "v1", "v2"]);
    assert_eq!(
        after.iter().map(|l| l.0).collect::<Vec<_>>(),
        named.iter().map(|l| l.0).collect::<Vec<_>>(),
        "Metadata names the same leaders after the first writes"
    );
}

/// SE1244: on three gateways, the first produce to a new partition sent to
/// a gateway Metadata doesn't name is refused at once
/// (`NOT_LEADER_OR_FOLLOWER`, no wait) and doesn't take the partition's
/// leadership: Metadata still names the same gateway, whose first produce
/// is then acknowledged on its first try. Before, the other gateway started
/// the partition's group, won its election, and the named gateway took the
/// leadership back about a second later, refusing the writes sent in
/// between. Passes trivially on one gateway (every partition is named
/// there).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a 3-gateway stack (tools/live/stack.sh up 3) with Kafka listeners; tools/live/README.md"]
async fn a_first_produce_elsewhere_leaves_the_partition_to_its_named_leader() {
    const DB: &str = "nonly_fe";
    let topic = format!("{DB}.fe");
    let mut conn = connect_gw(1, 30).await;
    let _ = conn
        .query_drop(format!("DROP STREAM {topic} IMMEDIATE"))
        .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut conn, &format!("CREATE DATABASE {DB}")).await;
    must(&mut conn, &format!("CREATE STREAM {topic} PARTITIONS 3")).await;
    let gateways: Vec<String> = (1..=3)
        .filter_map(|n| std::env::var(format!("SPRIG_LIVE_GW{n}_KAFKA")).ok())
        .filter(|a| !a.is_empty())
        .collect();
    let mut boot = kafka_conn(&gateways[0]).await;
    let named = partition_leaders(&mut boot, &topic, 3).await;
    println!("FE named leaders {named:?}");
    let mut seen = Vec::new();
    for (part, (leader, addr)) in (0..3).zip(&named) {
        // Another gateway than the one named, when there is one.
        let port = addr.rsplit_once(':').map(|(_, p)| p.to_owned());
        let Some(other) = gateways
            .iter()
            .find(|g| g.rsplit_once(':').map(|(_, p)| p.to_owned()) != port)
        else {
            continue;
        };
        let mut wrong = kafka_conn(other).await;
        let t = std::time::Instant::now();
        let refused = first_produce(&mut wrong, &topic, part).await;
        let took = t.elapsed();
        // For 1.5 s, Metadata keeps naming the same leader (before, the
        // other gateway won the election its write started within
        // milliseconds, and the named one took it back about a second
        // later).
        let mut named_after = Vec::new();
        for _ in 0..15 {
            let now = partition_leaders(&mut boot, &topic, 3).await;
            named_after.push(now[usize::try_from(part).unwrap()].0);
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        named_after.dedup();
        let mut right = kafka_conn(addr).await;
        let code = first_produce(&mut right, &topic, part).await;
        println!(
            "FE part={part} named={leader} wrong={other} refused={refused} took={took:?} \
             named_after={named_after:?} code_at_named={code}"
        );
        seen.push((
            refused,
            took < std::time::Duration::from_secs(1),
            named_after == [*leader],
            code,
        ));
    }
    let _ = conn
        .query_drop(format!("DROP STREAM {topic} IMMEDIATE"))
        .await;
    let _ = conn.query_drop(format!("DROP DATABASE {DB}")).await;
    for s in &seen {
        assert_eq!(
            *s,
            (6, true, true, 0),
            "(refused, at once, still named, acknowledged)"
        );
    }
}

/// Each partition's leader as Metadata at `c` names it: (broker id,
/// `host:port`); waits up to 10 s for every partition to have one.
async fn partition_leaders(
    c: &mut sprig_proto_kafka::client::Client<tokio::net::TcpStream>,
    topic: &str,
    partitions: usize,
) -> Vec<(i32, String)> {
    use sprig_proto_kafka::messages::{MetadataRequest, MetadataResponse, metadata_request};
    let req = MetadataRequest {
        topics: Some(vec![metadata_request::MetadataRequestTopic {
            name: Some(topic.to_owned()),
            ..Default::default()
        }]),
        ..Default::default()
    };
    let t = std::time::Instant::now();
    loop {
        let m: MetadataResponse = c.call(12, &req).await.unwrap();
        let brokers: std::collections::HashMap<i32, String> = m
            .brokers
            .iter()
            .map(|b| (b.node_id, format!("{}:{}", b.host, b.port)))
            .collect();
        let mut out = vec![None; partitions];
        for p in m.topics.iter().flat_map(|t| &t.partitions) {
            if let (Some(slot), Some(a)) = (
                out.get_mut(usize::try_from(p.partition_index).unwrap_or(usize::MAX)),
                brokers.get(&p.leader_id),
            ) {
                *slot = Some((p.leader_id, a.clone()));
            }
        }
        if out.iter().all(Option::is_some) {
            return out.into_iter().flatten().collect();
        }
        assert!(
            t.elapsed() < std::time::Duration::from_secs(10),
            "Metadata names no leader for some partition of {topic}: {out:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// One produce of value `v<part>` to `part` (version 7, as kafka-python
/// 2.0 sends it, `acks=-1`), sent once: its error code.
async fn first_produce(
    c: &mut sprig_proto_kafka::client::Client<tokio::net::TcpStream>,
    topic: &str,
    part: i32,
) -> i16 {
    use sprig_proto_kafka::messages::*;
    use sprig_proto_kafka::records::{Record, RecordBatch};
    let batch = RecordBatch {
        last_offset_delta: 0,
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
        records: vec![Record {
            offset_delta: 0,
            value: Some(format!("v{part}").into_bytes()),
            ..Record::default()
        }],
        ..RecordBatch::default()
    }
    .to_bytes()
    .unwrap();
    let req = ProduceRequest {
        acks: -1,
        timeout_ms: 10_000,
        topic_data: vec![produce_request::TopicProduceData {
            name: topic.to_owned(),
            partition_data: vec![produce_request::PartitionProduceData {
                index: part,
                records: Some(batch),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let r: ProduceResponse = c.call(7, &req).await.unwrap();
    r.responses[0].partition_responses[0].error_code
}

/// The error number of a failed statement (0 when it ran).
async fn errno_of(c: &mut Conn, q: &str) -> u16 {
    match c.query_drop(q).await {
        Ok(()) => 0,
        Err(mysql_async::Error::Server(e)) => e.code,
        Err(e) => panic!("{q}: {e}"),
    }
}

/// One text value of a one-row query.
async fn one(c: &mut Conn, q: &str) -> String {
    let v: Option<Option<String>> = c
        .query_first(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    v.flatten().unwrap_or_default()
}

/// The two SQL ports of gateway 1, MySQL's first.
const BOTH_PORTS: [&str; 2] = ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"];

/// SE1170 (F1 of the heavy client suites, P3 slice 2): `DESCRIBE`, `SHOW
/// COLUMNS`, `SHOW INDEX` and `EXPLAIN SELECT` of a table an engine
/// database doesn't have answer 1146 on both ports (3306 answered 39960
/// "needs MariaDB"; `SQLAlchemy`'s `has_table` reads `DESCRIBE`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn a_missing_table_is_1146_on_both_ports() {
    const DB: &str = "nonly_f1";
    let mut setup = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let _ = setup
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut setup, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut setup,
        &format!("CREATE TABLE {DB}.a (i INT PRIMARY KEY)"),
    )
    .await;
    for port in BOTH_PORTS {
        let mut c = connect(port).await;
        for q in [
            format!("DESCRIBE {DB}.nosuch"),
            format!("DESC `{DB}`.`nosuch`"),
            format!("DESCRIBE {DB}.nosuch i"),
            format!("SHOW COLUMNS FROM {DB}.nosuch"),
            format!("SHOW FULL COLUMNS FROM nosuch FROM {DB}"),
            format!("SHOW COLUMNS FROM {DB}.nosuch LIKE 'i'"),
            format!("SHOW INDEX FROM {DB}.nosuch"),
            format!("SHOW KEYS FROM nosuch IN {DB}"),
            format!("SHOW CREATE TABLE {DB}.nosuch"),
            format!("EXPLAIN {DB}.nosuch"),
            format!("EXPLAIN SELECT * FROM {DB}.nosuch"),
            format!("EXPLAIN FORMAT=JSON SELECT * FROM {DB}.nosuch"),
        ] {
            assert_eq!(errno_of(&mut c, &q).await, 1146, "{port}: {q}");
        }
        must(&mut c, &format!("USE {DB}")).await;
        assert_eq!(errno_of(&mut c, "DESCRIBE nosuch").await, 1146, "{port}");
        assert_eq!(errno_of(&mut c, "DESCRIBE a").await, 0, "{port}");
        assert_eq!(errno_of(&mut c, "SHOW INDEX FROM a").await, 0, "{port}");
        assert_eq!(
            errno_of(&mut c, "EXPLAIN SELECT * FROM a").await,
            0,
            "{port}"
        );
        drop(c.disconnect().await);
    }
    let _ = setup.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// SE1171 (F2): the MariaDB port keeps MariaDB's combination `sql_mode`s as
/// mariadb:11.8 shows them (`PyMySQL`'s and mysqlclient's test connections
/// set `ANSI,STRICT_TRANS_TABLES,TRADITIONAL`); `ORACLE` is refused naming
/// what it needs; a name it doesn't know is 1231. The MySQL port as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn mariadb_combination_sql_modes_are_kept() {
    let mut m = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(
        &mut m,
        "SET sql_mode = 'ANSI,STRICT_TRANS_TABLES,TRADITIONAL'",
    )
    .await;
    assert_eq!(errno_of(&mut m, "SET sql_mode = 'ORACLE'").await, 1231);
    drop(m.disconnect().await);
    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut c, "SET sql_mode = 'ANSI'").await;
    assert_eq!(
        one(&mut c, "SELECT @@sql_mode").await,
        "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ANSI"
    );
    // ANSI_QUOTES in force (PIPES_AS_CONCAT and REAL_AS_FLOAT aren't on the
    // engine yet, as members either: SE1171).
    assert_eq!(errno_of(&mut c, "SELECT \"nosuch\"").await, 1054);
    must(
        &mut c,
        "SET sql_mode = 'ANSI,STRICT_TRANS_TABLES,TRADITIONAL'",
    )
    .await;
    assert_eq!(
        one(&mut c, "SELECT @@sql_mode").await,
        "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ANSI,STRICT_TRANS_TABLES,\
         STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,\
         TRADITIONAL,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION"
    );
    must(&mut c, "SET sql_mode = traditional").await;
    assert_eq!(errno_of(&mut c, "SET sql_mode = 'ORACLE'").await, 39960);
    assert_eq!(errno_of(&mut c, "SET sql_mode = 'MAXDB'").await, 39960);
    assert_eq!(errno_of(&mut c, "SET sql_mode = 'ansi,bogus'").await, 1231);
    // Nothing changed by the refusals.
    assert!(
        one(&mut c, "SELECT @@sql_mode")
            .await
            .starts_with("STRICT_TRANS_TABLES,STRICT_ALL_TABLES")
    );
    must(&mut c, "SET sql_mode = 'DB2'").await;
    assert_eq!(
        one(&mut c, "SELECT @@sql_mode").await,
        "PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,DB2,NO_KEY_OPTIONS,NO_TABLE_OPTIONS,NO_FIELD_OPTIONS"
    );
    drop(c.disconnect().await);
}

/// SE1172 (F3): `SHOW [GLOBAL] STATUS LIKE 'Threads_connected'` has its row
/// on both ports (MySQL Connector/J reads it before every test), with the
/// other server-wide rows tools read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn status_has_the_rows_drivers_read() {
    for port in BOTH_PORTS {
        let mut c = connect(port).await;
        let other = connect(port).await;
        for q in [
            "SHOW STATUS LIKE 'Threads_connected'",
            "SHOW GLOBAL STATUS LIKE 'threads_connected'",
        ] {
            let rows: Vec<(String, String)> = c.query(q).await.unwrap();
            assert_eq!(rows.len(), 1, "{port}: {q}");
            assert!(
                rows[0].1.parse::<u64>().unwrap() >= 2,
                "{port}: two sessions open: {rows:?}"
            );
        }
        let rows: Vec<(String, String)> = c
            .query(
                "SHOW GLOBAL STATUS WHERE Variable_name IN ('Threads_running', 'Connections', \
                 'Max_used_connections', 'Uptime', 'Questions', 'Ssl_cipher')",
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 6, "{port}: {rows:?}");
        let auto: Vec<(String, String)> = c
            .query("SHOW VARIABLES LIKE 'auto_generate_certs'")
            .await
            .unwrap();
        assert_eq!(auto.len(), usize::from(port.ends_with("MYSQL")), "{port}");
        drop(other.disconnect().await);
        drop(c.disconnect().await);
    }
}

/// SE1173, SE1174 (F4): a `SET` list with `NAMES`, expressions, user
/// variables and the session tracking variables, as Rails' and MariaDB
/// Connector/J's connection set-up send them; each value computed from the
/// values before the statement, as both servers do; a failure sets nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn set_lists_as_drivers_send_them() {
    const DB: &str = "nonly_f4";
    let mut setup = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let _ = setup
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut setup, &format!("CREATE DATABASE {DB}")).await;
    for port in BOTH_PORTS {
        let mut c = connect(port).await;
        // Rails.
        must(
            &mut c,
            "SET NAMES utf8mb4,  @@SESSION.sql_mode = CONCAT(CONCAT(@@sql_mode, ',STRICT_ALL_TABLES'), \
             ',NO_AUTO_VALUE_ON_ZERO'), @@SESSION.sql_auto_is_null = 0, @@SESSION.wait_timeout = 2147483",
        )
        .await;
        let m = one(&mut c, "SELECT @@sql_mode").await;
        assert!(
            m.contains("STRICT_ALL_TABLES") && m.contains("NO_AUTO_VALUE_ON_ZERO"),
            "{port}: {m}"
        );
        assert_eq!(one(&mut c, "SELECT @@wait_timeout").await, "2147483");
        // MariaDB Connector/J.
        must(
            &mut c,
            "SET autocommit=1, NAMES utf8mb4 COLLATE utf8mb4_bin",
        )
        .await;
        assert_eq!(
            one(&mut c, "SELECT @@collation_connection").await,
            "utf8mb4_bin"
        );
        must(
            &mut c,
            "SET autocommit=1, session_track_schema=1, session_track_system_variables = \
             CONCAT(@@global.session_track_system_variables, ',auto_increment_increment')",
        )
        .await;
        assert!(
            one(&mut c, "SELECT @@session_track_system_variables")
                .await
                .contains("auto_increment_increment"),
            "{port}"
        );
        assert_eq!(one(&mut c, "SELECT @@session_track_schema").await, "1");
        // Every value from the values before the statement.
        must(
            &mut c,
            "SET @@session.sql_mode = 'STRICT_ALL_TABLES', @x = @@sql_mode",
        )
        .await;
        assert_ne!(
            one(&mut c, "SELECT @x").await,
            "STRICT_ALL_TABLES",
            "{port}"
        );
        must(&mut c, "SET @a = 1").await;
        must(&mut c, "SET @a = 5, @b = @a + 1").await;
        assert_eq!(one(&mut c, "SELECT @b").await, "2", "{port}");
        must(&mut c, "SET CHARACTER SET latin1").await;
        assert_eq!(one(&mut c, "SELECT @@character_set_client").await, "latin1");
        assert_eq!(
            one(&mut c, "SELECT @@character_set_connection").await,
            "utf8mb4"
        );
        assert_eq!(
            errno_of(&mut c, "SET session_track_schema = 'bogus'").await,
            1231,
            "{port}"
        );
        // A failed expression sets nothing.
        must(&mut c, "SET autocommit = 1").await;
        assert_eq!(
            errno_of(
                &mut c,
                &format!("SET autocommit = 0, sql_auto_is_null = (SELECT x FROM {DB}.nosuch)")
            )
            .await,
            1146,
            "{port}"
        );
        assert_eq!(one(&mut c, "SELECT @@autocommit").await, "1", "{port}");
        drop(c.disconnect().await);
    }
    let _ = setup.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// `type`, `key` and `rows` of a one-table `EXPLAIN SELECT`, as text.
async fn access_of(c: &mut Conn, q: &str) -> (String, String, String) {
    let rows: Vec<mysql_async::Row> = c
        .query(format!("EXPLAIN {q}"))
        .await
        .unwrap_or_else(|e| panic!("EXPLAIN {q}: {e}"));
    assert_eq!(rows.len(), 1, "EXPLAIN {q}");
    let text = |name: &str| {
        rows[0]
            .get_opt::<Option<String>, _>(name)
            .and_then(Result::ok)
            .flatten()
            .unwrap_or_default()
    };
    (text("type"), text("key"), text("rows"))
}

/// The first column of every row of a query, as text.
async fn column0(c: &mut Conn, q: &str) -> Vec<String> {
    let rows: Vec<Option<String>> = c.query(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
    rows.into_iter().map(Option::unwrap_or_default).collect()
}

/// SE1206 (p1-hexkey): a bare hex literal (`X'..'`, `0x..`) compared with a
/// `VARBINARY` or `BINARY` key is a binary string, so `=` is a point of the
/// key and `IN` and ranges are ranges of it, as `_binary X'..'` was (the
/// key guards of SE1191 read every key per check before). Where it meets a
/// number it stays a number: same rows, no key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn hex_literals_are_points_on_binary_keys() {
    const DB: &str = "nonly_hexkey";
    let mut setup = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let _ = setup
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut setup, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut setup,
        &format!(
            "CREATE TABLE {DB}.t (k VARBINARY(16) PRIMARY KEY, b BINARY(2), n INT, \
             UNIQUE KEY uq_b (b), KEY k_n (n))"
        ),
    )
    .await;
    // Keys 0x0001 to 0x00C8 (n = 1001 to 1200), then '1' (0x31, n 49) and
    // '49' (0x3439, n 50): as numbers both '49' and X'31' are 49.
    let mut vals: Vec<String> = (1..=200u32)
        .map(|i| format!("(X'{i:04X}', X'{i:04X}', {})", 1000 + i))
        .collect();
    vals.push("('1', '1x', 49)".into());
    vals.push("('49', NULL, 50)".into());
    must(
        &mut setup,
        &format!("INSERT INTO {DB}.t VALUES {}", vals.join(", ")),
    )
    .await;
    for port in BOTH_PORTS {
        let mut c = connect(port).await;
        must(&mut c, &format!("USE {DB}")).await;
        for q in [
            "SELECT n FROM t WHERE k = X'0007'",
            "SELECT n FROM t WHERE k = 0x0007",
            "SELECT n FROM t WHERE X'0007' = k",
            "SELECT n FROM t WHERE k IN (X'0007')",
            "SELECT n FROM t WHERE k = _binary X'0007'",
        ] {
            assert_eq!(column0(&mut c, q).await, ["1007"], "{port}: {q}");
            let (ty, key, rows) = access_of(&mut c, q).await;
            assert_eq!(
                (ty.as_str(), key.as_str(), rows.as_str()),
                ("const", "PRIMARY", "1"),
                "{port}: {q}"
            );
        }
        let q = "SELECT n FROM t WHERE b = X'000A'";
        assert_eq!(column0(&mut c, q).await, ["1010"], "{port}: {q}");
        let (ty, key, _) = access_of(&mut c, q).await;
        assert_eq!(
            (ty.as_str(), key.as_str()),
            ("const", "uq_b"),
            "{port}: {q}"
        );
        // A list and ranges of the key.
        for (q, want) in [
            (
                "SELECT n FROM t WHERE k IN (X'0003', 0x0001, X'0002', X'0FFF')",
                vec!["1001", "1002", "1003"],
            ),
            (
                "SELECT n FROM t WHERE k BETWEEN X'00C6' AND 0x00C8",
                vec!["1198", "1199", "1200"],
            ),
            ("SELECT n FROM t WHERE k > X'3000'", vec!["49", "50"]),
            ("SELECT n FROM t WHERE k IN (X'31', 'zz')", vec!["49"]),
        ] {
            assert_eq!(column0(&mut c, q).await, want, "{port}: {q}");
            let (ty, key, rows) = access_of(&mut c, q).await;
            assert_eq!(
                (ty.as_str(), key.as_str()),
                ("range", "PRIMARY"),
                "{port}: {q}"
            );
            let rows: u64 = rows.parse().unwrap_or(u64::MAX);
            assert!(rows <= 10, "{port}: {q}: {rows} rows");
        }
        // A number context (a list with a NULL or a number, arithmetic, a
        // number column): the rows each server gives (SE1208, which also
        // has the reasons; `hex_and_byte_strings_beside_numbers` has more).
        let my = port == "SPRIG_LIVE_GW1_MYSQL";
        for (q, want) in [
            ("SELECT n FROM t WHERE k IN (X'31', NULL)", vec!["49"]),
            ("SELECT n FROM t WHERE k IN (X'31', 7)", vec!["49"]),
            (
                "SELECT n FROM t WHERE k = X'31' + 0",
                vec![if my { "50" } else { "49" }],
            ),
            (
                "SELECT n FROM t WHERE n = X'31'",
                if my { vec!["49"] } else { vec![] },
            ),
        ] {
            assert_eq!(column0(&mut c, q).await, want, "{port}: {q}");
            let q = format!("{q} ORDER BY n");
            assert_eq!(column0(&mut c, &q).await, want, "{port}: {q}");
        }
        drop(c.disconnect().await);
    }
    let _ = setup.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// SE1208 (p1-hexnum): a hex literal or a byte string column beside a
/// number gives the rows each server gives (mysql:8.4.11 on the MySQL
/// port, mariadb:11.8.9 on the MariaDB port, asked with the same table).
/// A list compares item by item; a `VARBINARY`, `BINARY` or `BLOB`
/// column's number is its text's ('49' is 49, 0x0031 is 0); MariaDB reads
/// `X'..'` as text ('1' is 1) where MySQL, and both for `0x..`, read the
/// bytes (0x31 is 49). The gateway's own short path used to read the
/// column's bytes as a number too, and sprig-exec made a list with a
/// `NULL` or a number item a number comparison.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn hex_and_byte_strings_beside_numbers() {
    const DB: &str = "nonly_hexnum";
    let mut setup = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let _ = setup
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut setup, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut setup,
        &format!(
            "CREATE TABLE {DB}.t (k VARBINARY(16) PRIMARY KEY, b BINARY(2), n INT, \
             UNIQUE KEY uq_b (b), KEY k_n (n))"
        ),
    )
    .await;
    must(
        &mut setup,
        &format!("CREATE TABLE {DB}.tb (k BINARY(2) PRIMARY KEY, n INT)"),
    )
    .await;
    must(
        &mut setup,
        &format!("CREATE TABLE {DB}.tl (id INT PRIMARY KEY AUTO_INCREMENT, k BLOB, n INT)"),
    )
    .await;
    // Keys 0x0001 to 0x00C8 (n 1001 to 1200), '1' (n 49) and '49' (n 50).
    let mut rows: Vec<(String, String)> = (1..=200u32)
        .map(|i| (format!("X'{i:04X}'"), (1000 + i).to_string()))
        .collect();
    rows.push(("'1'".into(), "49".into()));
    rows.push(("'49'".into(), "50".into()));
    let t: Vec<String> = rows
        .iter()
        .map(|(k, n)| {
            let b = match n.as_str() {
                "49" => "'1x'".to_owned(),
                "50" => "NULL".to_owned(),
                _ => k.clone(),
            };
            format!("({k}, {b}, {n})")
        })
        .collect();
    must(
        &mut setup,
        &format!("INSERT INTO {DB}.t VALUES {}", t.join(", ")),
    )
    .await;
    let tb: Vec<String> = rows.iter().map(|(k, n)| format!("({k}, {n})")).collect();
    must(
        &mut setup,
        &format!("INSERT INTO {DB}.tb VALUES {}", tb.join(", ")),
    )
    .await;
    let tl: Vec<String> = rows.iter().map(|(k, n)| format!("({k}, {n})")).collect();
    must(
        &mut setup,
        &format!("INSERT INTO {DB}.tl (k, n) VALUES {}", tl.join(", ")),
    )
    .await;
    let below_1010: Vec<String> = std::iter::once("50".to_owned())
        .chain((1001..=1009).map(|n: u32| n.to_string()))
        .collect();
    let below_1010: Vec<&str> = below_1010.iter().map(String::as_str).collect();
    for port in BOTH_PORTS {
        let my = port == "SPRIG_LIVE_GW1_MYSQL";
        // (statement, MySQL's rows, MariaDB's rows)
        let cases: Vec<(&str, Vec<&str>, Vec<&str>)> = vec![
            (
                "SELECT n FROM t WHERE k IN (X'31', NULL)",
                vec!["49"],
                vec!["49"],
            ),
            (
                "SELECT n FROM t WHERE k IN (X'31', 7)",
                vec!["49"],
                vec!["49"],
            ),
            (
                "SELECT n FROM t WHERE k = X'31' + 0",
                vec!["50"],
                vec!["49"],
            ),
            ("SELECT n FROM t WHERE k = X'31'", vec!["49"], vec!["49"]),
            ("SELECT n FROM t WHERE k IN (X'31')", vec!["49"], vec!["49"]),
            (
                "SELECT n FROM t WHERE k IN (X'31', X'32')",
                vec!["49"],
                vec!["49"],
            ),
            ("SELECT n FROM t WHERE k > X'31'", vec!["50"], vec!["50"]),
            ("SELECT n FROM t WHERE k = 0x31", vec!["49"], vec!["49"]),
            (
                "SELECT n FROM tb WHERE k = X'31' + 0",
                vec!["50"],
                vec!["49"],
            ),
            (
                "SELECT n FROM tl WHERE k = X'31' + 0",
                vec!["50"],
                vec!["49"],
            ),
            (
                "SELECT n FROM t WHERE k BETWEEN X'31' AND 7",
                vec![],
                vec!["49"],
            ),
            ("SELECT n FROM t WHERE n = X'31'", vec!["49"], vec![]),
            ("SELECT n FROM t WHERE n = 0x31", vec!["49"], vec!["49"]),
            ("SELECT n FROM t WHERE k = 49", vec!["50"], vec!["50"]),
            (
                "SELECT n FROM t WHERE k IN (49, NULL)",
                vec!["50"],
                vec!["50"],
            ),
            ("SELECT n FROM t WHERE k = 49e0", vec!["50"], vec!["50"]),
            ("SELECT n FROM t WHERE k = 1.0", vec!["49"], vec!["49"]),
            (
                "SELECT n FROM t WHERE k IN (X'0007', 49)",
                vec!["50", "1007"],
                vec!["50", "1007"],
            ),
            ("SELECT n FROM t WHERE k BETWEEN 0x31 AND 7", vec![], vec![]),
            ("SELECT n FROM t WHERE k = 0x31 + 0", vec!["50"], vec!["50"]),
            (
                "SELECT n FROM t WHERE k = b'110001' + 0",
                vec!["50"],
                vec!["50"],
            ),
            (
                "SELECT n FROM t WHERE k = _binary '1' + 0",
                vec!["49"],
                vec!["49"],
            ),
            (
                "SELECT n FROM t WHERE k <=> X'31' + 0",
                vec!["50"],
                vec!["49"],
            ),
            ("SELECT n FROM t WHERE k = X'3439' + 0", vec![], vec!["50"]),
            (
                "SELECT n FROM t WHERE n IN (X'31', NULL)",
                vec!["49"],
                vec![],
            ),
            ("SELECT n FROM t WHERE n IN (X'31', 7)", vec!["49"], vec![]),
            ("SELECT n FROM t WHERE n = X'31' + 0", vec!["49"], vec![]),
            (
                "SELECT n FROM t WHERE n BETWEEN X'31' AND X'32'",
                vec!["49", "50"],
                vec![],
            ),
            (
                "SELECT n FROM t WHERE n BETWEEN X'31' AND 0x32",
                vec!["49", "50"],
                vec!["49", "50"],
            ),
            (
                "SELECT n FROM t WHERE k NOT IN (X'31', 7) AND n < 1010",
                below_1010.clone(),
                below_1010.clone(),
            ),
            (
                "SELECT n FROM t WHERE b IN (X'3178', 7)",
                vec!["49"],
                vec!["49"],
            ),
            ("SELECT n FROM t WHERE b = X'31' + 0", vec![], vec!["49"]),
            (
                "SELECT n FROM t WHERE (CASE k WHEN X'31' THEN 1 WHEN 7 THEN 2 END) IS NOT NULL",
                vec!["49"],
                vec!["49"],
            ),
        ];
        let mut c = connect(port).await;
        must(&mut c, &format!("USE {DB}")).await;
        for (q, mysql, maria) in cases {
            let want = if my { mysql } else { maria };
            // As written (the gateway's own one-table path where it takes
            // the shape), and with an ORDER BY that only the planner runs.
            let mut got = column0(&mut c, q).await;
            got.sort_by_key(|n| n.parse::<i64>().unwrap_or(i64::MAX));
            assert_eq!(got, want, "{port}: {q}");
            let q = format!("{q} ORDER BY n");
            assert_eq!(column0(&mut c, &q).await, want, "{port}: {q}");
        }
        for (q, mysql, maria) in [
            ("SELECT X'31' + 0", "49", "1"),
            ("SELECT 0x31 + 0", "49", "49"),
            ("SELECT X'0007' + 0", "7", "0"),
        ] {
            let want = if my { mysql } else { maria };
            assert_eq!(one(&mut c, q).await, want, "{port}: {q}");
        }
        // A `?` bound to a number: the key as its text's number.
        let got: Vec<i64> = c
            .exec("SELECT n FROM t WHERE k = ?", (49i64,))
            .await
            .unwrap_or_else(|e| panic!("{port}: k = ?: {e}"));
        assert_eq!(got, [50], "{port}: k = ? (49)");
        let got: Vec<i64> = c
            .exec("SELECT n FROM t WHERE k IN (X'31', ?)", (7i64,))
            .await
            .unwrap_or_else(|e| panic!("{port}: k IN (X'31', ?): {e}"));
        assert_eq!(got, [49], "{port}: k IN (X'31', ?) (7)");
        let got: Vec<i64> = c
            .exec("SELECT n FROM t WHERE k = ?", ("49",))
            .await
            .unwrap_or_else(|e| panic!("{port}: k = ?: {e}"));
        assert_eq!(got, [50], "{port}: k = ? ('49')");
        drop(c.disconnect().await);
    }
    let _ = setup.query_drop(format!("DROP DATABASE {DB}")).await;
}

// ---- JavaScript triggers on queues ------------------------------------------------

/// The messages of `SHOW WARNINGS`.
async fn warning_messages(c: &mut Conn) -> Vec<String> {
    let rows: Vec<(String, u32, String)> = c.query("SHOW WARNINGS").await.unwrap();
    rows.into_iter().map(|(_, _, m)| m).collect()
}

/// `CREATE TRIGGER ... ON QUEUE ... LANGUAGE javascript` on an engine
/// database deploys in the engine tier: the deploy reached for a MariaDB
/// `sprig_ctl` connection to compile the code there (the placeholder
/// cluster). With a worker (`SPRIG_LIVE_WORKER=1`), the trigger then runs
/// each message once, acknowledging it with its writes, and a message that
/// always fails leaves the queue after its attempts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_AMQP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD (SPRIG_LIVE_WORKER=1 for the runs); tools/live/README.md"]
async fn javascript_queue_triggers_run_on_the_engine() {
    use lapin::options::QueueDeclareOptions;
    use lapin::types::FieldTable;
    const DB: &str = "nonly_qjs";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let _ = c
        .query_drop(format!("DROP TRIGGER IF EXISTS {DB}.work"))
        .await;
    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut c,
        &format!("CREATE TABLE {DB}.done (id BIGINT AUTO_INCREMENT PRIMARY KEY, n INT NOT NULL)"),
    )
    .await;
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
    ch.queue_declare(
        "jobs".into(),
        QueueDeclareOptions {
            durable: true,
            ..QueueDeclareOptions::default()
        },
        FieldTable::default(),
    )
    .await
    .unwrap();
    let create = format!(
        r"CREATE TRIGGER {DB}.work ON QUEUE {DB}.jobs LANGUAGE javascript AS $$
export default function (ctx) {{
  const b = JSON.parse(ctx.message.body);
  if (b.fail) throw new Error('job ' + b.n + ' always fails');
  db.exec('INSERT INTO {DB}.done (n) VALUES (?)', [b.n]);
}}
$$"
    );
    let started = std::time::Instant::now();
    must(&mut c, &create).await;
    let notes = warning_messages(&mut c).await;
    println!(
        "CREATE TRIGGER ON QUEUE ({:?}): {notes:#?}",
        started.elapsed()
    );
    assert!(
        notes.iter().any(|m| m.ends_with(": tier engine")),
        "an engine database's trigger is in the engine tier: {notes:?}"
    );
    assert!(
        !notes.iter().any(|m| m.contains("tier mariadb")),
        "{notes:?}"
    );
    // SPRIG_TIER = 'mariadb' can't be met on the engine.
    let e = c
        .query_drop(format!(
            r"CREATE OR REPLACE TRIGGER {DB}.work2 ON QUEUE {DB}.jobs LANGUAGE javascript
WITH (SPRIG_TIER = 'mariadb') AS $$
export default function (ctx) {{ db.exec('INSERT INTO {DB}.done (n) VALUES (?)', [0]); }}
$$"
        ))
        .await
        .expect_err("SPRIG_TIER = 'mariadb' on an engine database");
    println!("SPRIG_TIER = 'mariadb': {e}");
    assert!(e.to_string().contains("39868"), "{e}");
    if std::env::var("SPRIG_LIVE_WORKER").as_deref() == Ok("1") {
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        for i in 0..6 {
            let body = if i == 4 {
                format!(r#"{{"n": {i}, "fail": true}}"#)
            } else {
                format!(r#"{{"n": {i}}}"#)
            };
            must(
                &mut c,
                &format!("CALL sprig.mq_publish('', 'jobs', '{body}', NULL, 1, '{DB}')"),
            )
            .await;
        }
        let end = std::time::Instant::now() + std::time::Duration::from_secs(90);
        let (mut done, mut left) = (0u64, u64::MAX);
        while std::time::Instant::now() < end {
            done = c
                .query_first(format!("SELECT COUNT(*) FROM {DB}.done"))
                .await
                .unwrap()
                .unwrap_or(0);
            let row: Option<(u64, u64)> = c
                .query_first(format!("CALL sprig.mq_info('jobs', '{DB}')"))
                .await
                .ok()
                .flatten()
                .map(|(r, u, _): (u64, u64, u64)| (r, u));
            left = row.map_or(u64::MAX, |(r, u)| r + u);
            if done >= 5 && left == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        println!("runs: {done} rows written, {left} messages left");
        assert_eq!((done, left), (5, 0), "5 messages ran, the failing one left");
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let distinct: u64 = c
            .query_first(format!("SELECT COUNT(DISTINCT n) FROM {DB}.done"))
            .await
            .unwrap()
            .unwrap_or(0);
        let rows: u64 = c
            .query_first(format!("SELECT COUNT(*) FROM {DB}.done"))
            .await
            .unwrap()
            .unwrap_or(0);
        assert_eq!(
            (rows, distinct),
            (5, 5),
            "each message ran once, the failing one never"
        );
    } else {
        println!("no worker (SPRIG_LIVE_WORKER != 1): the runs aren't checked");
    }
    drop(conn.close(200, "done".into()).await);
    let _ = c
        .query_drop(format!("DROP TRIGGER IF EXISTS {DB}.work"))
        .await;
    let _ = c.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// SE1312 (p1-hexstore): a byte string stored in a number column. Both
/// servers store a binary string (`_binary '..'`, `UNHEX(..)`, a
/// `VARBINARY` or `BLOB` column) as its text's number ('1' is 1) and a
/// hexadecimal or bit literal (`0x31`, `b'110001'`) as its bytes' number
/// (49); MySQL 8.4 reads `X'31'` as `0x31`, MariaDB 11.8 as `_binary X'31'`
/// (it stores 1). The gateway stored the bytes' number for every byte
/// string on both ports. Answers from mysql:8.4.13 and mariadb:11.8.10.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn byte_strings_stored_in_number_columns() {
    const DB: &str = "nonly_hexstore";
    let mut setup = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let _ = setup
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut setup, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut setup,
        &format!(
            "CREATE TABLE {DB}.t (id INT PRIMARY KEY, i INT, d DECIMAL(10,2), f DOUBLE, \
             y YEAR, u BIGINT UNSIGNED)"
        ),
    )
    .await;
    must(
        &mut setup,
        &format!("CREATE TABLE {DB}.src (id INT PRIMARY KEY, vb VARBINARY(20), bl BLOB)"),
    )
    .await;
    must(
        &mut setup,
        &format!(
            "INSERT INTO {DB}.src VALUES (1, '1', '1'), (2, '1A', '1A'), (3, 'A', 'A'), \
             (4, X'0007', X'0007')"
        ),
    )
    .await;
    for port in BOTH_PORTS {
        let my = port == "SPRIG_LIVE_GW1_MYSQL";
        let mut c = connect(port).await;
        must(&mut c, &format!("USE {DB}")).await;
        must(&mut c, "SET SESSION sql_mode = ''").await;
        // (statement, column read, MySQL's value and warnings, MariaDB's)
        let cases: Vec<(&str, &str, (&str, &[u16]), (&str, &[u16]))> = vec![
            (
                "INSERT INTO t (id, i) VALUES (1, X'31')",
                "i",
                ("49", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, 0x31)",
                "i",
                ("49", &[]),
                ("49", &[]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, b'110001')",
                "i",
                ("49", &[]),
                ("49", &[]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, _binary '1')",
                "i",
                ("1", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, _binary X'31')",
                "i",
                ("1", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, UNHEX('31'))",
                "i",
                ("1", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, X'41')",
                "i",
                ("65", &[]),
                ("0", &[1366]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, X'3141')",
                "i",
                ("12609", &[]),
                ("1", &[1265]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, _binary ' 10 ')",
                "i",
                ("10", &[1265]),
                ("10", &[1265]),
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, X'')",
                "i",
                ("0", &[]),
                ("0", &[1366]),
            ),
            (
                "INSERT INTO t (id, i) SELECT 1, X'31'",
                "i",
                ("49", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, i) SELECT 1, vb FROM src WHERE id = 1",
                "i",
                ("1", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, i) SELECT 1, bl FROM src WHERE id = 3",
                "i",
                ("0", &[1366]),
                ("0", &[1366]),
            ),
            (
                "REPLACE INTO t (id, i) VALUES (1, X'31')",
                "i",
                ("49", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, y) VALUES (1, X'31')",
                "y",
                ("2049", &[]),
                ("2001", &[]),
            ),
            (
                "INSERT INTO t (id, d) VALUES (1, X'312E35')",
                "d",
                ("3223093.00", &[]),
                ("1.50", &[]),
            ),
            (
                "INSERT INTO t (id, u) VALUES (1, X'31')",
                "u",
                ("49", &[]),
                ("1", &[]),
            ),
            (
                "INSERT INTO t (id, f) VALUES (1, 0xFFFFFFFFFFFFFFFF)",
                "f",
                ("9.223372036854776e18", &[1264]),
                ("1.8446744073709552e19", &[]),
            ),
            (
                "INSERT INTO t (id, d) VALUES (1, 0x010000000000000000)",
                "d",
                ("99999999.99", &[1264]),
                ("99999999.99", &[1264]),
            ),
        ];
        // Each as written, then as an UPDATE, an upsert and a multi-table
        // UPDATE of an existing row where it has a single value.
        for (q, col, mysql, maria) in &cases {
            let (want, codes) = if my { mysql } else { maria };
            must(&mut c, "DELETE FROM t").await;
            must(&mut c, q).await;
            let w: Vec<(String, u16, String)> = c.query("SHOW WARNINGS").await.unwrap();
            let got_codes: Vec<u16> = w.iter().map(|r| r.1).collect();
            let got = one(&mut c, &format!("SELECT {col} FROM t")).await;
            assert_eq!(
                (got.as_str(), got_codes.as_slice()),
                (*want, *codes),
                "{port}: {q}"
            );
            let Some(v) = q
                .strip_prefix(&format!("INSERT INTO t (id, {col}) VALUES (1, "))
                .and_then(|v| v.strip_suffix(')'))
            else {
                continue;
            };
            for w in [
                format!("UPDATE t SET {col} = {v}"),
                format!(
                    "INSERT INTO t (id, {col}) VALUES (1, NULL) ON DUPLICATE KEY UPDATE {col} = {v}"
                ),
                format!("UPDATE t, src SET t.{col} = {v} WHERE src.id = 1"),
            ] {
                must(&mut c, "DELETE FROM t").await;
                must(&mut c, "INSERT INTO t (id) VALUES (1)").await;
                must(&mut c, &w).await;
                let got = one(&mut c, &format!("SELECT {col} FROM t")).await;
                assert_eq!(got, *want, "{port}: {w}");
            }
        }
        // A byte string column's value: text on both ports, through the
        // one-table path and a subquery.
        for (q, want) in [
            ("UPDATE t, src SET t.i = src.vb WHERE src.id = 2", "1"),
            ("UPDATE t SET i = (SELECT bl FROM src WHERE id = 1)", "1"),
            ("UPDATE t SET i = (SELECT 0x31)", "49"),
            ("UPDATE t SET i = CONCAT(X'31')", "1"),
        ] {
            must(&mut c, "DELETE FROM t").await;
            must(&mut c, "INSERT INTO t (id) VALUES (1)").await;
            must(&mut c, q).await;
            assert_eq!(one(&mut c, "SELECT i FROM t").await, want, "{port}: {q}");
        }
        // A function's result: a binary string on MySQL, a hexadecimal
        // literal on MariaDB when its arguments all are; a union's column:
        // a binary string on both.
        for (q, at, mysql, maria) in [
            (
                "INSERT INTO t (id, i) VALUES (1, COALESCE(0x31))",
                1,
                "1",
                "49",
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, IF(1, 0x31, 0x32))",
                1,
                "1",
                "49",
            ),
            (
                "INSERT INTO t (id, i) SELECT 1, COALESCE(0x31)",
                1,
                "1",
                "49",
            ),
            (
                "INSERT INTO t (id, i) SELECT 1, (SELECT COALESCE(0x31))",
                1,
                "1",
                "49",
            ),
            (
                "INSERT INTO t (id, i) SELECT 1, (SELECT 0x31)",
                1,
                "49",
                "49",
            ),
            (
                "INSERT INTO t (id, i) SELECT 1, 0x31 UNION ALL SELECT 2, 0x32",
                2,
                "2",
                "2",
            ),
            (
                "INSERT INTO t (id, i) SELECT id, 0x31 FROM (SELECT 1 AS id) d",
                1,
                "49",
                "49",
            ),
        ] {
            must(&mut c, "DELETE FROM t").await;
            must(&mut c, q).await;
            let got = one(&mut c, &format!("SELECT i FROM t WHERE id = {at}")).await;
            assert_eq!(got, if my { mysql } else { maria }, "{port}: {q}");
        }
        for q in [
            "UPDATE t SET i = COALESCE(0x31)",
            "UPDATE t, src SET t.i = COALESCE(0x31) WHERE src.id = 1",
            "UPDATE t SET i = (SELECT COALESCE(0x31))",
        ] {
            must(&mut c, "DELETE FROM t").await;
            must(&mut c, "INSERT INTO t (id) VALUES (1)").await;
            must(&mut c, q).await;
            let want = if my { "1" } else { "49" };
            assert_eq!(one(&mut c, "SELECT i FROM t").await, want, "{port}: {q}");
        }
        // The binary string's bytes in the message.
        must(&mut c, "DELETE FROM t").await;
        must(&mut c, "INSERT INTO t (id, i) VALUES (1, _binary X'0007')").await;
        let w: Vec<(String, u16, String)> = c.query("SHOW WARNINGS").await.unwrap();
        let col = if my {
            "'i'".to_owned()
        } else {
            format!("`{DB}`.`t`.`i`")
        };
        assert_eq!(
            w.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
            [format!(
                "Incorrect integer value: '\\x00\\x07' for column {col} at row 1"
            )],
            "{port}: _binary X'0007'"
        );
        // A `DEFAULT X'31'` on a number column (the table made on this port).
        let dt = if my { "d_my" } else { "d_ma" };
        must(
            &mut c,
            &format!("CREATE TABLE {dt} (id INT PRIMARY KEY, v INT DEFAULT X'31')"),
        )
        .await;
        must(&mut c, &format!("INSERT INTO {dt} (id) VALUES (1)")).await;
        assert_eq!(
            one(&mut c, &format!("SELECT v FROM {dt}")).await,
            if my { "49" } else { "1" },
            "{port}: DEFAULT X'31'"
        );
        // Strict mode: the warning is the statement's error.
        must(&mut c, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'").await;
        must(&mut c, "DELETE FROM t").await;
        let r = c
            .query_drop("INSERT INTO t (id, i) VALUES (1, X'41')")
            .await;
        if my {
            assert!(r.is_ok(), "{port}: strict X'41': {r:?}");
            assert_eq!(
                one(&mut c, "SELECT i FROM t").await,
                "65",
                "{port}: strict X'41'"
            );
        } else {
            let e = r.expect_err("3307: strict X'41' must fail");
            assert!(e.to_string().contains("1366"), "{port}: strict X'41': {e}");
        }
        let r = c
            .query_drop("INSERT INTO t (id, i) VALUES (2, _binary 'A')")
            .await;
        let e = r.expect_err("strict _binary 'A' must fail");
        assert!(
            e.to_string().contains("1366"),
            "{port}: strict _binary 'A': {e}"
        );
        drop(c.disconnect().await);
    }
    let _ = setup.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// SE1470, SE1472 (p1-hexstore2): a byte string of any form stored into an
/// `ENUM`, `SET`, `DATE`, `TIME` or `DATETIME` column is read as its text
/// on both servers (`X'3230323030313032'` is the date 2020-01-02; the
/// gateway read the bytes' number); and an `INSERT ... VALUES` or `ON
/// DUPLICATE KEY UPDATE` value that is a scalar subquery runs (it was
/// 39960), its byte string read as the subquery's column gives it.
/// Answers from mysql:8.4.13 and mariadb:11.8.10.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn byte_strings_into_dates_and_members_and_subquery_values() {
    const DB: &str = "nonly_hexstore2";
    let mut setup = connect("SPRIG_LIVE_GW1_MARIADB").await;
    let _ = setup
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    must(&mut setup, &format!("CREATE DATABASE {DB}")).await;
    must(
        &mut setup,
        &format!(
            "CREATE TABLE {DB}.t (id INT PRIMARY KEY, e ENUM('1','2','49','A',''), \
             s SET('1','2','49','A'), d DATE, tm TIME, dt DATETIME, i INT)"
        ),
    )
    .await;
    must(
        &mut setup,
        &format!("CREATE TABLE {DB}.src (id INT PRIMARY KEY, vb VARBINARY(20))"),
    )
    .await;
    must(
        &mut setup,
        &format!("INSERT INTO {DB}.src VALUES (1, '1'), (2, '1'), (3, '20200102')"),
    )
    .await;
    must(
        &mut setup,
        &format!("CREATE TABLE {DB}.b (id INT PRIMARY KEY, v BIT(8))"),
    )
    .await;
    must(
        &mut setup,
        &format!("INSERT INTO {DB}.b VALUES (1, b'101')"),
    )
    .await;
    for port in BOTH_PORTS {
        let mut c = connect(port).await;
        must(&mut c, &format!("USE {DB}")).await;
        must(&mut c, "SET SESSION sql_mode = ''").await;
        // (statement, column read, value, warnings), the same on both servers.
        let cases: [(&str, &str, &str, &[u16]); 12] = [
            ("INSERT INTO t (id, e) VALUES (1, X'31')", "e", "1", &[]),
            ("INSERT INTO t (id, e) VALUES (1, 0x41)", "e", "A", &[]),
            (
                "INSERT INTO t (id, s) VALUES (1, 0x312C32)",
                "s",
                "1,2",
                &[],
            ),
            (
                "INSERT INTO t (id, d) VALUES (1, X'3230323030313032')",
                "d",
                "2020-01-02",
                &[],
            ),
            (
                "INSERT INTO t (id, d) VALUES (1, 0x31)",
                "d",
                "0000-00-00",
                &[1265],
            ),
            (
                "INSERT INTO t (id, tm) VALUES (1, _binary '10')",
                "tm",
                "00:00:10",
                &[],
            ),
            (
                "INSERT INTO t (id, dt) VALUES (1, 0x3230323030313032)",
                "dt",
                "2020-01-02 00:00:00",
                &[],
            ),
            (
                "INSERT INTO t (id, d) SELECT 1, vb FROM src WHERE id = 3",
                "d",
                "2020-01-02",
                &[],
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, (SELECT vb FROM src WHERE id = 1))",
                "i",
                "1",
                &[],
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, (SELECT 0x31))",
                "i",
                "49",
                &[],
            ),
            (
                "REPLACE INTO t (id, d) VALUES (1, (SELECT vb FROM src WHERE id = 3))",
                "d",
                "2020-01-02",
                &[],
            ),
            (
                "INSERT INTO t (id, i) VALUES (1, 5) ON DUPLICATE KEY UPDATE i = (SELECT vb FROM src WHERE id = 1)",
                "i",
                "5",
                &[],
            ),
        ];
        for (q, col, want, codes) in cases {
            must(&mut c, "DELETE FROM t").await;
            must(&mut c, q).await;
            let w: Vec<(String, u16, String)> = c.query("SHOW WARNINGS").await.unwrap();
            let got_codes: Vec<u16> = w.iter().map(|r| r.1).collect();
            let got = one(&mut c, &format!("SELECT {col} FROM t")).await;
            assert_eq!(
                (got.as_str(), got_codes.as_slice()),
                (want, codes),
                "{port}: {q}"
            );
        }
        // The upsert's subquery when the key is taken.
        must(&mut c, "DELETE FROM t").await;
        must(&mut c, "INSERT INTO t (id, i) VALUES (1, 7)").await;
        must(
            &mut c,
            "INSERT INTO t (id, i) VALUES (1, 5) ON DUPLICATE KEY UPDATE i = (SELECT vb FROM src WHERE id = 1)",
        )
        .await;
        assert_eq!(one(&mut c, "SELECT i FROM t").await, "1", "{port}");
        // A subquery of more than one row: 1242, nothing written.
        must(&mut c, "DELETE FROM t").await;
        let r = c
            .query_drop("INSERT INTO t (id, i) VALUES (1, (SELECT vb FROM src WHERE id < 3))")
            .await;
        assert!(
            matches!(&r, Err(mysql_async::Error::Server(e)) if e.code == 1242),
            "{port}: {r:?}"
        );
        assert_eq!(one(&mut c, "SELECT COUNT(*) FROM t").await, "0", "{port}");
        // A `BIT` column in arithmetic reads as its number (SE1473; it was
        // 39960).
        for (q, want) in [
            ("SELECT v + 0 FROM b", "5"),
            ("SELECT v * 2 FROM b", "10"),
            ("SELECT -v FROM b", "-5"),
            ("SELECT SUM(v + 0) FROM b", "5"),
        ] {
            assert_eq!(one(&mut c, q).await, want, "{port}: {q}");
        }
    }
    let _ = setup.query_drop(format!("DROP DATABASE {DB}")).await;
}
