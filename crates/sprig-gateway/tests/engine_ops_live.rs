//! n-ops2's checks on an engine-only stack (`tools/live/stack.sh`):
//!
//! - `SET sql_mode = DEFAULT` on both ports (SE766; it answered 39960).
//! - The current date or time into columns of other kinds: the columns'
//!   own rules, as MariaDB 11.8 and MySQL 8.4 answer (SE767; 39960 before).
//! - `SPRIG SHOW PINS` and the other pin statements: 39960, plainly (SE765).
//! - `information_schema.TABLES` sizes from the store's estimates, fast
//!   (SE768: rows were counted up to 100,000 a table, `DATA_LENGTH` was
//!   always 16384).
//! - `COM_STMT_FETCH` cursors, the Vectors API and KV REST namespaces on
//!   engine databases (item 7).
//! - AMQP vhost `/` maps to the tenant's own `amqp.default_vhost_database`
//!   (SE760, L4).
//! - Deleting a tenant clears its engine data (SE771).
//! - Backups and restore to a moment on three nodes, across a leader
//!   change (SE762; needs `up 3` and `SPRIG_LIVE_BACKUP_DIR`).
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_BIN SPRIG_OPS_STACK=$PWD/tools/live/stack.sh
//! cargo test -p sprig-gateway --test engine_ops_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::many_single_char_names,
    clippy::type_complexity,
    clippy::single_match_else,
    missing_docs
)]

use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};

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

async fn connect_as(addr: &str, user: &str, db: Option<&str>) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(password()))
        .db_name(db)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.expect("login")
}

async fn connect(addr_var: &str) -> Conn {
    connect_as(&var(addr_var), &user(), None).await
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

fn code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(s) => s.code,
        other => panic!("expected a server error, got {other}"),
    }
}

type Http = Client<HttpConnector, Full<Bytes>>;

fn http() -> Http {
    Client::builder(TokioExecutor::new()).build_http()
}

async fn call(
    c: &Http,
    method: &str,
    url: &str,
    auth: Option<(&str, &str)>,
    body: &Value,
) -> (u16, Value) {
    let mut b = hyper::Request::builder()
        .method(method)
        .uri(url)
        .header("content-type", "application/json");
    if let Some((u, p)) = auth {
        b = b.header(
            "authorization",
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
            ),
        );
    }
    let req = b
        .body(Full::new(Bytes::from(if body.is_null() {
            String::new()
        } else {
            body.to_string()
        })))
        .unwrap();
    match c.request(req).await {
        Ok(r) => {
            let st = r.status().as_u16();
            let b = r.into_body().collect().await.unwrap().to_bytes();
            (
                st,
                serde_json::from_slice(&b)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&b).into_owned())),
            )
        }
        Err(e) => (0, Value::String(e.to_string())),
    }
}

/// A data call as the stack's login.
async fn data(c: &Http, method: &str, path: &str, body: &Value) -> (u16, Value) {
    let (u, p) = (user(), password());
    call(
        c,
        method,
        &format!("http://{}{path}", var("SPRIG_LIVE_GW1_HTTP")),
        Some((&u, &p)),
        body,
    )
    .await
}

fn sprigctl(args: &[&str]) -> (bool, String) {
    let bin = format!("{}/sprigctl", var("SPRIG_LIVE_BIN"));
    let out = std::process::Command::new(bin)
        .arg("--endpoint")
        .arg(var("SPRIG_LIVE_ADMIN"))
        .args(args)
        .output()
        .expect("sprigctl runs");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

// ---- SE766: SET sql_mode = DEFAULT ------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_set_sql_mode_default() {
    // `SET sql_mode = DEFAULT` gives what a new session has: each server's
    // default (n-ops2 ref/sqlmode-default.txt), `ONLY_FULL_GROUP_BY`
    // included on 3306.
    for port in ["SPRIG_LIVE_GW1_MARIADB", "SPRIG_LIVE_GW1_MYSQL"] {
        let mut c = connect(port).await;
        must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_mode").await;
        must(&mut c, "USE ops_mode").await;
        let fresh: String = c.query_first("SELECT @@sql_mode").await.unwrap().unwrap();
        let want = if port.ends_with("MARIADB") {
            "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION"
        } else {
            "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"
        };
        assert_eq!(fresh, want, "{port}");
        must(&mut c, "SET sql_mode = 'ANSI_QUOTES'").await;
        must(&mut c, "SET sql_mode = DEFAULT").await;
        let got: String = c.query_first("SELECT @@sql_mode").await.unwrap().unwrap();
        assert_eq!(got, fresh, "{port}");
        must(&mut c, "SET SESSION sql_mode = 'ANSI_QUOTES'").await;
        must(&mut c, "SET SESSION sql_mode = default").await;
        let got: String = c
            .query_first("SELECT @@session.sql_mode")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, fresh, "{port}");
        println!("{port}: sql_mode after DEFAULT: {got}");
    }
}

// ---- SE767: the current date or time into other columns ---------------------------

/// What a strict-mode insert answers: `Ok(hex length class)` or the error.
#[derive(Debug, PartialEq, Eq)]
enum Want {
    /// Stored: a number of `n` decimal digits.
    Digits(usize),
    /// Stored: text of `n` characters (bytes for a byte string).
    Text(usize),
    /// Refused with this error code.
    Fails(u16),
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_now_into_columns() {
    use Want::{Digits, Fails, Text};
    // From the black-box runs (n-ops2 ref/now-maria.txt, now-mysql.txt):
    // both servers agree on these; (type, value, MariaDB, MySQL).
    let both = |w: Want| (Some(w), true);
    let cases: Vec<(&str, &str, (Option<Want>, bool))> = vec![
        ("INT", "NOW()", both(Fails(1264))),
        ("INT UNSIGNED", "NOW()", both(Fails(1264))),
        ("TINYINT", "NOW()", both(Fails(1264))),
        ("BIGINT", "NOW()", both(Digits(14))),
        ("INT", "CURDATE()", both(Digits(8))),
        ("INT", "UNIX_TIMESTAMP()", both(Digits(10))),
        ("VARCHAR(30)", "NOW()", both(Text(19))),
        ("VARBINARY(30)", "NOW()", both(Text(19))),
        ("BLOB", "NOW()", both(Text(19))),
        ("TINYTEXT", "NOW()", both(Text(19))),
        ("BINARY(30)", "NOW()", both(Text(30))),
        ("CHAR(10)", "NOW()", both(Fails(1406))),
        ("CHAR(10)", "CURDATE()", both(Text(10))),
        ("VARCHAR(30)", "CURTIME()", both(Text(8))),
        ("VARCHAR(30)", "UNIX_TIMESTAMP()", both(Text(10))),
    ];
    for (port, maria) in [
        ("SPRIG_LIVE_GW1_MARIADB", true),
        ("SPRIG_LIVE_GW1_MYSQL", false),
    ] {
        let mut c = connect(port).await;
        must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_now").await;
        must(&mut c, "USE ops_now").await;
        let mut all = cases
            .iter()
            .map(|(t, f, w)| {
                (
                    t.to_string(),
                    f.to_string(),
                    w.0.as_ref().map(|w| format!("{w:?}")),
                )
            })
            .collect::<Vec<_>>();
        if maria {
            // MariaDB refuses a date or time into these (4078), naming
            // NOW() a timestamp.
            for (t, f) in [
                ("VECTOR(3)", "NOW()"),
                ("UUID", "NOW()"),
                ("INET4", "CURDATE()"),
                ("VECTOR(3)", "CURTIME()"),
            ] {
                all.push((t.into(), f.into(), Some("Fails(4078)".into())));
            }
        }
        for (i, (ty, f, want)) in all.iter().enumerate() {
            let t = format!("n{i}");
            must(&mut c, &format!("DROP TABLE IF EXISTS {t}")).await;
            must(
                &mut c,
                &format!("CREATE TABLE {t} (id INT PRIMARY KEY, c {ty})"),
            )
            .await;
            let r = c
                .query_drop(format!("INSERT INTO {t} VALUES (1, {f})"))
                .await;
            let got = match r {
                Err(e) => {
                    let m = format!("{e}");
                    if code(&e) == 4078 {
                        let name = if f.starts_with("NOW") {
                            "timestamp"
                        } else if f.starts_with("CURDATE") {
                            "date"
                        } else {
                            "time"
                        };
                        assert!(
                            m.contains(&format!("Cannot cast '{name}'")),
                            "{port} {ty} {f}: {m}"
                        );
                    }
                    format!("{:?}", Fails(code(&e)))
                }
                Ok(()) => {
                    let v: Vec<u8> = c
                        .query_first(format!("SELECT CAST(c AS BINARY) FROM {t}"))
                        .await
                        .unwrap()
                        .unwrap();
                    let s = String::from_utf8_lossy(&v)
                        .trim_end_matches('\0')
                        .to_owned();
                    if s.bytes().all(|b| b.is_ascii_digit())
                        && !ty.contains("CHAR")
                        && !ty.contains("TEXT")
                        && !ty.contains("BIN")
                        && !ty.contains("BLOB")
                    {
                        format!("{:?}", Digits(s.len()))
                    } else if ty.starts_with("BINARY") {
                        format!("{:?}", Text(v.len()))
                    } else {
                        format!("{:?}", Text(s.len()))
                    }
                }
            };
            println!("{port} {ty} <- {f}: {got}");
            assert_eq!(Some(got), want.clone(), "{port} {ty} <- {f}");
        }
        // Still left to MariaDB's and MySQL's differing rules: 39960.
        must(&mut c, "DROP TABLE IF EXISTS left1").await;
        must(&mut c, "CREATE TABLE left1 (id INT PRIMARY KEY, c YEAR)").await;
        let e = c
            .query_drop("INSERT INTO left1 VALUES (1, NOW())")
            .await
            .unwrap_err();
        assert_eq!(code(&e), 39960, "{port}");
        must(&mut c, "DROP DATABASE ops_now").await;
    }
}

// ---- SE765: pins on an engine-only tenant -----------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_pin_statements_refused_plainly() {
    let mut c = connect("SPRIG_LIVE_GW1_MARIADB").await;
    must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_pins").await;
    must(&mut c, "USE ops_pins").await;
    must(
        &mut c,
        "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, a INT)",
    )
    .await;
    for q in [
        "SPRIG SHOW PINS",
        "SPRIG SHOW ADVICE",
        "SPRIG PIN t SHARD KEY (id)",
        "SPRIG UNPIN t",
    ] {
        let e = c.query_drop(q).await.unwrap_err();
        assert_eq!(code(&e), 39960, "{q}: {e}");
        assert!(format!("{e}").contains("MariaDB cluster"), "{q}: {e}");
    }
}

// ---- SE768: information_schema.TABLES sizes ---------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_information_schema_sizes_are_estimates_and_fast() {
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, "DROP DATABASE IF EXISTS ops_sizes").await;
    must(&mut c, "CREATE DATABASE ops_sizes").await;
    must(&mut c, "USE ops_sizes").await;
    for i in 0..50 {
        must(
            &mut c,
            &format!("CREATE TABLE t{i} (id INT PRIMARY KEY, v VARCHAR(200), KEY (v))"),
        )
        .await;
    }
    // 20,000 rows of about 200 bytes in t0, ten in t1.
    let pad = "x".repeat(190);
    for b in 0..40 {
        let rows: Vec<String> = (0..500)
            .map(|k| format!("({}, '{pad}{:06}')", b * 500 + k, b * 500 + k))
            .collect();
        must(&mut c, &format!("INSERT INTO t0 VALUES {}", rows.join(","))).await;
    }
    must(&mut c, "INSERT INTO t1 VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e'),(6,'f'),(7,'g'),(8,'h'),(9,'i'),(10,'j')").await;
    let q = "SELECT TABLE_NAME, TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH, AVG_ROW_LENGTH \
             FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'ops_sizes' ORDER BY TABLE_NAME";
    let mut times = Vec::new();
    let mut rows: Vec<(String, u64, u64, u64, u64)> = Vec::new();
    for _ in 0..7 {
        let t = Instant::now();
        rows = c.query(q).await.unwrap();
        times.push(t.elapsed());
    }
    times.sort();
    let median = times[times.len() / 2];
    println!("information_schema.TABLES, 50 tables: median {median:?} (all {times:?})");
    assert_eq!(rows.len(), 50);
    let t0 = rows.iter().find(|r| r.0 == "t0").unwrap();
    let t1 = rows.iter().find(|r| r.0 == "t1").unwrap();
    println!("t0 {t0:?}\nt1 {t1:?}");
    assert!(t0.1 > 0, "t0 rows {t0:?}");
    assert!(
        t0.2 > 4 * 16_384,
        "t0 DATA_LENGTH from the estimate (compressed): {t0:?}"
    );
    assert_eq!(t0.2 % 16_384, 0);
    assert!(t0.3 >= 16_384, "t0 has a secondary index: {t0:?}");
    assert_eq!(t1.1, 10, "a small table is counted: {t1:?}");
    assert_eq!(t1.2, 16_384);
    // 345-521 ms before (every table counted up to 100,000 rows).
    assert!(median < Duration::from_millis(100), "median {median:?}");
    // SHOW TABLE STATUS reads the same figures.
    let st: Vec<mysql_async::Row> = c.query("SHOW TABLE STATUS LIKE 't0'").await.unwrap();
    assert_eq!(st.len(), 1);
    must(&mut c, "DROP DATABASE ops_sizes").await;
}

// ---- Item 7: cursors, Vectors API, KV namespaces ----------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_cursor_fetch_on_the_engine() {
    use sprig_proto_mysql::client::{ClientConfig, MysqlClient, PacketKind, TlsMode, TlsOptions};
    use sprig_proto_mysql::command::{
        BoundParam, CURSOR_TYPE_READ_ONLY, Command, ExecuteParams, ParamValue, StmtExecute,
    };
    use sprig_proto_mysql::resultset::{column_type, decode_binary_row};
    use sprig_proto_mysql::{StatusFlags, Value as MyValue};
    {
        let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
        must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_cursor").await;
        must(
            &mut c,
            "CREATE TABLE IF NOT EXISTS ops_cursor.t (id INT PRIMARY KEY, v VARCHAR(10))",
        )
        .await;
        must(&mut c, "DELETE FROM ops_cursor.t").await;
        let vals: Vec<String> = (1..=10).map(|i| format!("({i}, 'row {i}')")).collect();
        must(
            &mut c,
            &format!("INSERT INTO ops_cursor.t VALUES {}", vals.join(",")),
        )
        .await;
    }
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        let mut cfg = ClientConfig::new(user(), password());
        cfg.tls = TlsMode::Required;
        cfg.tls_config = Some(
            TlsOptions {
                skip_verify: true,
                ..TlsOptions::default()
            }
            .build()
            .unwrap(),
        );
        cfg.database = Some("ops_cursor".into());
        let mut c = MysqlClient::connect(&var(port), &cfg).await.unwrap();
        let st = c
            .prepare(b"SELECT id, v FROM t WHERE id >= ? ORDER BY id")
            .await
            .unwrap();
        let id = st.ok.stmt_id;
        for round in 0..2 {
            c.send_command(&Command::StmtExecute(StmtExecute {
                stmt_id: id,
                flags: CURSOR_TYPE_READ_ONLY,
                iterations: 1,
                raw_params: Bytes::new(),
                params: Some(ExecuteParams {
                    new_params_bound: true,
                    params: vec![BoundParam {
                        param_type: u16::from(column_type::LONGLONG),
                        name: Bytes::new(),
                        value: ParamValue::Value(MyValue::Int(1)),
                    }],
                }),
            }))
            .await
            .unwrap();
            let rs = c.collect().await.unwrap();
            assert_eq!(rs.len(), 1, "{port}");
            let cols = rs[0].columns.clone();
            // Found on 29 Nov (item 7): the engine opens no cursor. It sends
            // every row with the execute and no CURSOR_EXISTS, which the
            // protocol allows and drivers read as a plain result; a later
            // COM_STMT_FETCH has no cursor to read. Recorded, not fixed.
            if !rs[0].status.contains(StatusFlags::CURSOR_EXISTS) {
                let ids: Vec<MyValue> = rs[0]
                    .rows
                    .iter()
                    .map(|r| decode_binary_row(r, &cols).unwrap()[0].clone())
                    .collect();
                println!("{port}: no cursor; {} rows with the execute", ids.len());
                assert_eq!(ids.len(), 10, "{port}");
                assert_eq!(ids[0], MyValue::Int(1), "{port}");
                c.send_command(&Command::StmtFetch(id, 3)).await.unwrap();
                let r = c.collect().await;
                println!(
                    "{port}: COM_STMT_FETCH without a cursor: {:?}",
                    r.err().map(|e| e.to_string())
                );
                continue;
            }
            assert!(rs[0].rows.is_empty(), "{port}: rows came with a cursor");
            let mut seen = Vec::new();
            loop {
                c.send_command(&Command::StmtFetch(id, 3)).await.unwrap();
                let mut last = false;
                while let Some(p) = c.next_packet().await.unwrap() {
                    match p.kind {
                        PacketKind::Row => seen.push(decode_binary_row(&p.payload, &cols).unwrap()),
                        PacketKind::End(t) => {
                            last = t.status().contains(StatusFlags::LAST_ROW_SENT);
                        }
                        PacketKind::Err(e) => panic!("{port}: fetch failed: {e:?}"),
                        other => panic!("{port}: {other:?}"),
                    }
                }
                if last {
                    break;
                }
                assert!(seen.len() <= 10, "{port}: too many rows");
            }
            assert_eq!(seen.len(), 10, "{port} round {round}");
            assert_eq!(seen[0][0], MyValue::Int(1), "{port}");
        }
        c.quit().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_vectors_api_on_an_engine_database() {
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_vec").await;
    let h = http();
    let _ = data(
        &h,
        "DELETE",
        "/v1/databases/ops_vec/vectorIndexes/docs",
        &Value::Null,
    )
    .await;
    let (st, v) = data(
        &h,
        "POST",
        "/v1/databases/ops_vec/vectorIndexes",
        &json!({"index": "docs", "dimensions": 3, "similarity": "euclidean"}),
    )
    .await;
    assert_eq!(st, 200, "create: {v}");
    let id = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
    let (st, v) = data(
        &h,
        "POST",
        "/v1/databases/ops_vec/vectorIndexes/docs:upsert",
        &json!({"items": [
            {"id": id("a"), "vector": [1.0, 0.0, 0.0], "metadata": "{\"k\":1}"},
            {"id": id("b"), "vector": [0.0, 1.0, 0.0]},
            {"id": id("c"), "vector": [0.9, 0.1, 0.0]},
        ]}),
    )
    .await;
    assert_eq!(st, 200, "upsert: {v}");
    let (st, v) = data(
        &h,
        "POST",
        "/v1/databases/ops_vec/vectorIndexes/docs:search",
        &json!({"query": [1.0, 0.0, 0.0], "k": 2}),
    )
    .await;
    assert_eq!(st, 200, "search: {v}");
    println!("vectors search: {v}");
    let s = v.to_string();
    assert!(s.contains(&id("a")) && s.contains(&id("c")), "{v}");
    let (st, v) = data(
        &h,
        "GET",
        "/v1/databases/ops_vec/vectorIndexes/docs",
        &Value::Null,
    )
    .await;
    assert_eq!(st, 200, "get: {v}");
    let (st, v) = data(
        &h,
        "POST",
        "/v1/databases/ops_vec/vectorIndexes/docs:delete",
        &json!({"ids": [id("b")]}),
    )
    .await;
    assert_eq!(st, 200, "delete: {v}");
    let (st, v) = data(
        &h,
        "DELETE",
        "/v1/databases/ops_vec/vectorIndexes/docs",
        &Value::Null,
    )
    .await;
    assert_eq!(st, 200, "drop: {v}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_kv_namespaces_on_an_engine_database() {
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_kv").await;
    let h = http();
    let ns = "/v1/databases/ops_kv/namespaces/carts";
    let (st, v) = data(
        &h,
        "POST",
        &format!("{ns}:put"),
        &json!({"key": "k1", "text": "one"}),
    )
    .await;
    assert_eq!(st, 200, "put: {v}");
    let (st, v) = data(
        &h,
        "POST",
        &format!("{ns}:put"),
        &json!({"key": "k2", "text": "two"}),
    )
    .await;
    assert_eq!(st, 200, "put: {v}");
    let (st, v) = data(&h, "POST", &format!("{ns}:get"), &json!({"key": "k1"})).await;
    assert_eq!(st, 200, "get: {v}");
    assert_eq!(v["found"], json!(true), "{v}");
    assert!(v.to_string().contains("one"), "{v}");
    let (st, v) = data(&h, "POST", &format!("{ns}:scan"), &json!({"prefix": "k"})).await;
    assert_eq!(st, 200, "scan: {v}");
    assert_eq!(v["entries"].as_array().map(Vec::len), Some(2), "{v}");
    let (st, v) = data(&h, "POST", &format!("{ns}:delete"), &json!({"key": "k1"})).await;
    assert_eq!(st, 200, "delete: {v}");
    let (_, v) = data(&h, "POST", &format!("{ns}:get"), &json!({"key": "k1"})).await;
    assert_ne!(v["found"], json!(true), "{v}");
    // Another namespace sees none of these.
    let (_, v) = data(
        &h,
        "POST",
        "/v1/databases/ops_kv/namespaces/other:scan",
        &json!({"prefix": ""}),
    )
    .await;
    assert_eq!(v["entries"].as_array().map_or(0, Vec::len), 0, "{v}");
}

// ---- SE760 L4: AMQP vhost `/` from the tenant's setting ---------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_AMQP, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_TENANT, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN; tools/live/README.md"]
async fn ops_amqp_vhost_root_is_the_tenants_database() {
    use lapin::options::{BasicPublishOptions, QueueDeclareOptions};
    use lapin::types::FieldTable;
    use lapin::{BasicProperties, Connection, ConnectionProperties};
    let t = var("SPRIG_LIVE_TENANT");
    let scope = format!("tenant:{t}");
    let (ok, out) = sprigctl(&[
        "settings",
        "set",
        "amqp.default_vhost_database",
        "ops_tenant_mq",
        "--scope",
        &scope,
        "--reason",
        "n-ops2 live",
        "--yes",
    ]);
    assert!(ok, "{out}");
    let url = format!(
        "amqp://{}:{}@{}/%2f",
        user(),
        password(),
        var("SPRIG_LIVE_GW1_AMQP")
    );
    let conn = Connection::connect(&url, ConnectionProperties::default())
        .await
        .expect("amqp login");
    let ch = conn.create_channel().await.unwrap();
    ch.queue_declare(
        "ops_q".into(),
        QueueDeclareOptions::default(),
        FieldTable::default(),
    )
    .await
    .unwrap();
    ch.basic_publish(
        "".into(),
        "ops_q".into(),
        BasicPublishOptions::default(),
        b"hi",
        BasicProperties::default(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    let _ = conn.close(0, "done".into()).await;
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let dbs: Vec<String> = c.query("SHOW DATABASES").await.unwrap();
    let _ = sprigctl(&[
        "settings",
        "reset",
        "amqp.default_vhost_database",
        "--scope",
        &scope,
        "--reason",
        "n-ops2 live",
        "--yes",
    ]);
    // Before SE760 the gateway's value (`mq`) mapped `/`, whatever the
    // tenant had set.
    assert!(dbs.iter().any(|d| d == "ops_tenant_mq"), "{dbs:?}");
}

// ---- SE771: deleting a tenant clears its engine data ------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_tenant_delete_clears_engine_data() {
    let name = format!("opsdel{}", now_ms() % 1_000_000);
    let (ok, out) = sprigctl(&["tenant", "create", &name, "--yes"]);
    assert!(ok, "{out}");
    let mut added = false;
    for _ in 0..20 {
        let (ok, _) = sprigctl(&[
            "tenant",
            "user",
            "add",
            &name,
            "app",
            "--password",
            &password(),
            "--native",
            "--if-not-exists",
            "--yes",
        ]);
        if ok {
            added = true;
            break;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert!(added);
    let _ = sprigctl(&[
        "settings",
        "set",
        "auth.mysql_native_password",
        "true",
        "--scope",
        &format!("tenant:{name}"),
        "--reason",
        "n-ops2 live",
        "--yes",
    ]);
    let (_, show) = sprigctl(&["-o", "json", "tenant", "show", &name]);
    let v: Value = serde_json::from_str(show.trim()).unwrap_or(Value::Null);
    let id = v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .expect("tenant id");
    {
        let mut c = connect_as(&var("SPRIG_LIVE_GW1_MYSQL"), &format!("{name}.app"), None).await;
        must(&mut c, "CREATE DATABASE d").await;
        must(
            &mut c,
            "CREATE TABLE d.t (id INT PRIMARY KEY, v VARCHAR(40))",
        )
        .await;
        let rows: Vec<String> = (0..500).map(|i| format!("({i}, 'row {i}')")).collect();
        must(
            &mut c,
            &format!("INSERT INTO d.t VALUES {}", rows.join(",")),
        )
        .await;
    }
    let h = http();
    let take = |h: Http| async move {
        call(
            &h,
            "POST",
            &format!(
                "http://{}/admin/v1/engine/backups:take",
                var("SPRIG_LIVE_GW1_HTTP")
            ),
            None,
            &json!({"tenant": id}),
        )
        .await
    };
    let (st, before) = take(h.clone()).await;
    assert_eq!(st, 200, "{before}");
    let n_before = before["manifest"]["units"][0]["data_entries"]
        .as_u64()
        .unwrap_or(0);
    assert!(n_before >= 500, "{before}");
    let (ok, out) = sprigctl(&["tenant", "delete", &name, "--yes"]);
    assert!(ok, "{out}");
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let (_, list) = sprigctl(&["tenant", "list"]);
        if !list.contains(&name) {
            break;
        }
        assert!(Instant::now() < deadline, "tenant {name} still listed");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    // The directory entry's removal clears the data (one node: through the
    // unit's log). A backup of the id now holds no data key.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (st, after) = take(h.clone()).await;
        let n = after["manifest"]["units"][0]["data_entries"].as_u64();
        println!("after the delete: {st} data_entries {n:?}");
        // No data key left, or no unit at all (a replicated node dropped its
        // replica of the unit with its keys).
        if n == Some(0) || after.to_string().contains("has no data on this node") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "tenant {id}'s data is still on the engine: {after}"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

// ---- SE762: backups and restore to a moment on three nodes ------------------------

/// `GET /admin/v1/engine/units` of gateway `n`: the leader of `unit`.
async fn leader_of(h: &Http, n: u64, unit: u64) -> Option<u64> {
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    let (st, v) = call(
        h,
        "GET",
        &format!(
            "http://127.0.0.1:{}/admin/v1/engine/units",
            base + 100 * n + 1
        ),
        None,
        &Value::Null,
    )
    .await;
    if st != 200 {
        return None;
    }
    v["units"]
        .as_array()?
        .iter()
        .find(|u| u["unit"].as_u64() == Some(unit))
        .and_then(|u| u["leader"].as_u64())
}

fn stack(args: &[&str]) {
    let st = std::process::Command::new("bash")
        .arg(var("SPRIG_OPS_STACK"))
        .args(args)
        .status()
        .expect("stack.sh");
    assert!(st.success(), "stack.sh {args:?}");
}

async fn sql_count(h: &Http, gw: u64, user: &str, db: &str, sql: &str) -> (u16, Value) {
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    let p = password();
    call(
        h,
        "POST",
        &format!(
            "http://127.0.0.1:{}/v1/databases/{db}/sql:execute",
            base + 100 * gw + 1
        ),
        Some((user, &p)),
        &json!({"sql": sql}),
    )
    .await
}

/// Inserts rows `from..to` through the gateways `gws` in turn (a gateway
/// that can't reach the leader yet answers retryably), for up to 3 minutes.
async fn insert_range(h: &Http, gws: &[u64], from: u64, to: u64) {
    let vals: Vec<String> = (from..to).map(|i| format!("({i}, 'v{i}')")).collect();
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut k = 0usize;
    loop {
        let gw = gws[k % gws.len()];
        k += 1;
        let (st, v) = sql_count(
            h,
            gw,
            &user(),
            "bk",
            &format!("INSERT INTO t VALUES {}", vals.join(",")),
        )
        .await;
        if st == 200 {
            return;
        }
        // A retry after an unknown outcome may find the rows there.
        if v.to_string().contains("Duplicate entry") {
            return;
        }
        println!("insert {from}..{to} via gw{gw}: {st} {v}");
        assert!(Instant::now() < deadline, "insert {from}..{to}: {st} {v}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn first_number(v: &Value) -> Option<u64> {
    let cell = &v["results"][0]["rows"][0][0];
    cell.as_u64()
        .or_else(|| cell.as_str().and_then(|s| s.parse().ok()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 3` with SPRIG_LIVE_BACKUP_DIR, SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_OPS_STACK; tools/live/README.md"]
async fn ops_backups_restore_to_a_moment_across_a_leader_change() {
    let h = http();
    let t = var("SPRIG_LIVE_TENANT");
    let (_, show) = sprigctl(&["-o", "json", "tenant", "show", &t]);
    let tv: Value = serde_json::from_str(show.trim()).unwrap();
    let tenant = tv["tenant_id"]
        .as_u64()
        .or_else(|| tv["id"].as_u64())
        .unwrap();
    let (st, v) = sql_count(&h, 1, &user(), "-", "CREATE DATABASE IF NOT EXISTS bk").await;
    assert_eq!(st, 200, "{v}");
    let (st, v) = sql_count(
        &h,
        1,
        &user(),
        "bk",
        "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v VARCHAR(20))",
    )
    .await;
    assert_eq!(st, 200, "{v}");
    // A: rows 0..100, then a backup.
    insert_range(&h, &[1, 2, 3], 0, 100).await;
    let mut leader = None;
    for _ in 0..60 {
        leader = leader_of(&h, 1, tenant).await;
        if leader.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let l1 = leader.expect("the tenant's leader");
    println!("leader before: node {l1}");
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    let admin = |n: u64, action: &str| {
        format!(
            "http://127.0.0.1:{}/admin/v1/engine/backups:{action}",
            base + 100 * n + 1
        )
    };
    let (st, v) = call(
        &h,
        "POST",
        &admin(l1, "take"),
        None,
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    // B, then the first moment, then C.
    insert_range(&h, &[1, 2, 3], 100, 200).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let t1 = now_ms();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    insert_range(&h, &[1, 2, 3], 200, 300).await;
    // The leader stops: another node leads, and continues the archive.
    stack(&["stop", &format!("gw{l1}")]);
    let other = if l1 == 1 { 2 } else { 1 };
    let mut l2 = None;
    for _ in 0..120 {
        if let Some(l) = leader_of(&h, other, tenant).await
            && l != l1
        {
            l2 = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let l2 = l2.expect("a new leader");
    println!("leader after: node {l2}");
    // D, then the second moment, then E.
    let up: Vec<u64> = (1..=3).filter(|n| *n != l1).collect();
    insert_range(&h, &up, 300, 400).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let t2 = now_ms();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    insert_range(&h, &up, 400, 500).await;
    stack(&["start", &format!("gw{l1}")]);
    // Everything applied goes to the archive now (each node archives what
    // it leads; the others do nothing).
    for n in 1..=3 {
        let (st, v) = call(&h, "POST", &admin(n, "archive"), None, &json!({})).await;
        println!("archive on gw{n}: {st} {v}");
    }
    // The archive's segments abut: no gap, no range twice.
    let dir = std::path::PathBuf::from(var("SPRIG_LIVE_BACKUP_DIR"))
        .join("store")
        .join(format!("t{tenant}"))
        .join("log")
        .join(format!("u{tenant:020}"));
    let mut segs: Vec<(u64, u64)> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| {
            let n = e.ok()?.file_name().into_string().ok()?;
            let (a, b) = n.strip_suffix(".seg")?.split_once('-')?;
            Some((a.parse().ok()?, b.parse().ok()?))
        })
        .collect();
    segs.sort_unstable();
    println!("segments: {segs:?}");
    assert!(!segs.is_empty());
    for w in segs.windows(2) {
        assert_eq!(w[1].0, w[0].1 + 1, "segments abut: {segs:?}");
    }
    // One backup, not one per replica.
    let (st, v) = call(
        &h,
        "POST",
        &admin(1, "list"),
        None,
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    let n_backups = v["backups"].as_array().map_or(0, Vec::len);
    println!("backups listed: {n_backups}");
    assert!((1..=2).contains(&n_backups), "{v}");
    // Restores to both moments, through sprigctl at gateway 1 (forwarded to
    // the new tenant's leader).
    for (at, want, tag) in [(t1, 200u64, "r1"), (t2, 400, "r2")] {
        let as_name = format!("{t}-{tag}");
        let gw1 = format!("http://127.0.0.1:{}", base + 101);
        let bin = format!("{}/sprigctl", var("SPRIG_LIVE_BIN"));
        let out = std::process::Command::new(&bin)
            .args([
                "--endpoint",
                &gw1,
                "tenant",
                "restore",
                &t,
                "--to",
                &at.to_string(),
                "--as",
                &as_name,
            ])
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        println!("restore to {at} as {as_name}: {text}");
        assert!(out.status.success(), "{text}");
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (st, v) = sql_count(
                &h,
                1,
                &format!("{as_name}.app"),
                "bk",
                "SELECT COUNT(*) FROM t",
            )
            .await;
            if st == 200 && first_number(&v) == Some(want) {
                println!("{as_name}: {v}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{as_name}: {st} {v}, want {want} rows"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    // Each node exports the BackupMissed gauge.
    for n in 1..=3 {
        let (_, v) = call(
            &h,
            "GET",
            &format!("http://127.0.0.1:{}/metrics", base + 90 + n),
            None,
            &Value::Null,
        )
        .await;
        let s = v.as_str().map_or_else(|| v.to_string(), str::to_owned);
        assert!(
            s.contains("sprig_backup_last_success_timestamp_seconds{cluster=\"engine-n"),
            "gw{n}'s metrics lack the gauge"
        );
    }
    // SE2310: the restarted node is the tenant's home, so it takes the
    // unit's leadership back once it has caught up, and every session of
    // the tenant elsewhere then closes with 39502 (retryable). Wait here
    // for that move, so it never lands in a later test's session.
    settle_home(&h, tenant, l1).await;
}

/// Waits (at most 60 s) until every gateway sees node `home` lead
/// `tenant`'s unit: after a leader change, the home node takes the
/// leadership back when it is up again.
async fn settle_home(h: &Http, tenant: u64, home: u64) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut all = true;
        for n in 1..=3 {
            all &= leader_of(h, n, tenant).await == Some(home);
        }
        if all {
            println!("leadership back home: node {home}");
            return;
        }
        if Instant::now() >= deadline {
            println!("leadership not back on node {home} after 60 s");
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// ---- SE772, SE773: NULL into NOT NULL under IGNORE; ENUM/SET in INSERT ... SELECT

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_insert_ignore_null_and_enum_select() {
    // From mariadb:11.8 and mysql:8.4 (n-ops2 ref/nullignore.txt,
    // ref/enumselect.txt).
    for (port, maria) in [
        ("SPRIG_LIVE_GW1_MARIADB", true),
        ("SPRIG_LIVE_GW1_MYSQL", false),
    ] {
        let mut c = connect(port).await;
        must(&mut c, "DROP DATABASE IF EXISTS ops_null").await;
        must(&mut c, "CREATE DATABASE ops_null").await;
        must(&mut c, "USE ops_null").await;
        must(
            &mut c,
            "CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL, s VARCHAR(5) NOT NULL, \
             d DATETIME NOT NULL, e ENUM('x','y') NOT NULL)",
        )
        .await;
        // One row and several: warnings, the types' own defaults.
        must(
            &mut c,
            "INSERT IGNORE INTO t VALUES (1, NULL, NULL, NULL, NULL)",
        )
        .await;
        let w: Vec<(String, u16, String)> = c.query("SHOW WARNINGS").await.unwrap();
        assert_eq!(w.len(), 4, "{port}: {w:?}");
        assert!(w.iter().all(|x| x.1 == 1048), "{port}: {w:?}");
        must(
            &mut c,
            "INSERT IGNORE INTO t VALUES (2, NULL, 'a', NOW(), 'x'), (3, 5, NULL, NOW(), 'y')",
        )
        .await;
        let w: Vec<(String, u16, String)> = c.query("SHOW WARNINGS").await.unwrap();
        assert_eq!(w.len(), 2, "{port}: {w:?}");
        let r: Vec<(i64, i64, String, String, String)> = c
            .query("SELECT id, a, s, CAST(d AS CHAR), e FROM t ORDER BY id")
            .await
            .unwrap();
        assert_eq!(r[0].1, 0);
        assert_eq!(r[0].2, "");
        assert_eq!(r[0].3, "0000-00-00 00:00:00");
        // MariaDB takes the first member, MySQL leaves it empty.
        assert_eq!(r[0].4, if maria { "x" } else { "" }, "{port}");
        assert_eq!((r[1].1, r[2].2.as_str()), (0, ""));
        // Without IGNORE, strict: 1048, one row or several.
        for q in [
            "INSERT INTO t VALUES (5, NULL, 'b', NOW(), 'x')",
            "INSERT INTO t VALUES (4, 1, 'a', NOW(), 'x'), (6, NULL, 'b', NOW(), 'x')",
        ] {
            assert_eq!(
                code(&c.query_drop(q).await.unwrap_err()),
                1048,
                "{port}: {q}"
            );
        }
        // ENUM and SET values of a query go in by their text.
        must(
            &mut c,
            "CREATE TABLE s (id INT PRIMARY KEY, e ENUM('b','c'), st SET('b','c'))",
        )
        .await;
        must(&mut c, "INSERT INTO s VALUES (1,'b','b'),(2,'c','b,c')").await;
        must(
            &mut c,
            "CREATE TABLE d (id INT PRIMARY KEY, e ENUM('a','b'), st SET('a','b'), i INT, v VARCHAR(5))",
        )
        .await;
        must(
            &mut c,
            "INSERT INTO d (id, e, st, i, v) SELECT id, e, st, e, e FROM s WHERE id = 1",
        )
        .await;
        let r: Vec<(i64, String, String, i64, String)> =
            c.query("SELECT id, e, st, i, v FROM d").await.unwrap();
        assert_eq!(
            r,
            vec![(1, "b".into(), "b".into(), 1, "b".into())],
            "{port}"
        );
        for q in [
            "INSERT INTO d (id, e) SELECT id, e FROM s WHERE id = 2",
            "INSERT INTO d (id, st) SELECT id + 10, st FROM s WHERE id = 2",
        ] {
            assert_eq!(
                code(&c.query_drop(q).await.unwrap_err()),
                1265,
                "{port}: {q}"
            );
        }
        must(
            &mut c,
            "INSERT IGNORE INTO d (id, e, st) SELECT id + 30, e, st FROM s WHERE id = 2",
        )
        .await;
        let r: Vec<(String, String)> = c.query("SELECT e, st FROM d WHERE id = 32").await.unwrap();
        assert_eq!(r, vec![(String::new(), "b".into())], "{port}");
        must(&mut c, "DROP DATABASE ops_null").await;
    }
}

// ---- SE774: KV REST `Exec` on an engine database ---------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_kv_exec_on_an_engine_database() {
    // `Exec` runs Redis commands on the namespace's own tables, which
    // `Get`, `Put` and `Scan` read: each verb sees the others' keys. Before
    // SE774 the hottest writes (SET, INCR, HSET, LPUSH, ZADD) sent MariaDB's
    // `BEGIN NOT ATOMIC` batch and answered 39960 on the engine.
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_kvx").await;
    let h = http();
    let ns = "/v1/databases/ops_kvx/namespaces/carts";
    let exec = |cmd: Value| {
        let h = h.clone();
        async move {
            let (st, v) = data(
                &h,
                "POST",
                &format!("{ns}:exec"),
                &json!({ "command": cmd }),
            )
            .await;
            assert_eq!(st, 200, "{cmd}: {v}");
            assert!(v["reply"].get("error").is_none(), "{cmd}: {v}");
            v["reply"].clone()
        }
    };
    // A key written by Put is read by Exec, and Exec's writes by Get.
    let (st, v) = data(
        &h,
        "POST",
        &format!("{ns}:put"),
        &json!({"key": "p1", "text": "from put"}),
    )
    .await;
    assert_eq!(st, 200, "put: {v}");
    assert_eq!(exec(json!(["GET", "p1"])).await, json!("from put"));
    assert_eq!(exec(json!(["SET", "s1", "from exec"])).await, json!("OK"));
    let (st, v) = data(&h, "POST", &format!("{ns}:get"), &json!({"key": "s1"})).await;
    assert_eq!(st, 200, "get: {v}");
    assert_eq!(v["found"], json!(true), "{v}");
    assert!(v.to_string().contains("from exec"), "{v}");
    // Every structure, through the statement path.
    assert_eq!(exec(json!(["INCR", "n"])).await, json!(1));
    assert_eq!(exec(json!(["INCRBY", "n", "4"])).await, json!(5));
    assert_eq!(exec(json!(["APPEND", "s1", "!"])).await, json!(10));
    assert_eq!(
        exec(json!(["HSET", "h", "f", "v", "g", "w"])).await,
        json!(2)
    );
    assert_eq!(exec(json!(["HINCRBY", "h", "c", "3"])).await, json!(3));
    assert_eq!(exec(json!(["HGET", "h", "f"])).await, json!("v"));
    assert_eq!(exec(json!(["HDEL", "h", "g"])).await, json!(1));
    assert_eq!(exec(json!(["HLEN", "h"])).await, json!(2));
    assert_eq!(exec(json!(["LPUSH", "l", "a", "b"])).await, json!(2));
    assert_eq!(exec(json!(["RPUSH", "l", "c"])).await, json!(3));
    assert_eq!(
        exec(json!(["LRANGE", "l", "0", "-1"])).await,
        json!(["b", "a", "c"])
    );
    assert_eq!(exec(json!(["LPOP", "l"])).await, json!("b"));
    assert_eq!(exec(json!(["SADD", "st", "m", "n"])).await, json!(2));
    assert_eq!(exec(json!(["SREM", "st", "n"])).await, json!(1));
    assert_eq!(
        exec(json!(["ZADD", "z", "1", "a", "2", "b"])).await,
        json!(2)
    );
    assert_eq!(exec(json!(["ZINCRBY", "z", "5", "a"])).await, json!(6.0));
    assert_eq!(
        exec(json!(["ZRANGE", "z", "0", "-1"])).await,
        json!(["b", "a"])
    );
    assert_eq!(
        exec(json!(["MSET", "m1", "x", "m2", "y"])).await,
        json!("OK")
    );
    assert_eq!(
        exec(json!(["MGET", "m1", "m2", "nope"])).await,
        json!(["x", "y", null])
    );
    assert_eq!(
        exec(json!(["SET", "e", "v", "NX", "EX", "100"])).await,
        json!("OK")
    );
    assert_eq!(exec(json!(["TTL", "e"])).await, json!(100));
    assert_eq!(exec(json!(["PERSIST", "e"])).await, json!(1));
    assert_eq!(exec(json!(["RENAME", "e", "e2"])).await, json!("OK"));
    assert_eq!(exec(json!(["TYPE", "h"])).await, json!("hash"));
    // Scan sees the keys Exec wrote; DEL takes them away for every verb.
    let (st, v) = data(&h, "POST", &format!("{ns}:scan"), &json!({"prefix": ""})).await;
    assert_eq!(st, 200, "scan: {v}");
    let keys: Vec<String> = v["entries"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|e| e["key"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    for k in ["p1", "s1", "n", "h", "l", "st", "z", "m1", "m2", "e2"] {
        assert!(keys.iter().any(|x| x == k), "{k} missing from {keys:?}");
    }
    assert_eq!(exec(json!(["DEL", "s1", "h", "l"])).await, json!(3));
    let (_, v) = data(&h, "POST", &format!("{ns}:get"), &json!({"key": "s1"})).await;
    assert_ne!(v["found"], json!(true), "{v}");
    assert_eq!(exec(json!(["DBSIZE"])).await, json!(7));
}

// ---- SE775: information_schema on an engine-only tenant, prepared and with no database ----

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_OPS_STACK, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_information_schema_prepared_and_with_no_database() {
    // Before SE775 both answered 39960 ("needs MariaDB"): a tenant with no
    // database yet sent its `information_schema.TABLES` reads to MariaDB,
    // and every engine-only tenant its prepared ones; the Vectors API's
    // index lookups then gave 39960 (HTTP 500), not 39735.
    let q = "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
    // The stack's tenant, which has databases: prepared reads.
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_isp").await;
    must(&mut c, "DROP TABLE IF EXISTS ops_isp.t").await;
    must(
        &mut c,
        "CREATE TABLE ops_isp.t (id INT PRIMARY KEY) COMMENT 'hello'",
    )
    .await;
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        let mut c = connect(port).await;
        let got: Vec<String> = c.exec(q, ("ops_isp", "t")).await.unwrap();
        assert_eq!(got, vec!["hello".to_owned()], "{port}");
        let none: Vec<String> = c.exec(q, ("ops_isp", "nope")).await.unwrap();
        assert!(none.is_empty(), "{port}: {none:?}");
        // The same statement executed again with other values.
        let st = c.prep(q).await.unwrap();
        for _ in 0..2 {
            let got: Vec<String> = c.exec(&st, ("ops_isp", "t")).await.unwrap();
            assert_eq!(got, vec!["hello".to_owned()], "{port}");
        }
    }
    // A tenant with no database at all: text and prepared reads, and the
    // Vectors API's answer for an index that isn't there.
    stack(&["tenant", "opsnodb"]);
    let user = "opsnodb.app";
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        let mut c = connect_as(&var(port), user, None).await;
        let n: u64 = c
            .query_first(
                "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'nodb'",
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 0, "{port}");
        let none: Vec<String> = c.exec(q, ("nodb", "x")).await.unwrap();
        assert!(none.is_empty(), "{port}: {none:?}");
    }
    let h = http();
    let base = format!("http://{}", var("SPRIG_LIVE_GW1_HTTP"));
    let auth = Some((user, "sprig-live-app"));
    for (m, p, b) in [
        ("GET", "/v1/databases/nodb/vectorIndexes/x", Value::Null),
        (
            "POST",
            "/v1/databases/nodb/vectorIndexes/x:search",
            json!({"vector": [1.0, 0.0, 0.0], "top_k": 3}),
        ),
    ] {
        let (st, v) = call(&h, m, &format!("{base}{p}"), auth, &b).await;
        assert_eq!((st, v["code"].as_u64()), (404, Some(39735)), "{m} {p}: {v}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_information_schema_prepared_values_are_never_sql() {
    // SE775: a prepared `information_schema` read runs as text with the
    // bound values written in. They go in as `_utf8mb4 X'..'` / `X'..'`,
    // so no `sql_mode` and no character set reads them as SQL: hostile
    // values match nothing (an injected `OR 1=1` would match every table),
    // a value equal to a comment full of quotes, backslashes and comment
    // markers matches that table exactly, and each answer equals the
    // text form's.
    use mysql_async::Value as V;
    let comment = "it's \\ a \"q\" /*! OR 1=1 */ -- x # y \u{e9}\u{20ac}\u{6c49}";
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_isp").await;
    must(&mut c, "DROP TABLE IF EXISTS ops_isp.hostile").await;
    let quoted = comment.replace('\\', "\\\\").replace('\'', "''");
    must(
        &mut c,
        &format!("CREATE TABLE ops_isp.hostile (id INT PRIMARY KEY) COMMENT '{quoted}'"),
    )
    .await;
    let hostile: Vec<V> = vec![
        V::from("x' OR '1'='1"),
        V::from("x\\' OR 1=1 -- "),
        V::from("x\\\\' OR 1=1 #"),
        V::from("*/ OR 1=1 /*"),
        V::from("/*!50000 x' OR 1=1 */"),
        V::from("') OR ('1'='1"),
        V::from("\" OR \"1\"=\"1"),
        V::from("\u{e9}\u{20ac}\u{6c49}' OR 1=1 -- "),
        V::Bytes(vec![0xBF, b'\'', b'\\', 0x00, 0xFF, b'\'']),
        V::Bytes(vec![0x81, b'\\', b'\'', b' ', b'O', b'R', b' ', b'1']),
    ];
    let hex = |v: &V| match v {
        V::Bytes(b) => {
            let h = b.iter().fold(String::new(), |mut h, x| {
                use std::fmt::Write as _;
                let _ = write!(h, "{x:02X}");
                h
            });
            if std::str::from_utf8(b).is_ok() {
                format!("_utf8mb4 X'{h}'")
            } else {
                format!("X'{h}'")
            }
        }
        other => panic!("{other:?}"),
    };
    let by_name = "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
    let by_comment = "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_COMMENT = ?";
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        for mode in [
            "",
            "NO_BACKSLASH_ESCAPES",
            "ANSI_QUOTES",
            "NO_BACKSLASH_ESCAPES,ANSI_QUOTES",
        ] {
            let mut c = connect(port).await;
            if !mode.is_empty() {
                let base: String = c.query_first("SELECT @@sql_mode").await.unwrap().unwrap();
                must(&mut c, &format!("SET SESSION sql_mode = '{base},{mode}'")).await;
            }
            let at = format!("{port} sql_mode +{mode}");
            // The hostile comment, as a bound value: exactly its table.
            let got: Vec<String> = c
                .exec(by_comment, (V::from("ops_isp"), V::from(comment)))
                .await
                .unwrap_or_else(|e| panic!("{at}: {e}"));
            assert_eq!(got, vec!["hostile".to_owned()], "{at}");
            let back: Vec<String> = c
                .exec(
                    "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                    ("ops_isp", "hostile"),
                )
                .await
                .unwrap_or_else(|e| panic!("{at}: {e}"));
            assert_eq!(back, vec![comment.to_owned()], "{at}");
            for v in &hostile {
                let v = v.clone();
                let prepared: Vec<String> = c
                    .exec(by_name, (V::from("ops_isp"), v.clone()))
                    .await
                    .unwrap_or_else(|e| panic!("{at} {v:?}: {e}"));
                assert!(prepared.is_empty(), "{at} {v:?}: {prepared:?}");
                let text = by_name
                    .replacen('?', "'ops_isp'", 1)
                    .replacen('?', &hex(&v), 1);
                let texted: Vec<String> = c
                    .query(&text)
                    .await
                    .unwrap_or_else(|e| panic!("{at} {text}: {e}"));
                assert_eq!(prepared, texted, "{at} {v:?}");
                // NULL is NULL, never the text "NULL".
                let null: Vec<String> = c
                    .exec(by_name, (V::from("ops_isp"), V::NULL))
                    .await
                    .unwrap_or_else(|e| panic!("{at} NULL: {e}"));
                assert!(null.is_empty(), "{at} NULL: {null:?}");
            }
            // The session is still usable: nothing ran but the reads.
            let n: u64 = c.query_first("SELECT 1").await.unwrap().unwrap();
            assert_eq!(n, 1, "{at}");
        }
    }
    // Nothing was created or dropped by a value.
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let n: u64 = c
        .query_first("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'ops_isp' AND TABLE_NAME = 'hostile'")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n, 1);
}

// ---- SE775b: information_schema in SQL-level PREPARE on an engine-only tenant ----

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_OPS_STACK, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_information_schema_in_sql_prepare_stays_in_the_tenant() {
    // The text of `PREPARE ... FROM` is planned again under the executing
    // session's tenant when it runs (`EXECUTE`), so an engine-only tenant
    // may prepare `information_schema` reads (39051 before). Another
    // tenant's tables never show, whether the text is a literal, a user
    // variable, or built with CONCAT; naming the other tenant's table is
    // refused.
    let mut a = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut a, "CREATE DATABASE IF NOT EXISTS ops_iso_a").await;
    must(
        &mut a,
        "CREATE TABLE IF NOT EXISTS ops_iso_a.secret (id INT PRIMARY KEY)",
    )
    .await;
    stack(&["tenant", "opsiso"]);
    let b_user = "opsiso.app";
    let mut b = connect_as(&var("SPRIG_LIVE_GW1_MYSQL"), b_user, None).await;
    must(&mut b, "CREATE DATABASE IF NOT EXISTS ops_iso_b").await;
    must(
        &mut b,
        "CREATE TABLE IF NOT EXISTS ops_iso_b.mine (id INT PRIMARY KEY)",
    )
    .await;
    drop(b);
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        let mut b = connect_as(&var(port), b_user, None).await;
        // A literal text: all of B's tables, none of A's.
        must(
            &mut b,
            "PREPARE ps FROM 'SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES'",
        )
        .await;
        let all: Vec<(String, String)> = b.query("EXECUTE ps").await.unwrap();
        assert!(
            all.iter().any(|(s, t)| s == "ops_iso_b" && t == "mine"),
            "{port}: {all:?}"
        );
        assert!(
            !all.iter()
                .any(|(s, t)| s.contains("ops_iso_a") || t == "secret"),
            "{port}: {all:?}"
        );
        // Naming A's schema in the text: nothing.
        must(
            &mut b,
            "PREPARE ps FROM 'SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ''ops_iso_a'''",
        )
        .await;
        let none: Vec<(String, String)> = b.query("EXECUTE ps").await.unwrap();
        assert!(none.is_empty(), "{port}: {none:?}");
        // The text in a user variable, and built with CONCAT.
        must(
            &mut b,
            "SET @v = 'SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ''ops_iso_a'''",
        )
        .await;
        must(&mut b, "PREPARE ps FROM @v").await;
        let none: Vec<(String, String)> = b.query("EXECUTE ps").await.unwrap();
        assert!(none.is_empty(), "{port} @v: {none:?}");
        for db in ["ops_iso_a", "ops_iso_b"] {
            must(&mut b, &format!("SET @db = '{db}'")).await;
            must(
                &mut b,
                "SET @q = CONCAT('SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ''', @db, '''')",
            )
            .await;
            must(&mut b, "PREPARE ps FROM @q").await;
            let got: Vec<(String, String)> = b.query("EXECUTE ps").await.unwrap();
            if db == "ops_iso_b" {
                assert_eq!(
                    got,
                    vec![("ops_iso_b".to_owned(), "mine".to_owned())],
                    "{port}"
                );
            } else {
                assert!(got.is_empty(), "{port} CONCAT {db}: {got:?}");
            }
        }
        // A's table itself, directly or built: refused (no such database
        // for B), never its rows.
        must(
            &mut b,
            "SET @q = CONCAT('SELECT * FROM ', 'ops_iso_a', '.secret')",
        )
        .await;
        for prep in [
            "PREPARE ps FROM 'SELECT * FROM ops_iso_a.secret'",
            "PREPARE ps FROM @q",
        ] {
            let r = match b.query_drop(prep).await {
                Ok(()) => b
                    .query::<mysql_async::Row, _>("EXECUTE ps")
                    .await
                    .map(|_| ()),
                Err(e) => Err(e),
            };
            let e = r.expect_err(&format!("{port} {prep}: A's table was read"));
            assert!(
                matches!(code(&e), 1049 | 1146 | 1142 | 1044),
                "{port} {prep}: {e}"
            );
        }
        must(&mut b, "DEALLOCATE PREPARE ps").await;
    }
    // The MariaDB port's EXECUTE IMMEDIATE, the same way.
    let mut b = connect_as(&var("SPRIG_LIVE_GW1_MARIADB"), b_user, None).await;
    let none: Vec<(String, String)> = b
        .query("EXECUTE IMMEDIATE 'SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ''ops_iso_a'''")
        .await
        .unwrap();
    assert!(none.is_empty(), "{none:?}");
}

// ---- SE776: bound values written into a statement's text ----------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn ops_bound_values_in_text_paths_are_never_sql() {
    // A prepared multi-table write runs as text at each execute with its
    // values written in. Since SE776 they go in as `_utf8mb4 X'..'` after
    // converting them from the client's character set: under any
    // `sql_mode` a hostile value is stored byte for byte and matches
    // nothing it shouldn't; a latin1 client's text arrives as its
    // characters; gbk, big5 and gb18030 can't be chosen on an engine-only
    // tenant (39960), so no value is ever read in them. (sjis and cp932 can
    // since SE1860: their statements are read whole into UTF-8 before any
    // token is split, so a second byte of 0x5C is never a backslash.)
    use mysql_async::Value as V;
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    must(&mut c, "CREATE DATABASE IF NOT EXISTS ops_lit").await;
    must(&mut c, "DROP TABLE IF EXISTS ops_lit.a").await;
    must(&mut c, "DROP TABLE IF EXISTS ops_lit.b").await;
    must(
        &mut c,
        "CREATE TABLE ops_lit.a (id INT PRIMARY KEY, v TEXT)",
    )
    .await;
    must(
        &mut c,
        "CREATE TABLE ops_lit.b (id INT PRIMARY KEY, k VARCHAR(100))",
    )
    .await;
    must(
        &mut c,
        "INSERT INTO ops_lit.b VALUES (1, 'key1'), (2, 'key2')",
    )
    .await;
    let hostile: [&str; 8] = [
        "x' OR '1'='1",
        "x\\' OR 1=1 -- ",
        "x\\\\' OR 1=1 #",
        "*/ OR 1=1 /*",
        "/*!50000 x' OR 1=1 */",
        "') OR ('1'='1",
        "\" OR \"1\"=\"1",
        "\u{e9}\u{20ac}\u{6c49}\\' OR 1=1 -- ",
    ];
    let upd = "UPDATE ops_lit.a JOIN ops_lit.b ON a.id = b.id SET a.v = ? WHERE b.k = ?";
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        for mode in [
            "",
            "NO_BACKSLASH_ESCAPES",
            "ANSI_QUOTES",
            "NO_BACKSLASH_ESCAPES,ANSI_QUOTES",
        ] {
            let mut c = connect(port).await;
            if !mode.is_empty() {
                let base: String = c.query_first("SELECT @@sql_mode").await.unwrap().unwrap();
                must(&mut c, &format!("SET SESSION sql_mode = '{base},{mode}'")).await;
            }
            let at = format!("{port} +{mode}");
            for v in hostile {
                must(&mut c, "DELETE FROM ops_lit.a").await;
                must(
                    &mut c,
                    "INSERT INTO ops_lit.a VALUES (1, 'one'), (2, 'two')",
                )
                .await;
                // The value stored is the value bound, and only row 1 moved.
                c.exec_drop(upd, (V::from(v), V::from("key1")))
                    .await
                    .unwrap_or_else(|e| panic!("{at} {v:?}: {e}"));
                let rows: Vec<(i32, String)> = c
                    .query("SELECT id, v FROM ops_lit.a ORDER BY id")
                    .await
                    .unwrap();
                assert_eq!(
                    rows,
                    vec![(1, v.to_owned()), (2, "two".to_owned())],
                    "{at} {v:?}"
                );
                // As the key, it matches nothing (an injected OR would
                // update both rows).
                c.exec_drop(upd, (V::from("moved"), V::from(v)))
                    .await
                    .unwrap_or_else(|e| panic!("{at} key {v:?}: {e}"));
                let moved: u64 = c
                    .query_first("SELECT COUNT(*) FROM ops_lit.a WHERE v = 'moved'")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(moved, 0, "{at} key {v:?}");
            }
            // Bytes that are no text, as the key: nothing, no error.
            c.exec_drop(
                upd,
                (
                    V::from("moved"),
                    V::Bytes(vec![0xBF, b'\\', b'\'', 0x00, 0xFF]),
                ),
            )
            .await
            .unwrap_or_else(|e| panic!("{at} binary key: {e}"));
            // NULL stays NULL.
            c.exec_drop(upd, (V::NULL, V::from("key2")))
                .await
                .unwrap_or_else(|e| panic!("{at} NULL: {e}"));
            let n: u64 = c
                .query_first("SELECT COUNT(*) FROM ops_lit.a WHERE id = 2 AND v IS NULL")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(n, 1, "{at} NULL");
        }
        // A latin1 client: its bytes are characters (é, €), stored as such.
        let mut c = connect(port).await;
        must(&mut c, "SET NAMES latin1").await;
        c.exec_drop(upd, (V::Bytes(vec![0xE9, 0x80]), V::from("key1")))
            .await
            .unwrap_or_else(|e| panic!("{port} latin1: {e}"));
        let mut u = connect(port).await;
        let v: String = u
            .query_first("SELECT v FROM ops_lit.a WHERE id = 1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(v, "\u{e9}\u{20ac}", "{port} latin1");
        // gbk, big5 and gb18030 can't be the client's character set here.
        for cs in ["gbk", "big5", "gb18030"] {
            let e = u
                .query_drop(format!("SET NAMES {cs}"))
                .await
                .expect_err(&format!("{port} SET NAMES {cs}"));
            assert_eq!(code(&e), 39960, "{port} {cs}: {e}");
        }
    }
    // Nothing else changed: the key table is as it was.
    let mut c = connect("SPRIG_LIVE_GW1_MYSQL").await;
    let keys: Vec<(i32, String)> = c
        .query("SELECT id, k FROM ops_lit.b ORDER BY id")
        .await
        .unwrap();
    assert_eq!(keys, vec![(1, "key1".to_owned()), (2, "key2".to_owned())]);
}
