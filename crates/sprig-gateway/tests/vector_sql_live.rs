//! MariaDB 11.8's `VECTOR` in SQL on engine tables:
//! the `VECTOR(n)` type, the `VEC_*` functions and `VECTOR INDEX` DDL,
//! through a live gateway.
//!
//! - `vector_sql_matches_mariadb`: the differential suite. Every case of
//!   `tests/data/vector_sql_mariadb.json` (recorded from a `mariadb:11.8`
//!   container as a black box by `tools/vector-diff/record.py`) runs on the
//!   MariaDB port; rows, errors and warnings must equal MariaDB's, except
//!   the cases listed in [`KNOWN`] (each is a documented difference).
//! - `vector_sql_on_the_mysql_port`: the same type and index on the MySQL
//!   port (a SprigDB extension there), and the result metadata of a
//!   `VECTOR(n)` column on both ports (`VARBINARY(4n)`).
//! - `vector_writes_survive_a_leader_change`: three gateways; rows written
//!   before and after the unit's leader stops are all there, with the
//!   exact nearest neighbours, on every gateway.
//!
//! Runs on the stack of `tools/live/stack.sh`:
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test vector_sql_live -- --ignored --test-threads 1 \
//!     vector_sql_matches_mariadb vector_sql_on_the_mysql_port
//! # three gateways:
//! SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3 && tools/live/stack.sh tenant live
//! export SPRIG_LIVE_STACK=tools/live/stack.sh
//! export SPRIG_LIVE_TENANT_ID=$(tools/live/stack.sh ctl -o json tenant show live | jq .tenant_id)
//! cargo test -p sprig-gateway --test vector_sql_live -- --ignored vector_writes_survive_a_leader_change
//! ```
//!
//! The variables are `stack.sh env`'s (`SPRIG_LIVE_USER`,
//! `SPRIG_LIVE_PASSWORD`, `SPRIG_LIVE_GW<n>_MYSQL` / `_MARIADB` / `_HTTP`),
//! plus `SPRIG_LIVE_STACK` and `SPRIG_LIVE_TENANT_ID` for the three-gateway
//! test. Works in the databases `vecdiff`, `vecport` and `vecmulti`,
//! dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::many_single_char_names,
    missing_docs
)]

use std::time::{Duration, Instant};

use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts, Value};
use serde_json::Value as Json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Cases whose answer differs from MariaDB's, by statement, with why.
const KNOWN: &[(&str, &str)] = &[
    (
        "CREATE TABLE t10 (id INT PRIMARY KEY, v VECTOR)",
        "the same 1064; MariaDB also lists a second condition, 1063, in SHOW WARNINGS",
    ),
    (
        "CREATE TABLE t11 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v, id))",
        "the same 1064; MariaDB quotes from just after the comma (' id))'), ours from the comma",
    ),
    (
        "CREATE TABLE t25 (id INT PRIMARY KEY, v VECTOR(2) DEFAULT x'00')",
        "the same 1067; MariaDB also lists a 1292 warning naming no table, at row 0",
    ),
    (
        "CREATE TABLE t27 (id INT PRIMARY KEY, v VECTOR(2) DEFAULT 'abcdefgh')",
        "the same 1067; MariaDB also lists a 1292 warning naming no table, at row 0",
    ),
    (
        "CREATE TABLE t30 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) M=1.5)",
        "MariaDB's 1064 says 'Only integers allowed as number here'; ours is the plain syntax error at the same token",
    ),
    (
        "ALTER TABLE m3 MODIFY v VECTOR(2) NOT NULL",
        "the same 1265; MariaDB also lists 1138 'Invalid use of NULL value' in SHOW WARNINGS (any type)",
    ),
    (
        "INSERT IGNORE INTO d2 VALUES (6, NULL, 1)",
        "the engine refuses NULL into a NOT NULL column of a one-row INSERT even under IGNORE (1048, any type); MariaDB warns and stores the zero vector",
    ),
    (
        "SELECT id, HEX(v) FROM d2 ORDER BY id",
        "follows from the case above: row 6 isn't there",
    ),
    (
        "INSERT INTO e1 (id, v) SELECT 2, e FROM e1 WHERE id = 1",
        "an ENUM column reaches INSERT ... SELECT as its number: 4078 'bigint unsigned', where MariaDB checks its text (1292)",
    ),
    (
        "INSERT INTO e1 (id, v) SELECT 3, s FROM e1 WHERE id = 1",
        "a SET column, as the ENUM case above",
    ),
    (
        "INSERT INTO w1 (id, v) VALUES (3, NOW())",
        "the engine refuses the current time stored into a non-temporal column first (39960); MariaDB says 4078",
    ),
];

fn var(k: &str) -> String {
    std::env::var(k)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("{k} is not set (a live test: see this file's docs)"))
}

async fn conn(addr: &str, db: Option<&str>) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(db)
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    Conn::new(opts).await.unwrap()
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// A value as `mariadb -B` prints it (`NULL` as `None`).
fn text(v: &Value) -> Option<String> {
    let raw = match v {
        Value::NULL => return None,
        // `mariadb -B` prints the string `NULL` as it prints SQL NULL.
        Value::Bytes(b) if b.as_slice() == b"NULL" => return None,
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        other => other.as_sql(true).trim_matches('\'').to_owned(),
    };
    Some(batch_escaped(&raw))
}

/// Text as `mariadb -B` escapes it.
fn batch_escaped(raw: &str) -> String {
    let mut s = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => s.push_str("\\\\"),
            '\n' => s.push_str("\\n"),
            '\t' => s.push_str("\\t"),
            '\0' => s.push_str("\\0"),
            c => s.push(c),
        }
    }
    s
}

/// What one statement answered: rows or an error, then `SHOW WARNINGS`.
#[derive(Debug, PartialEq)]
struct Answer {
    rows: Option<Vec<Vec<Option<String>>>>,
    error: Option<(u16, String)>,
    warnings: Vec<(String, u16, String)>,
}

async fn answer(c: &mut Conn, sql: &str) -> Answer {
    let (rows, error) = match c.query_iter(sql).await {
        Ok(mut r) => {
            let mut rows = Vec::new();
            let got: Result<Vec<mysql_async::Row>, _> = r.collect().await;
            match got {
                Ok(v) => {
                    for row in v {
                        rows.push(row.unwrap().iter().map(text).collect());
                    }
                    (Some(rows), None)
                }
                Err(mysql_async::Error::Server(e)) => (None, Some((e.code, e.message))),
                Err(e) => panic!("{sql}: {e}"),
            }
        }
        Err(mysql_async::Error::Server(e)) => (None, Some((e.code, e.message))),
        Err(e) => panic!("{sql}: {e}"),
    };
    let w: Vec<(String, String, String)> = c.query("SHOW WARNINGS").await.unwrap();
    let warnings = w
        .into_iter()
        .map(|(l, code, m)| (l, code.parse().unwrap_or(0), batch_escaped(&m)))
        .collect();
    Answer {
        rows,
        error,
        warnings,
    }
}

fn recorded(c: &Json) -> Answer {
    let rows = c["rows"].as_array().map(|r| {
        r.iter()
            .map(|row| {
                row.as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .collect()
    });
    let error = c["error"].as_array().map(|e| {
        (
            e[0].as_u64().unwrap() as u16,
            e[1].as_str().unwrap().to_owned(),
        )
    });
    let warnings = c["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| {
            (
                w[0].as_str().unwrap().to_owned(),
                w[1].as_u64().unwrap() as u16,
                w[2].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    Answer {
        rows,
        error,
        warnings,
    }
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn vector_sql_matches_mariadb() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/vector_sql_mariadb.json"
    );
    let data: Json = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let addr = var("SPRIG_LIVE_GW1_MARIADB");
    let mut c = conn(&addr, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS vecdiff").await;
    must(&mut c, "CREATE DATABASE vecdiff").await;
    must(&mut c, "USE vecdiff").await;
    for f in data["fixture"].as_array().unwrap() {
        must(&mut c, f.as_str().unwrap()).await;
    }
    drop(c);
    let cases = data["cases"].as_array().unwrap();
    let (mut equal, mut known, mut differ) = (0usize, 0usize, Vec::new());
    for case in cases {
        let sql = case["sql"].as_str().unwrap();
        let setup = case["setup"].as_str().unwrap();
        // Each case in a session of its own, as the recorder ran it.
        let mut c = conn(&addr, Some("vecdiff")).await;
        if !setup.is_empty() {
            must(&mut c, setup).await;
        }
        let got = answer(&mut c, sql).await;
        let _ = c.disconnect().await;
        let want = recorded(case);
        if got == want {
            equal += 1;
        } else if KNOWN.iter().any(|(s, _)| *s == sql) {
            known += 1;
            println!(
                "KNOWN #{} {sql}\n  mariadb: {want:?}\n  sprigdb: {got:?}",
                case["id"]
            );
        } else {
            println!(
                "DIFF #{} {sql}\n  mariadb: {want:?}\n  sprigdb: {got:?}",
                case["id"]
            );
            differ.push(case["id"].as_u64().unwrap());
        }
    }
    println!(
        "vector differential: {} cases, {equal} equal, {known} known differences, {} different",
        cases.len(),
        differ.len()
    );
    let mut c = conn(&addr, None).await;
    must(&mut c, "DROP DATABASE vecdiff").await;
    assert!(
        differ.is_empty(),
        "cases that differ from MariaDB: {differ:?}"
    );
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn vector_sql_on_the_mysql_port() {
    let mut m = conn(&var("SPRIG_LIVE_GW1_MYSQL"), None).await;
    must(&mut m, "DROP DATABASE IF EXISTS vecport").await;
    must(&mut m, "CREATE DATABASE vecport").await;
    must(&mut m, "USE vecport").await;
    must(
        &mut m,
        "CREATE TABLE p (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX iv (v) DISTANCE=cosine M=8)",
    )
    .await;
    must(
        &mut m,
        "INSERT INTO p VALUES (1, VEC_FromText('[1,0,0]')), (2, VEC_FromText('[0,1,0]')), (3, VEC_FromText('[1,1,0]'))",
    )
    .await;
    let (_, create): (String, String) =
        m.query_first("SHOW CREATE TABLE p").await.unwrap().unwrap();
    assert!(create.contains("`v` vector(3) NOT NULL"), "{create}");
    assert!(
        create.contains("VECTOR KEY `iv` (`v`) `DISTANCE`='cosine' `M`='8'"),
        "{create}"
    );
    let near: Vec<(i64, String)> = m
        .query("SELECT id, VEC_ToText(v) FROM p ORDER BY VEC_DISTANCE(v, VEC_FromText('[1,0.1,0]')) LIMIT 2")
        .await
        .unwrap();
    assert_eq!(near, vec![(1, "[1,0,0]".into()), (3, "[1,1,0]".into())]);
    let e = m
        .query_drop("INSERT INTO p VALUES (4, VEC_FromText('[1,2]'))")
        .await
        .unwrap_err();
    assert!(
        matches!(&e, mysql_async::Error::Server(s) if s.code == 1292),
        "{e}"
    );
    let e = m
        .query_drop("CREATE TABLE q (v VECTOR(3), VECTOR INDEX (v))")
        .await
        .unwrap_err();
    assert!(
        matches!(&e, mysql_async::Error::Server(s) if s.code == 1252),
        "{e}"
    );
    // Result metadata: VARBINARY(4n) on both ports.
    let mut a = conn(&var("SPRIG_LIVE_GW1_MARIADB"), Some("vecport")).await;
    for c in [&mut m, &mut a] {
        let r = c.query_iter("SELECT v FROM p WHERE id = 1").await.unwrap();
        let cols = r.columns().unwrap();
        let col = &cols[0];
        assert_eq!(col.column_type(), ColumnType::MYSQL_TYPE_VAR_STRING);
        assert_eq!(col.character_set(), 63);
        assert_eq!(col.column_length(), 12);
        r.drop_result().await.unwrap();
    }
    drop(a);
    must(&mut m, "DROP DATABASE vecport").await;
}

/// Gateway n's (MySQL, HTTP) addresses, n from 1 to 3.
fn gateways() -> Vec<(String, String)> {
    (1..=3)
        .map(|n| {
            (
                var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
                var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            )
        })
        .collect()
}

async fn http_get(addr: &str, path: &str) -> Json {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return Json::Null;
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    if s.write_all(req.as_bytes()).await.is_err() {
        return Json::Null;
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(body).unwrap_or(Json::Null)
}

/// The gateway (from 1) among `up` that leads `unit`.
async fn leader(gw: &[(String, String)], unit: u64, up: &[usize]) -> Option<usize> {
    for &n in up {
        let v = http_get(&gw[n - 1].1, "/admin/v1/engine/units").await;
        if v["units"].as_array().is_some_and(|a| {
            a.iter()
                .any(|u| u["unit"].as_u64() == Some(unit) && u["leading"].as_bool() == Some(true))
        }) {
            return Some(n);
        }
    }
    None
}

fn stack(cmd: &str, n: usize) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args([cmd, &format!("gw{n}")])
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {cmd} gw{n}");
}

/// Row `i`'s vector: four values from its number.
fn vec_of(i: i64) -> [f32; 4] {
    let x = i as f32;
    [
        x.sin(),
        (x * 0.7).cos(),
        (x * 0.3).sin() + 0.5,
        1.0 / (1.0 + x),
    ]
}

fn text_of(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x:e}")).collect();
    format!("[{}]", parts.join(","))
}

/// The exact cosine top 5 of `rows` for `q`, as MariaDB computes the
/// distance (products in `f32`, sums in `f64`).
fn top5(rows: &[(i64, [f32; 4])], q: &[f32; 4]) -> Vec<i64> {
    let mut d: Vec<(f64, i64)> = rows
        .iter()
        .map(|(id, v)| {
            let (mut dot, mut na, mut nb) = (0f64, 0f64, 0f64);
            for k in 0..4 {
                dot += f64::from(v[k] * q[k]);
                na += f64::from(v[k] * v[k]);
                nb += f64::from(q[k] * q[k]);
            }
            (1.0 - dot / (na * nb).sqrt(), *id)
        })
        .collect();
    d.sort_by(|a, b| a.partial_cmp(b).unwrap());
    d.iter().take(5).map(|x| x.1).collect()
}

async fn wait_for<F, Fut, T>(what: &str, secs: u64, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let start = Instant::now();
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(
            start.elapsed() < Duration::from_secs(secs),
            "{what}: not within {secs} s"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The rows (id, vector text) and the cosine top 5 one gateway answers.
async fn read(addr: &str, q: &[f32; 4]) -> Option<(Vec<(i64, String)>, Vec<i64>)> {
    let (host, port) = addr.rsplit_once(':')?;
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().ok()?)
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(Some("vecmulti"))
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    let mut c = Conn::new(opts).await.ok()?;
    let rows: Vec<(i64, String)> = c.query("SELECT id, HEX(v) FROM t ORDER BY id").await.ok()?;
    let top: Vec<i64> = c
        .query(format!(
            "SELECT id FROM t ORDER BY VEC_DISTANCE(v, VEC_FromText('{}')) LIMIT 5",
            text_of(q)
        ))
        .await
        .ok()?;
    Some((rows, top))
}

fn hex_of(v: &[f32; 4]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(32);
    for b in v.iter().flat_map(|x| x.to_le_bytes()) {
        let _ = write!(s, "{b:02X}");
    }
    s
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW{1,2,3}_MYSQL/_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_STACK, SPRIG_LIVE_TENANT_ID; tools/live/README.md"]
async fn vector_writes_survive_a_leader_change() {
    let gw = gateways();
    let unit: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let mut c = conn(&gw[0].0, None).await;
    must(&mut c, "DROP DATABASE IF EXISTS vecmulti").await;
    must(&mut c, "CREATE DATABASE vecmulti").await;
    must(&mut c, "USE vecmulti").await;
    must(
        &mut c,
        "CREATE TABLE t (id INT PRIMARY KEY, v VECTOR(4) NOT NULL, VECTOR INDEX (v) DISTANCE=cosine)",
    )
    .await;
    let mut rows: Vec<(i64, [f32; 4])> = Vec::new();
    for chunk in (1..=200).collect::<Vec<i64>>().chunks(50) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|&i| format!("({i}, VEC_FromText('{}'))", text_of(&vec_of(i))))
            .collect();
        must(&mut c, &format!("INSERT INTO t VALUES {}", vals.join(","))).await;
        rows.extend(chunk.iter().map(|&i| (i, vec_of(i))));
    }
    drop(c);
    let a = wait_for("a leader", 30, || leader(&gw, unit, &[1, 2, 3])).await;
    println!("leader before: gw{a}");
    stack("stop", a);
    let rest: Vec<usize> = (1..=3).filter(|&n| n != a).collect();
    let b = wait_for("a new leader", 60, || leader(&gw, unit, &rest)).await;
    println!("leader after: gw{b}");
    // Writes through a gateway that didn't lead before.
    let w = rest[0];
    let mut c = wait_for("a session on the new cluster", 60, || {
        let addr = gw[w - 1].0.clone();
        async move {
            let mut c = conn(&addr, Some("vecmulti")).await;
            c.query_drop("SELECT 1 FROM t LIMIT 1").await.ok()?;
            Some(c)
        }
    })
    .await;
    let vals: Vec<String> = (201..=300)
        .map(|i| format!("({i}, VEC_FromText('{}'))", text_of(&vec_of(i))))
        .collect();
    must(&mut c, &format!("INSERT INTO t VALUES {}", vals.join(","))).await;
    rows.extend((201..=300).map(|i| (i, vec_of(i))));
    for i in (1..=100).step_by(2) {
        let v = vec_of(i + 1000);
        must(
            &mut c,
            &format!(
                "UPDATE t SET v = VEC_FromText('{}') WHERE id = {i}",
                text_of(&v)
            ),
        )
        .await;
        rows.iter_mut().find(|r| r.0 == i).unwrap().1 = v;
    }
    must(&mut c, "DELETE FROM t WHERE id > 275").await;
    rows.retain(|r| r.0 <= 275);
    let e = c
        .query_drop("INSERT INTO t VALUES (999, VEC_FromText('[1,2,3]'))")
        .await
        .unwrap_err();
    assert!(
        matches!(&e, mysql_async::Error::Server(s) if s.code == 1292),
        "{e}"
    );
    drop(c);
    let q = [0.3f32, -0.2, 0.9, 0.1];
    let want_rows: Vec<(i64, String)> = rows.iter().map(|(i, v)| (*i, hex_of(v))).collect();
    let want_top = top5(&rows, &q);
    for &n in &rest {
        let (got_rows, got_top) =
            wait_for(&format!("gw{n} answers"), 60, || read(&gw[n - 1].0, &q)).await;
        assert_eq!(got_rows.len(), 275, "gw{n}");
        assert_eq!(got_rows, want_rows, "gw{n}");
        assert_eq!(got_top, want_top, "gw{n}");
    }
    // The stopped gateway comes back and answers the same.
    stack("start", a);
    let (got_rows, got_top) = wait_for(&format!("gw{a} answers again"), 120, || {
        let addr = gw[a - 1].0.clone();
        let (want_rows, q) = (want_rows.clone(), q);
        async move {
            let r = read(&addr, &q).await?;
            (r.0 == want_rows).then_some(r)
        }
    })
    .await;
    assert_eq!(got_rows, want_rows, "gw{a}");
    assert_eq!(got_top, want_top, "gw{a}");
    println!("vector leader change: 275 rows and the cosine top 5 equal on all three gateways");
    let mut c = conn(&gw[b - 1].0, None).await;
    must(&mut c, "DROP DATABASE vecmulti").await;
}
