//! `KeyValue` API namespaces as engine objects (LLD 33 build step 1, P8),
//! live on the stack of `tools/live/stack.sh`:
//!
//! - `kv_namespaces_are_engine_objects`: the five verbs on one object,
//!   versions (Exec's writes change them), preconditions, expiry, pages,
//!   no SQL-era tables made, `FT.*` and other databases refused, locations
//!   39960, rights checked by the gateway.
//! - `kv_namespace_moves_from_its_tables`: after `kv_dump` wrote keys of
//!   every type through the previous binary (SQL-era tables) and the
//!   gateway restarted on this one, they are copied into the object on
//!   first use, every key, element, expiry and version, then the tables
//!   are dropped.
//! - `kv_namespace_through_a_leader_change` (`up 3`): writes through every
//!   gateway, the leader stopped, every key read back through the others,
//!   writes again, the old leader back.
//! - `kv_transcript` / `kv_dump`: the REST and gRPC differential and the
//!   upgrade check: each writes what the API answered (versions numbered by
//!   first appearance) to `SPRIG_KV_TRANSCRIPT` / `SPRIG_KV_DUMP`, to be
//!   compared between two binaries (target/delegate/p8/scripts).
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_BIN SPRIG_OPS_STACK=$PWD/tools/live/stack.sh
//! cargo test -p sprig-gateway --test kv_engine_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeMap;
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
use sprig_api::proto::v1::key_value_client::KeyValueClient;
use sprig_api::proto::v1::{
    KvDeleteRequest, KvExecRequest, KvGetRequest, KvPutRequest, KvScanRequest,
};
use tonic::transport::{Channel, Endpoint};

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: see tools/live/README.md"))
}

fn user() -> String {
    var("SPRIG_LIVE_USER")
}

fn password() -> String {
    var("SPRIG_LIVE_PASSWORD")
}

type Http = Client<HttpConnector, Full<Bytes>>;

fn http() -> Http {
    Client::builder(TokioExecutor::new()).build_http()
}

/// Gateway `n`'s HTTP address (`SPRIG_LIVE_GW1_HTTP` for 1, else from the
/// port base).
fn http_addr(n: u64) -> String {
    if n == 1 {
        return var("SPRIG_LIVE_GW1_HTTP");
    }
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    format!("127.0.0.1:{}", base + 100 * n + 1)
}

async fn call_as(h: &Http, gw: u64, who: (&str, &str), path: &str, body: &Value) -> (u16, Value) {
    let req = hyper::Request::builder()
        .method("POST")
        .uri(format!("http://{}{path}", http_addr(gw)))
        .header("content-type", "application/json")
        .header(
            "authorization",
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("{}:{}", who.0, who.1))
            ),
        )
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    match h.request(req).await {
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

/// `KeyValue.<rpc>` over REST on gateway `gw` as the stack's user.
async fn kv(h: &Http, gw: u64, db: &str, ns: &str, rpc: &str, body: &Value) -> (u16, Value) {
    let (u, p) = (user(), password());
    call_as(
        h,
        gw,
        (&u, &p),
        &format!("/v1/databases/{db}/namespaces/{ns}:{rpc}"),
        body,
    )
    .await
}

async fn sql_conn() -> Conn {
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
    Conn::new(o).await.unwrap()
}

fn server_code(e: &mysql_async::Error) -> u16 {
    match e {
        mysql_async::Error::Server(s) => s.code,
        _ => 0,
    }
}

/// A call that may find its namespace being moved onto the engine (39131,
/// retryable): asked again until it isn't, for up to 2 minutes.
async fn kv_moved(h: &Http, db: &str, ns: &str, rpc: &str, body: &Value) -> (u16, Value) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (st, v) = kv(h, 1, db, ns, rpc, body).await;
        if st == 200 || !v.to_string().contains("39131") || Instant::now() > deadline {
            return (st, v);
        }
        println!("moving: {v}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `Exec` over REST: the reply.
async fn exec(h: &Http, db: &str, ns: &str, cmd: &[&str]) -> Value {
    let (st, v) = kv(h, 1, db, ns, "exec", &json!({ "command": cmd })).await;
    assert_eq!(st, 200, "{cmd:?}: {v}");
    v["reply"].clone()
}

fn ver(v: &Value) -> u64 {
    v["version"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| v["version"].as_u64())
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn kv_namespaces_are_engine_objects() {
    const DB: &str = "kvo_one";
    let mut c = sql_conn().await;
    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {DB}")).await;
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    let h = http();
    // Put, Get, versions and preconditions.
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "a", "text": "one", "if_absent": true}),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    let v1 = ver(&v);
    assert!(v1 > 0, "{v}");
    let (_, g) = kv(&h, 1, DB, "carts", "get", &json!({"key": "a"})).await;
    assert_eq!(g["found"], json!(true), "{g}");
    assert_eq!(g["entry"]["text"], json!("one"), "{g}");
    assert_eq!(ver(&g["entry"]), v1, "{g}");
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "a", "text": "x", "if_absent": true}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("39722"), "{st} {v}");
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "a", "text": "x", "if_version": (v1 ^ 1).to_string()}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("39721"), "{st} {v}");
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "a", "text": "two", "if_version": v1.to_string()}),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    let v2 = ver(&v);
    assert_ne!(v1, v2);
    // Exec reads the API's key and its writes change the version.
    assert_eq!(exec(&h, DB, "carts", &["GET", "a"]).await, json!("two"));
    assert_eq!(exec(&h, DB, "carts", &["APPEND", "a", "!"]).await, json!(4));
    let (_, g) = kv(&h, 1, DB, "carts", "get", &json!({"key": "a"})).await;
    assert_eq!(g["entry"]["text"], json!("two!"), "{g}");
    assert_ne!(ver(&g["entry"]), v2, "{g}");
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "delete",
        &json!({"key": "a", "if_version": v2.to_string()}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("39721"), "{st} {v}");
    // Structures, expiry, wrong type.
    assert_eq!(
        exec(&h, DB, "carts", &["HSET", "h", "f", "v", "g", "w"]).await,
        json!(2)
    );
    assert_eq!(
        exec(&h, DB, "carts", &["RPUSH", "l", "x", "y", "z"]).await,
        json!(3)
    );
    assert_eq!(
        exec(
            &h,
            DB,
            "carts",
            &["ZADD", "z", "-inf", "lo", "+inf", "hi", "1.5", "mid"]
        )
        .await,
        json!(3)
    );
    let (st, v) = kv(&h, 1, DB, "carts", "get", &json!({"key": "h"})).await;
    assert!(st >= 400 && v.to_string().contains("39730"), "{st} {v}");
    let (st, _) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "t", "text": "soon", "ttl_ms": 1500}),
    )
    .await;
    assert_eq!(st, 200);
    let (_, g) = kv(&h, 1, DB, "carts", "get", &json!({"key": "t"})).await;
    let exp: i64 = g["entry"]["expires_at_ms"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(exp > 0, "{g}");
    let ttl = exec(&h, DB, "carts", &["PTTL", "t"])
        .await
        .as_i64()
        .unwrap();
    assert!((1..=1500).contains(&ttl), "{ttl}");
    tokio::time::sleep(Duration::from_millis(1700)).await;
    let (_, g) = kv(&h, 1, DB, "carts", "get", &json!({"key": "t"})).await;
    assert_eq!(g["found"], json!(false), "{g}");
    // Scan: every type, key order, pages.
    for i in 0..25 {
        let (st, _) = kv(
            &h,
            1,
            DB,
            "carts",
            "put",
            &json!({"key": format!("p/{i:02}"), "text": "v"}),
        )
        .await;
        assert_eq!(st, 200);
    }
    let (_, s) = kv(&h, 1, DB, "carts", "scan", &json!({"prefix": ""})).await;
    let keys: Vec<&str> = s["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap())
        .collect();
    assert_eq!(&keys[..5], &["a", "h", "l", "p/00", "p/01"], "{s}");
    let types: Vec<&str> = s["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["type"].as_str().unwrap())
        .collect();
    assert_eq!(&types[..3], &["string", "hash", "list"]);
    let mut all = Vec::new();
    let mut token = String::new();
    loop {
        let (st, s) = kv(
            &h,
            1,
            DB,
            "carts",
            "scan",
            &json!({"prefix": "p/", "limit": 10, "page_token": token}),
        )
        .await;
        assert_eq!(st, 200, "{s}");
        for e in s["entries"].as_array().unwrap() {
            all.push(e["key"].as_str().unwrap().to_owned());
        }
        token = s["next_page_token"].as_str().unwrap_or("").to_owned();
        if token.is_empty() {
            break;
        }
    }
    assert_eq!(all.len(), 25, "{all:?}");
    assert!(all.windows(2).all(|w| w[0] < w[1]));
    // One database: SELECT 0 only; no FT.*; DBSIZE counts this namespace.
    let r = exec(&h, DB, "carts", &["SELECT", "1"]).await;
    assert!(r.to_string().contains("out of range"), "{r}");
    let r = exec(&h, DB, "carts", &["FT._LIST"]).await;
    assert!(r.get("error").is_some(), "{r}");
    assert_eq!(exec(&h, DB, "carts", &["DBSIZE"]).await, json!(29));
    // Another namespace sees none of it.
    let (_, s) = kv(&h, 1, DB, "other", "scan", &json!({"prefix": ""})).await;
    assert_eq!(s["entries"].as_array().map_or(0, Vec::len), 0, "{s}");
    assert_eq!(exec(&h, DB, "other", &["DBSIZE"]).await, json!(0));
    // Locations aren't on the engine yet.
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "g", "text": "x", "location": {"latitude": 1.0, "longitude": 2.0}}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("39960"), "{st} {v}");
    // No SQL-era tables; the namespace reads as SQL's read-only tables.
    for t in ["__sprig_ke_carts", "__sprig_kz_carts"] {
        let r = c.query_drop(format!("SELECT * FROM {DB}.{t}")).await;
        assert_eq!(
            r.as_ref().map_err(server_code).err(),
            Some(1146),
            "{t}: {r:?}"
        );
    }
    let rows: Vec<(Vec<u8>, String, Option<Vec<u8>>)> = c
        .query(format!(
            "SELECT k, type, v FROM {DB}.carts WHERE k IN ('a', 'h', 'l') ORDER BY k"
        ))
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (b"a".to_vec(), "string".to_owned(), Some(b"two!".to_vec())),
            (b"h".to_vec(), "hash".to_owned(), None),
            (b"l".to_vec(), "list".to_owned(), None),
        ]
    );
    let fields: Vec<(Vec<u8>, Vec<u8>)> = c
        .query(format!(
            "SELECT field, value FROM {DB}.carts__hash WHERE k = 'h' ORDER BY field"
        ))
        .await
        .unwrap();
    assert_eq!(
        fields,
        vec![
            (b"f".to_vec(), b"v".to_vec()),
            (b"g".to_vec(), b"w".to_vec())
        ]
    );
    let items: Vec<(u64, Vec<u8>)> = c
        .query(format!(
            "SELECT idx, item FROM {DB}.carts__list WHERE k = 'l' ORDER BY idx"
        ))
        .await
        .unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0], (0, b"x".to_vec()));
    let zs: Vec<(Vec<u8>, Option<f64>, i64)> = c
        .query(format!(
            "SELECT member, score, score_class FROM {DB}.carts__zset WHERE k = 'z' ORDER BY member"
        ))
        .await
        .unwrap();
    assert_eq!(zs.len(), 3, "{zs:?}");
    let n: Option<i64> = c
        .query_first(format!(
            "SELECT COUNT(*) FROM {DB}.carts WHERE k LIKE 'p/%'"
        ))
        .await
        .unwrap();
    assert_eq!(n, Some(25));
    let r = c
        .query_drop(format!(
            "INSERT INTO {DB}.carts (k, type) VALUES ('w', 'string')"
        ))
        .await;
    assert_eq!(r.as_ref().map_err(server_code).err(), Some(39729), "{r:?}");
    // Rights, checked by the gateway: a user with SELECT only.
    let ro = "kvo_reader";
    let _ = c
        .query_drop(format!("DROP USER IF EXISTS '{ro}'@'%'"))
        .await;
    c.query_drop(format!(
        "CREATE USER '{ro}'@'%' IDENTIFIED BY 'Kvo-read-pw-1'"
    ))
    .await
    .unwrap();
    c.query_drop(format!("GRANT SELECT ON {DB}.* TO '{ro}'@'%'"))
        .await
        .unwrap();
    let tenant_user = user();
    let prefix = tenant_user
        .split_once('.')
        .map_or(String::new(), |(t, _)| format!("{t}."));
    let who = format!("{prefix}{ro}");
    let (st, g) = call_as(
        &h,
        1,
        (&who, "Kvo-read-pw-1"),
        &format!("/v1/databases/{DB}/namespaces/carts:get"),
        &json!({"key": "p/00"}),
    )
    .await;
    assert_eq!((st, &g["found"]), (200, &json!(true)), "{g}");
    let (st, v) = call_as(
        &h,
        1,
        (&who, "Kvo-read-pw-1"),
        &format!("/v1/databases/{DB}/namespaces/carts:put"),
        &json!({"key": "p/00", "text": "no"}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("1142"), "{st} {v}");
    let (st, v) = call_as(
        &h,
        1,
        (&who, "Kvo-read-pw-1"),
        &format!("/v1/databases/{DB}/namespaces/carts:exec"),
        &json!({"command": ["SET", "p/00", "no"]}),
    )
    .await;
    assert!(
        st == 200
            && v["reply"]["error"]
                .as_str()
                .is_some_and(|e| e.contains("NOPERM")),
        "{st} {v}"
    );
    let _ = c
        .query_drop(format!("DROP USER IF EXISTS '{ro}'@'%'"))
        .await;
    // A database dropped and made again starts with no namespaces.
    c.query_drop(format!("DROP DATABASE {DB}")).await.unwrap();
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    let (_, s) = kv(&h, 1, DB, "carts", "scan", &json!({"prefix": ""})).await;
    assert_eq!(s["entries"].as_array().map_or(0, Vec::len), 0, "{s}");
    let _ = c.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// The version `kv_dump` saw for `key` in dump file `path` (its `scan`
/// lines).
fn dumped_version(path: &str, key: &str) -> u64 {
    let text = std::fs::read_to_string(path).unwrap();
    for line in text.lines() {
        if let Some(j) = line.strip_prefix("scan ") {
            let e: Value = serde_json::from_str(j).unwrap();
            if e["key"] == json!(key) {
                return ver(&e);
            }
        }
    }
    panic!("{key} not in {path}");
}

/// The upgrade's checks: run after `kv_dump` wrote `kvo_up.carts` through
/// the old binary (`SPRIG_KV_POPULATE`, dump in `SPRIG_KV_DUMP_OLD`) and
/// the gateway restarted on this binary over the same state. (User SQL
/// can't make the SQL-era tables: their names are reserved, so only the
/// old binary's API makes them.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_KV_DUMP_OLD after kv_dump on the old binary; tools/live/README.md"]
async fn kv_namespace_moves_from_its_tables() {
    const DB: &str = "kvo_up";
    let old = var("SPRIG_KV_DUMP_OLD");
    let mut c = sql_conn().await;
    let h = http();
    // The first call may find the copy still running (39131).
    let (st, g) = kv_moved(&h, DB, "carts", "get", &json!({"key": "s/0000"})).await;
    assert_eq!(st, 200, "{g}");
    assert_eq!(g["entry"]["text"], json!("value 0"), "{g}");
    let v0 = dumped_version(&old, "s/0000");
    assert_eq!(ver(&g["entry"]), v0, "the old version is kept: {g}");
    let (_, g) = kv(&h, 1, DB, "carts", "get", &json!({"key": "t/ttl"})).await;
    let exp: i64 = g["entry"]["expires_at_ms"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(exp > 0, "the expiry is kept: {g}");
    assert_eq!(exec(&h, DB, "carts", &["HLEN", "h/big"]).await, json!(600));
    assert_eq!(
        exec(&h, DB, "carts", &["HGET", "h/big", "f599"]).await,
        json!("v599")
    );
    assert_eq!(exec(&h, DB, "carts", &["LLEN", "l/long"]).await, json!(701));
    assert_eq!(
        exec(&h, DB, "carts", &["LINDEX", "l/long", "0"]).await,
        json!("head")
    );
    assert_eq!(
        exec(&h, DB, "carts", &["LINDEX", "l/long", "-1"]).await,
        json!("i699")
    );
    assert_eq!(
        exec(&h, DB, "carts", &["ZRANGE", "z/s", "0", "-1", "WITHSCORES"]).await,
        json!([["lo", "-inf"], ["neg", -7.0], ["mid", 2.5], ["hi", "inf"]])
    );
    assert!(
        exec(&h, DB, "carts", &["PTTL", "h/small"])
            .await
            .as_i64()
            .unwrap()
            > 0
    );
    // The SQL-era tables are gone; the namespace reads from SQL as its
    // object's tables.
    for t in ["__sprig_ke_carts", "__sprig_kz_carts"] {
        let r = c.query_drop(format!("SELECT * FROM {DB}.{t}")).await;
        assert_eq!(
            r.as_ref().map_err(server_code).err(),
            Some(1146),
            "{t}: {r:?}"
        );
    }
    let n: Option<i64> = c
        .query_first(format!(
            "SELECT COUNT(*) FROM {DB}.carts__hash WHERE k = 'h/big'"
        ))
        .await
        .unwrap();
    assert_eq!(n, Some(600));
    let n: Option<i64> = c
        .query_first(format!(
            "SELECT COUNT(*) FROM {DB}.carts WHERE type = 'string'"
        ))
        .await
        .unwrap();
    assert_eq!(n, Some(1102));
    // Compare-and-set on the kept version, then on the old one again.
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "s/0000", "text": "new", "if_version": v0.to_string()}),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "s/0000", "text": "again", "if_version": v0.to_string()}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("39721"), "{st} {v}");
}

/// The node leading `unit`, as gateway `n` sees it.
async fn leader_of(h: &Http, n: u64, unit: u64) -> Option<u64> {
    let req = hyper::Request::builder()
        .method("GET")
        .uri(format!("http://{}/admin/v1/engine/units", http_addr(n)))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let r = h.request(req).await.ok()?;
    if r.status().as_u16() != 200 {
        return None;
    }
    let b = r.into_body().collect().await.ok()?.to_bytes();
    let v: Value = serde_json::from_slice(&b).ok()?;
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

fn tenant_id() -> u64 {
    let bin = format!("{}/sprigctl", var("SPRIG_LIVE_BIN"));
    let out = std::process::Command::new(bin)
        .arg("--endpoint")
        .arg(var("SPRIG_LIVE_ADMIN"))
        .args(["-o", "json", "tenant", "show", &var("SPRIG_LIVE_TENANT")])
        .output()
        .expect("sprigctl runs");
    let v: Value = serde_json::from_slice(&out.stdout).expect("tenant show");
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .unwrap()
}

/// A call through the gateways `gws` in turn until one answers 200 (a
/// gateway that can't reach a leader yet answers retryably), for up to 2
/// minutes; the answer and how many tries it took.
async fn kv_retry(
    h: &Http,
    gws: &[u64],
    db: &str,
    ns: &str,
    rpc: &str,
    body: &Value,
) -> (Value, u32) {
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut k = 0usize;
    loop {
        let gw = gws[k % gws.len()];
        k += 1;
        let (st, v) = kv(h, gw, db, ns, rpc, body).await;
        if st == 200 {
            return (v, u32::try_from(k).unwrap());
        }
        assert!(
            Instant::now() < deadline,
            "{rpc} {body} via gw{gw}: {st} {v}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 3`, SPRIG_LIVE_PORT, SPRIG_LIVE_TENANT, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_OPS_STACK; tools/live/README.md"]
async fn kv_namespace_through_a_leader_change() {
    const DB: &str = "kvo_ha";
    let h = http();
    let tenant = tenant_id();
    let (u, p) = (user(), password());
    let (st, v) = call_as(
        &h,
        1,
        (&u, &p),
        "/v1/databases/-/sql:execute",
        &json!({"sql": format!("CREATE DATABASE IF NOT EXISTS {DB}")}),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    // Writes through every gateway (the followers forward them).
    let mut want: BTreeMap<String, String> = BTreeMap::new();
    for i in 0..60u64 {
        let k = format!("k{i:03}");
        let gw = 1 + i % 3;
        let (st, v) = kv(
            &h,
            gw,
            DB,
            "sessions",
            "put",
            &json!({"key": k, "text": format!("v{i}")}),
        )
        .await;
        assert_eq!(st, 200, "put {k} via gw{gw}: {v}");
        want.insert(k, format!("v{i}"));
    }
    let (r, _) = kv_retry(
        &h,
        &[2],
        DB,
        "sessions",
        "exec",
        &json!({"command": ["HSET", "h", "a", "1", "b", "2"]}),
    )
    .await;
    assert_eq!(r["reply"], json!(2), "{r}");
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
    stack(&["kill", &format!("gw{l1}")]);
    let up: Vec<u64> = (1..=3).filter(|n| *n != l1).collect();
    let started = Instant::now();
    let mut l2 = None;
    for _ in 0..240 {
        if let Some(l) = leader_of(&h, up[0], tenant).await
            && l != l1
        {
            l2 = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let l2 = l2.expect("a new leader");
    println!(
        "leader after: node {l2} ({} ms)",
        started.elapsed().as_millis()
    );
    // Every key through the gateways still up.
    let mut tries = 0;
    for (k, v) in &want {
        let (g, n) = kv_retry(&h, &up, DB, "sessions", "get", &json!({"key": k})).await;
        tries += n;
        assert_eq!(g["entry"]["text"], json!(v), "{k}: {g}");
    }
    println!("60 reads after the change took {tries} tries");
    let (r, _) = kv_retry(
        &h,
        &up,
        DB,
        "sessions",
        "exec",
        &json!({"command": ["HGETALL", "h"]}),
    )
    .await;
    assert_eq!(r["reply"], json!({"a": "1", "b": "2"}), "{r}");
    // Writes go on, then the old leader comes back and serves them too.
    for i in 60..80u64 {
        let k = format!("k{i:03}");
        kv_retry(
            &h,
            &up,
            DB,
            "sessions",
            "put",
            &json!({"key": k, "text": format!("v{i}")}),
        )
        .await;
        want.insert(k, format!("v{i}"));
    }
    stack(&["start", &format!("gw{l1}")]);
    let (s, _) = kv_retry(
        &h,
        &[l1],
        DB,
        "sessions",
        "scan",
        &json!({"prefix": "k", "limit": 1000}),
    )
    .await;
    let got: BTreeMap<String, String> = s["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["key"].as_str().unwrap().to_owned(),
                e["text"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect();
    assert_eq!(got, want);
}

/// Versions numbered by first appearance, and long numbers in messages
/// replaced, so two binaries' answers compare.
struct Norm {
    seen: BTreeMap<String, usize>,
}

impl Norm {
    fn version(&mut self, v: &str) -> String {
        let n = self.seen.len();
        format!("v{}", self.seen.entry(v.to_owned()).or_insert(n))
    }

    fn value(&mut self, v: &Value) -> Value {
        match v {
            Value::Object(m) => Value::Object(
                m.iter()
                    .map(|(k, x)| {
                        let x = match (k.as_str(), x) {
                            ("version", Value::String(s)) => Value::String(self.version(s)),
                            ("version", Value::Number(n)) => {
                                Value::String(self.version(&n.to_string()))
                            }
                            ("message" | "error", Value::String(s)) => {
                                let mut out = String::new();
                                for w in s.split(' ') {
                                    let w2 = w.trim_end_matches([',', ';']);
                                    if w2.len() >= 6 && w2.bytes().all(|b| b.is_ascii_digit()) {
                                        out.push_str(&self.version(w2));
                                    } else {
                                        out.push_str(w);
                                    }
                                    out.push(' ');
                                }
                                Value::String(out.trim_end().to_owned())
                            }
                            _ => self.value(x),
                        };
                        (k.clone(), x)
                    })
                    .collect(),
            ),
            Value::Array(a) => Value::Array(a.iter().map(|x| self.value(x)).collect()),
            other => other.clone(),
        }
    }
}

/// The differential's script: (rpc, request). Versions in requests are
/// `$n`: the n-th version answered so far.
fn script() -> Vec<(&'static str, Value)> {
    vec![
        ("get", json!({"key": "a"})),
        ("put", json!({"key": "a", "text": "one"})),
        ("get", json!({"key": "a"})),
        ("put", json!({"key": "a", "text": "x", "if_absent": true})),
        (
            "put",
            json!({"key": "a", "text": "two", "if_version": "$0"}),
        ),
        (
            "put",
            json!({"key": "a", "text": "three", "if_version": "$0"}),
        ),
        (
            "put",
            json!({"key": "nope", "text": "x", "if_exists": true}),
        ),
        ("put", json!({"key": "b", "value": "AAEC/w=="})),
        ("get", json!({"key": "b"})),
        ("put", json!({"key": "", "text": "x"})),
        ("exec", json!({"command": ["HSET", "h", "f", "v"]})),
        ("get", json!({"key": "h"})),
        ("put", json!({"key": "h", "text": "s", "if_exists": true})),
        ("exec", json!({"command": ["RPUSH", "l", "1", "2"]})),
        ("exec", json!({"command": ["ZADD", "z", "1", "m"]})),
        ("exec", json!({"command": ["SADD", "s", "m"]})),
        ("exec", json!({"command": ["INCRBY", "n", "5"]})),
        ("exec", json!({"command": ["GET", "a"]})),
        ("exec", json!({"command": ["MGET", "a", "b", "zz"]})),
        ("exec", json!({"command": ["TYPE", "z"]})),
        ("exec", json!({"command": ["HGETALL", "h"]})),
        ("exec", json!({"command": ["LRANGE", "l", "0", "-1"]})),
        ("exec", json!({"command": ["NOSUCH"]})),
        ("exec", json!({"command": ["GET"]})),
        ("scan", json!({"prefix": ""})),
        ("scan", json!({"prefix": "", "limit": 2})),
        ("scan", json!({"prefix": "", "limit": 2, "page_token": "b"})),
        ("delete", json!({"key": "a", "if_version": "1"})),
        ("delete", json!({"key": "a"})),
        ("delete", json!({"key": "a"})),
        ("get", json!({"key": "a"})),
        ("exec", json!({"command": ["DBSIZE"]})),
        ("put", json!({"key": "h", "text": "s"})),
        ("exec", json!({"command": ["TYPE", "h"]})),
    ]
}

fn versions_in(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::Object(m) => {
            for (k, x) in m {
                if k == "version" {
                    if let Some(s) = x.as_str()
                        && !out.contains(&s.to_owned())
                    {
                        out.push(s.to_owned());
                    }
                } else {
                    versions_in(x, out);
                }
            }
        }
        Value::Array(a) => a.iter().for_each(|x| versions_in(x, out)),
        _ => {}
    }
}

fn resolve(body: &Value, versions: &[String]) -> Value {
    let mut b = body.clone();
    if let Some(s) = b.get("if_version").and_then(Value::as_str)
        && let Some(i) = s.strip_prefix('$')
    {
        let n: usize = i.parse().unwrap();
        b["if_version"] = json!(versions.get(n).cloned().unwrap_or_default());
    }
    b
}

/// gRPC `KeyValue.<rpc>` with `body` (the REST request's fields), as REST
/// would answer it (status and the JSON of the reply).
async fn grpc(ch: Channel, db: &str, ns: &str, rpc: &str, body: &Value) -> (u16, Value) {
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{}:{}", user(), password()))
    );
    let s = |k: &str| body.get(k).and_then(Value::as_str).unwrap_or("").to_owned();
    let mut c = KeyValueClient::new(ch);
    macro_rules! req {
        ($m:expr) => {{
            let mut r = tonic::Request::new($m);
            r.metadata_mut()
                .insert("authorization", auth.parse().unwrap());
            r
        }};
    }
    let entry = |e: &sprig_api::proto::v1::KvEntry| {
        json!({"key": e.key, "type": e.r#type, "text": e.text,
               "value": base64::engine::general_purpose::STANDARD.encode(&e.value),
               "version": e.version.to_string(), "expires_at_ms": e.expires_at_ms.to_string()})
    };
    let ver = body
        .get("if_version")
        .and_then(Value::as_str)
        .and_then(|v| v.parse().ok());
    let r: Result<Value, tonic::Status> = match rpc {
        "get" => c
            .get(req!(KvGetRequest { database: db.into(), namespace: ns.into(), key: s("key") }))
            .await
            .map(|r| {
                let r = r.into_inner();
                json!({"found": r.found, "entry": r.entry.as_ref().map(entry)})
            }),
        "put" => c
            .put(req!(KvPutRequest {
                database: db.into(),
                namespace: ns.into(),
                key: s("key"),
                value: base64::engine::general_purpose::STANDARD.decode(s("value")).unwrap_or_default(),
                text: s("text"),
                if_version: ver,
                if_absent: body.get("if_absent").and_then(Value::as_bool).unwrap_or(false),
                if_exists: body.get("if_exists").and_then(Value::as_bool).unwrap_or(false),
                ttl_ms: 0,
                ..Default::default()
            }))
            .await
            .map(|r| json!({"version": r.into_inner().version.to_string()})),
        "delete" => c
            .delete(req!(KvDeleteRequest { database: db.into(), namespace: ns.into(), key: s("key"), if_version: ver }))
            .await
            .map(|r| json!({"deleted": r.into_inner().deleted})),
        "scan" => c
            .scan(req!(KvScanRequest {
                database: db.into(),
                namespace: ns.into(),
                prefix: s("prefix"),
                page_token: s("page_token"),
                limit: body.get("limit").and_then(Value::as_u64).map_or(0, |l| u32::try_from(l).unwrap()),
            }))
            .await
            .map(|r| {
                let r = r.into_inner();
                json!({"entries": r.entries.iter().map(entry).collect::<Vec<_>>(), "next_page_token": r.next_page_token})
            }),
        _ => c
            .exec(req!(KvExecRequest {
                database: db.into(),
                namespace: ns.into(),
                command: body["command"].as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_owned()).collect(),            }))
            .await
            .map(|r| json!({"reply": format!("{:?}", r.into_inner().reply)})),
    };
    match r {
        Ok(v) => (200, v),
        Err(s) => (
            u16::try_from(i32::from(s.code())).unwrap_or(0),
            json!({"error": s.message()}),
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_KV_TRANSCRIPT; tools/live/README.md"]
async fn kv_transcript() {
    const DB: &str = "kvo_diff";
    let mut c = sql_conn().await;
    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {DB}")).await;
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    let h = http();
    let ch = Endpoint::from_shared(format!("http://{}", var("SPRIG_LIVE_GW1_HTTP")))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for (proto, ns) in [("rest", "rest_ns"), ("grpc", "grpc_ns")] {
        let mut norm = Norm {
            seen: BTreeMap::new(),
        };
        let mut versions = Vec::new();
        for (i, (rpc, body)) in script().into_iter().enumerate() {
            let b = resolve(&body, &versions);
            let (st, v) = if proto == "rest" {
                kv(&h, 1, DB, ns, rpc, &b).await
            } else {
                grpc(ch.clone(), DB, ns, rpc, &b).await
            };
            versions_in(&v, &mut versions);
            let shown = norm.value(&v);
            out.push(format!("{proto} {i:02} {rpc} {body} -> {st} {shown}"));
        }
    }
    let text = out.join("\n") + "\n";
    print!("{text}");
    std::fs::write(var("SPRIG_KV_TRANSCRIPT"), text).unwrap();
    let _ = c.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// Writes keys of every type into `kvo_up.carts` through the API (when
/// `SPRIG_KV_POPULATE` is set), then everything the API reads back of
/// them to `SPRIG_KV_DUMP`: run on the old binary with it set, then on
/// the new one without (the upgrade check: the two dumps are equal).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_KV_DUMP; tools/live/README.md"]
async fn kv_dump() {
    const DB: &str = "kvo_up";
    let h = http();
    if std::env::var("SPRIG_KV_POPULATE").is_ok() {
        let (u, p) = (user(), password());
        let (st, v) = call_as(
            &h,
            1,
            (&u, &p),
            "/v1/databases/-/sql:execute",
            &json!({"sql": format!("CREATE DATABASE IF NOT EXISTS {DB}")}),
        )
        .await;
        assert_eq!(st, 200, "{v}");
        for i in 0..1100 {
            let (st, v) = kv(
                &h,
                1,
                DB,
                "carts",
                "put",
                &json!({"key": format!("s/{i:04}"), "text": format!("value {i}")}),
            )
            .await;
            assert_eq!(st, 200, "{v}");
        }
        let (st, v) = kv(
            &h,
            1,
            DB,
            "carts",
            "put",
            &json!({"key": "t/ttl", "text": "t", "ttl_ms": 86_400_000}),
        )
        .await;
        assert_eq!(st, 200, "{v}");
        let mut hset = vec!["HSET".to_owned(), "h/big".to_owned()];
        for i in 0..600 {
            hset.push(format!("f{i}"));
            hset.push(format!("v{i}"));
        }
        let hs: Vec<&str> = hset.iter().map(String::as_str).collect();
        exec(&h, DB, "carts", &hs).await;
        let items: Vec<String> = (0..700).map(|i| format!("i{i}")).collect();
        let mut rp = vec!["RPUSH", "l/long"];
        rp.extend(items.iter().map(String::as_str));
        exec(&h, DB, "carts", &rp).await;
        exec(&h, DB, "carts", &["LPUSH", "l/long", "head"]).await;
        exec(&h, DB, "carts", &["SADD", "st/m", "a", "b", "c"]).await;
        exec(
            &h,
            DB,
            "carts",
            &[
                "ZADD", "z/s", "-inf", "lo", "2.5", "mid", "+inf", "hi", "-7", "neg",
            ],
        )
        .await;
        exec(&h, DB, "carts", &["HSET", "h/small", "x", "1"]).await;
        exec(&h, DB, "carts", &["PEXPIRE", "h/small", "86400000"]).await;
        exec(&h, DB, "carts", &["SET", "s/bin", "\u{0}\u{1}x"]).await;
    }
    let mut out = Vec::new();
    let mut token = String::new();
    let mut keys = Vec::new();
    loop {
        let (st, s) = kv_moved(
            &h,
            DB,
            "carts",
            "scan",
            &json!({"prefix": "", "limit": 1000, "page_token": token}),
        )
        .await;
        assert_eq!(st, 200, "{s}");
        for e in s["entries"].as_array().unwrap() {
            out.push(format!("scan {e}"));
            keys.push((
                e["key"].as_str().unwrap().to_owned(),
                e["type"].as_str().unwrap().to_owned(),
            ));
        }
        token = s["next_page_token"].as_str().unwrap_or("").to_owned();
        if token.is_empty() {
            break;
        }
    }
    for (k, t) in &keys {
        let cmd: Vec<&str> = match t.as_str() {
            "hash" => vec!["HGETALL", k],
            "list" => vec!["LRANGE", k, "0", "-1"],
            "set" => vec!["SMEMBERS", k],
            "zset" => vec!["ZRANGE", k, "0", "-1", "WITHSCORES"],
            _ => vec!["GET", k],
        };
        let mut r = exec(&h, DB, "carts", &cmd).await;
        if t == "set"
            && let Value::Array(a) = &mut r
        {
            a.sort_by_key(ToString::to_string);
        }
        out.push(format!("{} {k} {r}", cmd[0]));
    }
    let text = out.join("\n") + "\n";
    println!("{} lines", out.len());
    std::fs::write(var("SPRIG_KV_DUMP"), text).unwrap();
}
