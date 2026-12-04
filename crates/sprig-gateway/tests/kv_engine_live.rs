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
//! - `kv_namespaces_are_catalog_objects` (P8 slice 2b): names reserved
//!   (CREATE TABLE / VIEW of one 1050, DDL on one 1347, a namespace named
//!   as a table 1050), grants on the namespace's name, SQL reads equal to
//!   Exec's on both SQL ports, `DROP DATABASE` releasing the names.
//! - `kv_row_level_security` (P8 slice 3): a key policy hides other users'
//!   keys from Get, Scan, Delete, Exec (reads, writes, KEYS, SCAN, DBSIZE),
//!   gRPC and the SQL relations; writes outside it 39363; scripts and
//!   commands the guard can't tell 39366; a value policy reaches the
//!   element relations through the key row.
//! - `redis_row_level_security` (SE1190-SE1192): a key policy on
//!   `redis.db3` binds the Redis listener as it binds the API: hidden keys
//!   read as absent through every read, writes 39363, pipelines command by
//!   command, `MULTI`/`EXEC` with the refused command's error in its place,
//!   `WATCH`, scripts and what reaches another database 39366, keyspace
//!   notifications and `PUBSUB CHANNELS` without hidden keys' names, the
//!   SQL relations on both ports, on every gateway of the stack.
//! - `redis_dump` / `redis_policy_attaches_after_upgrade`: the upgrade
//!   check for Redis databases (keys written by the previous binary, dumps
//!   equal after, a policy attaches and binds).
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
    grpc_as(ch, (&user(), &password()), db, ns, rpc, body).await
}

/// [`grpc`] as the login `who` (user, password).
async fn grpc_as(
    ch: Channel,
    who: (&str, &str),
    db: &str,
    ns: &str,
    rpc: &str,
    body: &Value,
) -> (u16, Value) {
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{}:{}", who.0, who.1))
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

/// A login of the stack's tenant (`<tenant>.<name>`).
fn login_of(name: &str) -> String {
    let u = user();
    let prefix = u
        .split_once('.')
        .map_or(String::new(), |(t, _)| format!("{t}."));
    format!("{prefix}{name}")
}

async fn sql_conn_as(addr: &str, who: &str, pw: &str) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(who))
        .pass(Some(pw))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.unwrap()
}

fn code_of(r: &Result<(), mysql_async::Error>) -> Option<u16> {
    r.as_ref().err().map(server_code)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn kv_namespaces_are_catalog_objects() {
    const DB: &str = "kvc_one";
    let mut c = sql_conn().await;
    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {DB}")).await;
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    c.query_drop(format!("CREATE TABLE {DB}.orders (id INT PRIMARY KEY)"))
        .await
        .unwrap();
    let h = http();
    // Keys of every type.
    let (st, v) = kv(
        &h,
        1,
        DB,
        "carts",
        "put",
        &json!({"key": "a", "text": "one"}),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    for cmd in [
        &["HSET", "h", "f", "v", "g", "w"][..],
        &["RPUSH", "l", "x", "y"],
        &["SADD", "s", "m1", "m2"],
        &["ZADD", "z", "1.5", "m", "-inf", "n"],
    ] {
        exec(&h, DB, "carts", cmd).await;
    }
    // The names are taken, the five relations' too.
    for st in [
        format!("CREATE TABLE {DB}.carts (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {DB}.carts__hash (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {DB}.carts__zset (id INT PRIMARY KEY)"),
        format!("CREATE VIEW {DB}.carts AS SELECT 1 AS x"),
        format!("RENAME TABLE {DB}.orders TO {DB}.carts__set"),
    ] {
        let r = c.query_drop(&st).await;
        assert_eq!(code_of(&r), Some(1050), "{st}: {r:?}");
    }
    for st in [
        format!("DROP TABLE {DB}.carts"),
        format!("ALTER TABLE {DB}.carts ADD COLUMN x INT"),
        format!("TRUNCATE TABLE {DB}.carts__hash"),
    ] {
        let r = c.query_drop(&st).await;
        assert!(matches!(code_of(&r), Some(1347 | 39729)), "{st}: {r:?}");
    }
    // A namespace can't take a relation's name.
    let (st, v) = kv(
        &h,
        1,
        DB,
        "orders",
        "put",
        &json!({"key": "a", "text": "x"}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("1050"), "{st} {v}");
    // The SQL relations answer what Exec answers, on both SQL ports.
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        let mut s = sql_conn_as(&var(port), &user(), &password()).await;
        let keys: Vec<(Vec<u8>, String)> = s
            .query(format!("SELECT k, type FROM {DB}.carts ORDER BY k"))
            .await
            .unwrap();
        let types: Vec<(String, String)> = keys
            .iter()
            .map(|(k, t)| (String::from_utf8_lossy(k).into_owned(), t.clone()))
            .collect();
        let mut want = Vec::new();
        for k in ["a", "h", "l", "s", "z"] {
            let t = exec(&h, DB, "carts", &["TYPE", k]).await;
            want.push((k.to_owned(), t.as_str().unwrap_or_default().to_owned()));
        }
        assert_eq!(types, want, "{port}");
        let hv: Vec<(Vec<u8>, Vec<u8>)> = s
            .query(format!(
                "SELECT field, value FROM {DB}.carts__hash WHERE k = 'h' ORDER BY field"
            ))
            .await
            .unwrap();
        assert_eq!(
            hv,
            vec![
                (b"f".to_vec(), b"v".to_vec()),
                (b"g".to_vec(), b"w".to_vec())
            ],
            "{port}"
        );
        let l: Vec<Vec<u8>> = s
            .query(format!(
                "SELECT item FROM {DB}.carts__list WHERE k = 'l' ORDER BY idx"
            ))
            .await
            .unwrap();
        assert_eq!(l, vec![b"x".to_vec(), b"y".to_vec()], "{port}");
        let m: Vec<Vec<u8>> = s
            .query(format!(
                "SELECT member FROM {DB}.carts__set WHERE k = 's' ORDER BY member"
            ))
            .await
            .unwrap();
        assert_eq!(m, vec![b"m1".to_vec(), b"m2".to_vec()], "{port}");
        let z: Vec<(Vec<u8>, Option<f64>, i64)> = s
            .query(format!(
                "SELECT member, score, score_class FROM {DB}.carts__zset WHERE k = 'z' ORDER BY member"
            ))
            .await
            .unwrap();
        assert_eq!(
            z,
            vec![(b"m".to_vec(), Some(1.5), 0), (b"n".to_vec(), None, -1)],
            "{port}"
        );
    }
    // A grant on the namespace's name.
    let ro = "kvc_reader";
    let _ = c
        .query_drop(format!("DROP USER IF EXISTS '{ro}'@'%'"))
        .await;
    c.query_drop(format!(
        "CREATE USER '{ro}'@'%' IDENTIFIED BY 'Kvc-read-pw-1'"
    ))
    .await
    .unwrap();
    let who = login_of(ro);
    let (st, v) = call_as(
        &h,
        1,
        (&who, "Kvc-read-pw-1"),
        &format!("/v1/databases/{DB}/namespaces/carts:get"),
        &json!({"key": "a"}),
    )
    .await;
    assert!(st >= 400 && v.to_string().contains("1142"), "{st} {v}");
    c.query_drop(format!("GRANT SELECT ON {DB}.carts TO '{ro}'@'%'"))
        .await
        .unwrap();
    let (st, g) = call_as(
        &h,
        1,
        (&who, "Kvc-read-pw-1"),
        &format!("/v1/databases/{DB}/namespaces/carts:get"),
        &json!({"key": "a"}),
    )
    .await;
    assert_eq!((st, &g["found"]), (200, &json!(true)), "{g}");
    let mut s = sql_conn_as(&var("SPRIG_LIVE_GW1_MYSQL"), &who, "Kvc-read-pw-1").await;
    let n: Option<i64> = s
        .query_first(format!("SELECT COUNT(*) FROM {DB}.carts"))
        .await
        .unwrap();
    assert_eq!(n, Some(5));
    drop(s);
    let _ = c
        .query_drop(format!("DROP USER IF EXISTS '{ro}'@'%'"))
        .await;
    // DROP DATABASE takes the namespace: the names are free again and a
    // database made again has no keys.
    c.query_drop(format!("DROP DATABASE {DB}")).await.unwrap();
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    let (_, s) = kv(&h, 1, DB, "carts", "scan", &json!({"prefix": ""})).await;
    assert_eq!(s["entries"].as_array().map_or(0, Vec::len), 0, "{s}");
    c.query_drop(format!(
        "CREATE TABLE {DB}.carts__hash (id INT PRIMARY KEY)"
    ))
    .await
    .unwrap();
    c.query_drop(format!("CREATE TABLE {DB}.carts (id INT PRIMARY KEY)"))
        .await
        .unwrap();
    let _ = c.query_drop(format!("DROP DATABASE {DB}")).await;
}

/// The keys of a `KEYS`/`SCAN`/`SMEMBERS`... reply as text (REST's JSON).
fn reply_keys(v: &Value) -> std::collections::BTreeSet<String> {
    let list = v
        .as_array()
        .map(|a| {
            // SCAN: [cursor, [keys]].
            if a.len() == 2 && a[1].is_array() {
                a[1].as_array().unwrap().clone()
            } else {
                a.clone()
            }
        })
        .or_else(|| v.get("set").and_then(Value::as_array).cloned())
        .unwrap_or_default();
    list.iter()
        .filter_map(|x| x.as_str().map(str::to_owned))
        .collect()
}

fn set_of(v: &[&str]) -> std::collections::BTreeSet<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_HTTP, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn kv_row_level_security() {
    const DB: &str = "kvr_one";
    const PW: &str = "Kvr-suite-pw-1";
    let mut c = sql_conn().await;
    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS {DB}")).await;
    c.query_drop(format!("CREATE DATABASE {DB}")).await.unwrap();
    let h = http();
    // The owner's keys: alice's, bob's.
    for (k, t) in [
        ("kvr_alice:s1", "v"),
        ("kvr_alice:s2", "v"),
        ("kvr_bob:s1", "v"),
    ] {
        let (st, v) = kv(&h, 1, DB, "keys", "put", &json!({"key": k, "text": t})).await;
        assert_eq!(st, 200, "{v}");
    }
    for cmd in [
        &["HSET", "kvr_alice:h", "f1", "a", "f2", "b"][..],
        &["HSET", "kvr_bob:h", "f1", "a", "f2", "b"],
        &["SADD", "kvr_bob:set", "m1", "m2"],
        &["ZADD", "kvr_bob:z", "1", "m1"],
        &["ZADD", "kvr_alice:z", "2", "m2"],
    ] {
        exec(&h, DB, "keys", cmd).await;
    }
    for u in ["kvr_alice", "kvr_bob"] {
        let _ = c.query_drop(format!("DROP USER IF EXISTS '{u}'@'%'")).await;
        c.query_drop(format!("CREATE USER '{u}'@'%' IDENTIFIED BY '{PW}'"))
            .await
            .unwrap();
        c.query_drop(format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON {DB}.* TO '{u}'@'%'"
        ))
        .await
        .unwrap();
    }
    // A policy on an element relation is refused; on the key table it
    // binds the whole namespace.
    let r = c
        .query_drop(format!(
            "CREATE POLICY kvr_bad ON {DB}.keys__hash USING (k = 'x')"
        ))
        .await;
    assert_eq!(code_of(&r), Some(39364), "{r:?}");
    for st in [
        format!(
            "CREATE POLICY kvr_own ON {DB}.keys USING (k LIKE CONCAT(SUBSTRING_INDEX(CURRENT_USER(), '@', 1), ':%'))"
        ),
        format!("ALTER TABLE {DB}.keys ENABLE ROW LEVEL SECURITY"),
    ] {
        c.query_drop(&st)
            .await
            .unwrap_or_else(|e| panic!("{st}: {e}"));
    }
    let alice = login_of("kvr_alice");
    let a = (alice.as_str(), PW);
    let ak = |rpc: &str, body: Value| {
        let h = h.clone();
        let rpc = rpc.to_owned();
        async move {
            call_as(
                &h,
                1,
                a,
                &format!("/v1/databases/{DB}/namespaces/keys:{rpc}"),
                &body,
            )
            .await
        }
    };
    let ax = |cmd: &[&str]| ak("exec", json!({ "command": cmd }));
    // Get, Scan, Delete, Put.
    let (st, g) = ak("get", json!({"key": "kvr_bob:s1"})).await;
    assert_eq!((st, &g["found"]), (200, &json!(false)), "hidden Get: {g}");
    let (st, g) = ak("get", json!({"key": "kvr_alice:s1"})).await;
    assert_eq!((st, &g["found"]), (200, &json!(true)), "own Get: {g}");
    let (_, sc) = ak("scan", json!({"prefix": "kvr_", "limit": 2})).await;
    let mut seen = std::collections::BTreeSet::new();
    let mut page = sc;
    loop {
        for e in page["entries"].as_array().unwrap() {
            seen.insert(e["key"].as_str().unwrap().to_owned());
        }
        let t = page["next_page_token"].as_str().unwrap_or("").to_owned();
        if t.is_empty() {
            break;
        }
        page = ak(
            "scan",
            json!({"prefix": "kvr_", "limit": 2, "page_token": t}),
        )
        .await
        .1;
    }
    assert_eq!(
        seen,
        set_of(&["kvr_alice:h", "kvr_alice:s1", "kvr_alice:s2", "kvr_alice:z"]),
        "Scan"
    );
    let (st, d) = ak("delete", json!({"key": "kvr_bob:s1"})).await;
    assert_eq!(
        (st, &d["deleted"]),
        (200, &json!(false)),
        "hidden Delete: {d}"
    );
    for k in ["kvr_bob:s1", "kvr_bob:new"] {
        let (st, v) = ak("put", json!({"key": k, "text": "x"})).await;
        assert!(
            st >= 400 && v.to_string().contains("39363"),
            "Put {k}: {st} {v}"
        );
    }
    let (st, v) = ak("put", json!({"key": "kvr_alice:new", "text": "x"})).await;
    assert_eq!(st, 200, "own Put: {v}");
    // Exec reads.
    let r = |v: (u16, Value)| {
        assert_eq!(v.0, 200, "{}", v.1);
        v.1["reply"].clone()
    };
    assert_eq!(
        r(ax(&["GET", "kvr_bob:s1"]).await),
        Value::Null,
        "GET hidden"
    );
    assert_eq!(r(ax(&["GET", "kvr_alice:s1"]).await), json!("v"), "GET own");
    assert_eq!(
        r(ax(&["EXISTS", "kvr_bob:s1", "kvr_bob:h"]).await),
        json!(0)
    );
    assert_eq!(r(ax(&["HGET", "kvr_bob:h", "f1"]).await), Value::Null);
    assert!(reply_keys(&r(ax(&["HGETALL", "kvr_bob:h"]).await)).is_empty());
    assert!(reply_keys(&r(ax(&["SMEMBERS", "kvr_bob:set"]).await)).is_empty());
    assert!(reply_keys(&r(ax(&["ZRANGE", "kvr_bob:z", "0", "-1"]).await)).is_empty());
    assert_eq!(
        reply_keys(&r(ax(&["ZRANGE", "kvr_alice:z", "0", "-1"]).await)),
        set_of(&["m2"])
    );
    assert_eq!(
        r(ax(&["MGET", "kvr_alice:s1", "kvr_bob:s1"]).await),
        json!(["v", null])
    );
    assert_eq!(r(ax(&["TYPE", "kvr_bob:h"]).await), json!("none"));
    assert!(reply_keys(&r(ax(&["SUNION", "kvr_bob:set"]).await)).is_empty());
    let own = set_of(&[
        "kvr_alice:h",
        "kvr_alice:new",
        "kvr_alice:s1",
        "kvr_alice:s2",
        "kvr_alice:z",
    ]);
    assert_eq!(reply_keys(&r(ax(&["KEYS", "kvr_*"]).await)), own, "KEYS");
    assert_eq!(
        reply_keys(&r(
            ax(&["SCAN", "0", "MATCH", "kvr_*", "COUNT", "1000"]).await
        )),
        own,
        "SCAN"
    );
    assert_eq!(r(ax(&["DBSIZE"]).await), json!(5), "DBSIZE");
    // Exec writes.
    assert_eq!(
        r(ax(&["DEL", "kvr_bob:s1", "kvr_bob:h"]).await),
        json!(0),
        "DEL hidden"
    );
    for cmd in [
        &["SET", "kvr_bob:new", "x"][..],
        &["HSET", "kvr_bob:h", "f9", "z"],
        &["APPEND", "kvr_bob:s1", "z"],
        &["EXPIRE", "kvr_bob:s1", "100"],
        &["RENAME", "kvr_bob:s1", "kvr_alice:stolen"],
        &["COPY", "kvr_bob:s1", "kvr_alice:copy"],
        &["SUNIONSTORE", "kvr_alice:u", "kvr_bob:set"],
        &["MSET", "kvr_alice:m", "1", "kvr_bob:m", "2"],
    ] {
        let (st, v) = ax(cmd).await;
        assert!(
            st >= 400 && v.to_string().contains("39363"),
            "{cmd:?}: {st} {v}"
        );
    }
    for cmd in [
        &[
            "EVAL",
            "return redis.call('GET', KEYS[1])",
            "1",
            "kvr_bob:s1",
        ][..],
        &["SORT", "kvr_bob:set", "BY", "nosort", "GET", "kvr_bob:s1"],
        &["RANDOMKEY"],
        &["FLUSHDB"],
    ] {
        let (st, v) = ax(cmd).await;
        assert!(
            st >= 400 && v.to_string().contains("39366"),
            "{cmd:?}: {st} {v}"
        );
    }
    assert_eq!(r(ax(&["SET", "kvr_alice:new2", "x"]).await), json!("OK"));
    assert_eq!(r(ax(&["DEL", "kvr_alice:new2"]).await), json!(1));
    // gRPC as alice.
    let ch = Endpoint::from_shared(format!("http://{}", var("SPRIG_LIVE_GW1_HTTP")))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let (st, g) = grpc_as(
        ch.clone(),
        a,
        DB,
        "keys",
        "get",
        &json!({"key": "kvr_bob:s1"}),
    )
    .await;
    assert_eq!((st, &g["found"]), (200, &json!(false)), "gRPC Get: {g}");
    let (_, sc) = grpc_as(
        ch.clone(),
        a,
        DB,
        "keys",
        "scan",
        &json!({"prefix": "kvr_bob"}),
    )
    .await;
    assert_eq!(
        sc["entries"].as_array().map_or(9, Vec::len),
        0,
        "gRPC Scan: {sc}"
    );
    let (st, v) = grpc_as(
        ch.clone(),
        a,
        DB,
        "keys",
        "put",
        &json!({"key": "kvr_bob:g", "text": "x"}),
    )
    .await;
    assert!(
        st != 200 && (v.to_string().contains("39363") || v.to_string().contains("row-level")),
        "gRPC Put: {st} {v}"
    );
    let (st, hidden) = grpc_as(
        ch.clone(),
        a,
        DB,
        "keys",
        "exec",
        &json!({"command": ["GET", "kvr_bob:s1"]}),
    )
    .await;
    assert_eq!(st, 200, "{hidden}");
    let (_, none) = grpc_as(
        ch.clone(),
        a,
        DB,
        "keys",
        "exec",
        &json!({"command": ["GET", "kvr_none:x"]}),
    )
    .await;
    let (_, mine) = grpc_as(
        ch.clone(),
        a,
        DB,
        "keys",
        "exec",
        &json!({"command": ["GET", "kvr_alice:s1"]}),
    )
    .await;
    assert_eq!(hidden, none, "gRPC Exec GET hidden");
    assert_ne!(mine, none, "gRPC Exec GET own");
    // SQL as alice, both ports: the key relation and the element
    // relations through the key policy.
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        let mut s = sql_conn_as(&var(port), &alice, PW).await;
        let keys: Vec<Vec<u8>> = s
            .query(format!("SELECT k FROM {DB}.keys ORDER BY k"))
            .await
            .unwrap();
        let keys: std::collections::BTreeSet<String> = keys
            .iter()
            .map(|k| String::from_utf8_lossy(k).into_owned())
            .collect();
        assert_eq!(keys, own, "{port}: keys");
        let hk: Vec<Vec<u8>> = s
            .query(format!("SELECT DISTINCT k FROM {DB}.keys__hash"))
            .await
            .unwrap();
        assert_eq!(hk, vec![b"kvr_alice:h".to_vec()], "{port}: hash");
        let sk: Vec<Vec<u8>> = s
            .query(format!("SELECT k FROM {DB}.keys__set"))
            .await
            .unwrap();
        assert!(sk.is_empty(), "{port}: set {sk:?}");
        let zk: Vec<Vec<u8>> = s
            .query(format!("SELECT k FROM {DB}.keys__zset"))
            .await
            .unwrap();
        assert_eq!(zk, vec![b"kvr_alice:z".to_vec()], "{port}: zset");
        let n: Option<i64> = s
            .query_first(format!(
                "SELECT COUNT(*) FROM {DB}.keys__hash AS e JOIN {DB}.keys AS k ON k.k = e.k"
            ))
            .await
            .unwrap();
        assert_eq!(n, Some(2), "{port}: join");
    }
    // The owner (it manages the table) still sees every key.
    let (_, g) = kv(&h, 1, DB, "keys", "get", &json!({"key": "kvr_bob:s1"})).await;
    assert_eq!(g["found"], json!(true), "owner: {g}");
    assert_eq!(
        exec(&h, DB, "keys", &["HGETALL", "kvr_bob:h"])
            .await
            .as_object()
            .map_or(4, serde_json::Map::len),
        2
    );
    // A value policy (sets for everyone to read) reaches the element
    // relations through the key row; writing them still needs kvr_own.
    c.query_drop(format!(
        "CREATE POLICY kvr_sets ON {DB}.keys FOR SELECT USING (type = 'set')"
    ))
    .await
    .unwrap();
    assert_eq!(
        reply_keys(&r(ax(&["SMEMBERS", "kvr_bob:set"]).await)),
        set_of(&["m1", "m2"]),
        "SMEMBERS through the value policy"
    );
    let (st, v) = ax(&["SADD", "kvr_bob:set", "m3"]).await;
    assert!(
        st >= 400 && v.to_string().contains("39363"),
        "SADD: {st} {v}"
    );
    let mut s = sql_conn_as(&var("SPRIG_LIVE_GW1_MYSQL"), &alice, PW).await;
    let sm: Vec<Vec<u8>> = s
        .query(format!("SELECT member FROM {DB}.keys__set ORDER BY member"))
        .await
        .unwrap();
    assert_eq!(sm, vec![b"m1".to_vec(), b"m2".to_vec()], "set elements");
    drop(s);
    // The guarded keys are untouched.
    assert_eq!(
        exec(&h, DB, "keys", &["GET", "kvr_bob:s1"]).await,
        json!("v")
    );
    assert_eq!(
        exec(&h, DB, "keys", &["SMEMBERS", "kvr_bob:set"])
            .await
            .as_array()
            .map_or(0, Vec::len),
        2
    );
    assert_eq!(
        exec(
            &h,
            DB,
            "keys",
            &["EXISTS", "kvr_bob:new", "kvr_bob:m", "kvr_alice:stolen"]
        )
        .await,
        json!(0)
    );
    for u in ["kvr_alice", "kvr_bob"] {
        let _ = c.query_drop(format!("DROP USER IF EXISTS '{u}'@'%'")).await;
    }
    let _ = c.query_drop(format!("DROP DATABASE {DB}")).await;
}

// ---- Redis databases (SE1190-SE1192): the same per-key row-level
// security through the Redis listener ----

/// A plain RESP2 connection: commands written as sent, every reply read
/// back as text (`+OK`, `-ERR ...`, `:1`, `$v`, `$nil`, `*[a, b]`), so a
/// pipeline's or `EXEC`'s error replies stay in their places.
struct Resp {
    r: tokio::io::BufReader<tokio::net::TcpStream>,
}

impl Resp {
    async fn open(addr: &str, who: &str, pw: &str, db: u32) -> Self {
        let s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut c = Self {
            r: tokio::io::BufReader::new(s),
        };
        let auth = c.cmd(&["AUTH", who, pw]).await;
        assert_eq!(auth, "+OK", "AUTH {who}");
        assert_eq!(c.cmd(&["SELECT", &db.to_string()]).await, "+OK");
        c
    }

    fn encode(cmd: &[&str]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", cmd.len()).into_bytes();
        for a in cmd {
            out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            out.extend_from_slice(a.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    /// `cmds` sent at once (a pipeline); their replies.
    async fn pipe(&mut self, cmds: &[&[&str]]) -> Vec<String> {
        use tokio::io::AsyncWriteExt as _;
        let mut buf = Vec::new();
        for c in cmds {
            buf.extend(Self::encode(c));
        }
        self.r.get_mut().write_all(&buf).await.unwrap();
        let mut out = Vec::new();
        for _ in cmds {
            out.push(self.read().await);
        }
        out
    }

    async fn cmd(&mut self, cmd: &[&str]) -> String {
        self.pipe(&[cmd]).await.remove(0)
    }

    async fn line(&mut self) -> String {
        use tokio::io::AsyncBufReadExt as _;
        let mut l = String::new();
        tokio::time::timeout(Duration::from_secs(30), self.r.read_line(&mut l))
            .await
            .expect("a reply within 30 s")
            .unwrap();
        l.trim_end_matches(['\r', '\n']).to_owned()
    }

    fn read(&mut self) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> {
        Box::pin(async move {
            use tokio::io::AsyncReadExt as _;
            let l = self.line().await;
            let (t, rest) = l.split_at(1);
            match t {
                "$" => {
                    let n: i64 = rest.parse().unwrap();
                    if n < 0 {
                        return "$nil".to_owned();
                    }
                    let mut b = vec![0; usize::try_from(n).unwrap() + 2];
                    self.r.read_exact(&mut b).await.unwrap();
                    b.truncate(b.len() - 2);
                    format!("${}", String::from_utf8_lossy(&b))
                }
                "*" => {
                    let n: i64 = rest.parse().unwrap();
                    if n < 0 {
                        return "*nil".to_owned();
                    }
                    let mut items = Vec::new();
                    for _ in 0..n {
                        items.push(self.read().await);
                    }
                    format!("*[{}]", items.join(", "))
                }
                _ => l,
            }
        })
    }

    /// The next pushed message (a subscriber's), within `secs`.
    async fn message(&mut self, secs: u64) -> Option<String> {
        tokio::time::timeout(Duration::from_secs(secs), self.read())
            .await
            .ok()
    }
}

/// The elements of a `*[...]` reply (one level).
fn items(reply: &str) -> std::collections::BTreeSet<String> {
    let inner = reply
        .strip_prefix("*[")
        .and_then(|r| r.strip_suffix(']'))
        .unwrap_or("");
    inner
        .split(", ")
        .filter(|s| !s.is_empty() && !s.starts_with('*'))
        .map(|s| s.trim_start_matches('$').to_owned())
        .collect()
}

/// The keys of a `SCAN` reply (`*[$cursor, *[keys]]`).
fn scan_keys(reply: &str) -> std::collections::BTreeSet<String> {
    reply
        .split_once(", *[")
        .map(|(_, k)| items(&format!("*[{}]", k.trim_end_matches(']'))))
        .unwrap_or_default()
}

fn redis_addr(n: u64) -> String {
    let v = format!("SPRIG_LIVE_GW{n}_REDIS");
    std::env::var(&v).unwrap_or_else(|_| {
        let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
        format!("127.0.0.1:{}", base + 100 * n + 9)
    })
}

/// How many gateways the stack runs (the ones whose Redis port answers).
async fn gateways() -> u64 {
    let mut n = 1;
    while n < 5
        && tokio::net::TcpStream::connect(redis_addr(n + 1))
            .await
            .is_ok()
    {
        n += 1;
    }
    n
}

fn refused(reply: &str, code: &str) -> bool {
    reply.starts_with('-') && reply.contains(code)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_GW1_MARIADB, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn redis_row_level_security() {
    const PW: &str = "Kv3-suite-pw-1";
    const D: u32 = 3;
    const OTHER: u32 = 4;
    let mut c = sql_conn().await;
    c.query_drop("CREATE DATABASE IF NOT EXISTS redis")
        .await
        .unwrap();
    for p in ["kv3_own", "kv3_sets"] {
        let _ = c
            .query_drop(format!("DROP POLICY IF EXISTS {p} ON redis.db{D}"))
            .await;
    }
    let (u, pw) = (user(), password());
    let mut ar = Resp::open(&redis_addr(1), &u, &pw, D).await;
    let mut ar4 = Resp::open(&redis_addr(1), &u, &pw, OTHER).await;
    for a in [&mut ar, &mut ar4] {
        assert_eq!(a.cmd(&["FLUSHDB"]).await, "+OK");
    }
    // The owner's keys: alice's and bob's.
    for cmd in [
        &["SET", "kv3_alice:s1", "v"][..],
        &["SET", "kv3_alice:s2", "v"],
        &["SET", "kv3_bob:s1", "v"],
        &["HSET", "kv3_alice:h", "f1", "a", "f2", "b"],
        &["HSET", "kv3_bob:h", "f1", "a", "f2", "b"],
        &["SADD", "kv3_bob:set", "m1", "m2"],
        &["ZADD", "kv3_bob:z", "1", "m1"],
        &["ZADD", "kv3_alice:z", "2", "m2"],
        &["RPUSH", "kv3_bob:l", "x", "y"],
    ] {
        let r = ar.cmd(cmd).await;
        assert!(!r.starts_with('-'), "{cmd:?}: {r}");
    }
    assert_eq!(ar4.cmd(&["SET", "kv3_bob:d4", "v"]).await, "+OK");
    for who in ["kv3_alice", "kv3_bob", "kv3_ro"] {
        let _ = c
            .query_drop(format!("DROP USER IF EXISTS '{who}'@'%'"))
            .await;
        c.query_drop(format!("CREATE USER '{who}'@'%' IDENTIFIED BY '{PW}'"))
            .await
            .unwrap();
    }
    for who in ["kv3_alice", "kv3_bob"] {
        c.query_drop(format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE, DROP, EXECUTE ON redis.* TO '{who}'@'%'"
        ))
        .await
        .unwrap();
    }
    // Before any statement named it, db<D> has no catalog object: a
    // policy statement adds its five (SE1190), and the names are taken.
    let r = c
        .query_drop(format!(
            "CREATE POLICY kv3_bad ON redis.db{D}__hash USING (k = 'x')"
        ))
        .await;
    assert_eq!(code_of(&r), Some(39364), "policy on an element: {r:?}");
    for st in [
        format!(
            "CREATE POLICY kv3_own ON redis.db{D} USING (k LIKE CONCAT(SUBSTRING_INDEX(CURRENT_USER(), '@', 1), ':%'))"
        ),
        format!("ALTER TABLE redis.db{D} ENABLE ROW LEVEL SECURITY"),
    ] {
        c.query_drop(&st)
            .await
            .unwrap_or_else(|e| panic!("{st}: {e}"));
    }
    for st in [
        format!("CREATE TABLE redis.db{D} (id INT PRIMARY KEY)"),
        format!("CREATE TABLE redis.db{D}__set (id INT PRIMARY KEY)"),
    ] {
        let r = c.query_drop(&st).await;
        assert_eq!(code_of(&r), Some(1050), "{st}: {r:?}");
    }
    let r = c.query_drop(format!("DROP TABLE redis.db{D}")).await;
    assert!(matches!(code_of(&r), Some(1347 | 39729)), "DROP: {r:?}");
    // A grant on the Redis database's object reads it from SQL.
    let ro = login_of("kv3_ro");
    let mut s = sql_conn_as(&var("SPRIG_LIVE_GW1_MYSQL"), &ro, PW).await;
    let r = s
        .query_drop(format!("SELECT COUNT(*) FROM redis.db{D}"))
        .await;
    assert_eq!(code_of(&r), Some(1142), "no grant: {r:?}");
    c.query_drop(format!("GRANT SELECT ON redis.db{D} TO '{}'@'%'", "kv3_ro"))
        .await
        .unwrap();
    let n: Option<i64> = s
        .query_first(format!("SELECT COUNT(*) FROM redis.db{D}"))
        .await
        .unwrap();
    assert_eq!(n, Some(0), "kv3_ro reads, and sees none of the keys");
    drop(s);

    let alice = login_of("kv3_alice");
    let own = set_of(&["kv3_alice:h", "kv3_alice:s1", "kv3_alice:s2", "kv3_alice:z"]);
    for gw in 1..=gateways().await {
        let mut a = Resp::open(&redis_addr(gw), &alice, PW, D).await;
        let at = format!("gateway {gw}");
        // Reads.
        assert_eq!(a.cmd(&["GET", "kv3_bob:s1"]).await, "$nil", "{at}");
        assert_eq!(a.cmd(&["GET", "kv3_alice:s1"]).await, "$v", "{at}");
        assert_eq!(a.cmd(&["EXISTS", "kv3_bob:s1", "kv3_bob:h"]).await, ":0");
        assert_eq!(a.cmd(&["EXISTS", "kv3_alice:s1", "kv3_bob:h"]).await, ":1");
        assert_eq!(a.cmd(&["HGET", "kv3_bob:h", "f1"]).await, "$nil");
        assert_eq!(a.cmd(&["HGETALL", "kv3_bob:h"]).await, "*[]");
        assert_eq!(items(&a.cmd(&["HGETALL", "kv3_alice:h"]).await).len(), 4);
        assert_eq!(a.cmd(&["SMEMBERS", "kv3_bob:set"]).await, "*[]");
        assert_eq!(a.cmd(&["ZRANGE", "kv3_bob:z", "0", "-1"]).await, "*[]");
        assert_eq!(a.cmd(&["LRANGE", "kv3_bob:l", "0", "-1"]).await, "*[]");
        assert_eq!(a.cmd(&["LLEN", "kv3_bob:l"]).await, ":0");
        assert_eq!(a.cmd(&["ZRANGE", "kv3_alice:z", "0", "-1"]).await, "*[$m2]");
        assert_eq!(
            a.cmd(&["MGET", "kv3_alice:s1", "kv3_bob:s1"]).await,
            "*[$v, $nil]"
        );
        assert_eq!(a.cmd(&["TYPE", "kv3_bob:h"]).await, "+none");
        assert_eq!(a.cmd(&["TTL", "kv3_bob:s1"]).await, ":-2");
        assert_eq!(a.cmd(&["STRLEN", "kv3_bob:s1"]).await, ":0");
        assert_eq!(a.cmd(&["SUNION", "kv3_bob:set"]).await, "*[]");
        assert_eq!(items(&a.cmd(&["KEYS", "kv3_*"]).await), own, "{at}: KEYS");
        assert_eq!(
            scan_keys(
                &a.cmd(&["SCAN", "0", "MATCH", "kv3_*", "COUNT", "1000"])
                    .await
            ),
            own,
            "{at}: SCAN"
        );
        assert_eq!(a.cmd(&["DBSIZE"]).await, ":4", "{at}: DBSIZE");
        // Writes.
        assert_eq!(a.cmd(&["DEL", "kv3_bob:s1", "kv3_bob:h"]).await, ":0");
        assert_eq!(a.cmd(&["GETDEL", "kv3_bob:s1"]).await, "$nil");
        assert_eq!(a.cmd(&["UNLINK", "kv3_bob:l"]).await, ":0");
        for cmd in [
            &["SET", "kv3_bob:new", "x"][..],
            &["SET", "kv3_bob:s1", "x"],
            &["HSET", "kv3_bob:h", "f9", "z"],
            &["APPEND", "kv3_bob:s1", "z"],
            &["EXPIRE", "kv3_bob:s1", "100"],
            &["PERSIST", "kv3_bob:s1"],
            &["RENAME", "kv3_bob:s1", "kv3_alice:stolen"],
            &["COPY", "kv3_bob:s1", "kv3_alice:copy"],
            &["SUNIONSTORE", "kv3_alice:u", "kv3_bob:set"],
            &["MSET", "kv3_alice:m", "1", "kv3_bob:m", "2"],
            &["LPUSH", "kv3_bob:l", "z"],
            &["LMOVE", "kv3_bob:l", "kv3_alice:l", "LEFT", "LEFT"],
            &["ZADD", "kv3_bob:z", "5", "m9"],
            &["INCR", "kv3_bob:n"],
        ] {
            let r = a.cmd(cmd).await;
            assert!(refused(&r, "39363"), "{at}: {cmd:?}: {r}");
        }
        // Commands that can't be guarded per key.
        let sha = a
            .cmd(&["SCRIPT", "LOAD", "return redis.call('GET', KEYS[1])"])
            .await;
        let sha = sha.trim_start_matches('$').to_owned();
        for cmd in [
            &[
                "EVAL",
                "return redis.call('GET', KEYS[1])",
                "1",
                "kv3_bob:s1",
            ][..],
            &["EVALSHA", &sha, "1", "kv3_bob:s1"],
            &["SORT", "kv3_bob:set", "BY", "nosort", "GET", "kv3_bob:s1"],
            &["RANDOMKEY"],
            &["FLUSHDB"],
            &["FLUSHALL"],
            &["MOVE", "kv3_alice:s1", "4"],
        ] {
            let r = a.cmd(cmd).await;
            assert!(refused(&r, "39366"), "{at}: {cmd:?}: {r}");
        }
        // From a database with no policy: what reaches db<D> is refused,
        // the rest runs as before.
        assert_eq!(a.cmd(&["SELECT", &OTHER.to_string()]).await, "+OK");
        assert_eq!(a.cmd(&["GET", "kv3_bob:d4"]).await, "$v", "{at}: db{OTHER}");
        for cmd in [
            &["FLUSHALL"][..],
            &["MOVE", "kv3_bob:d4", "3"],
            &["COPY", "kv3_bob:d4", "kv3_alice:c", "DB", "3"],
            &["EVAL", "return 1", "0"],
        ] {
            let r = a.cmd(cmd).await;
            assert!(refused(&r, "39366"), "{at}: db{OTHER} {cmd:?}: {r}");
        }
        assert_eq!(a.cmd(&["SET", "kv3_alice:x4", "1"]).await, "+OK");
        assert_eq!(a.cmd(&["DEL", "kv3_alice:x4"]).await, ":1");
        assert_eq!(a.cmd(&["SELECT", &D.to_string()]).await, "+OK");
        // A pipeline: each command as alone.
        let r = a
            .pipe(&[
                &["SET", "kv3_alice:p1", "x"],
                &["GET", "kv3_alice:p1"],
                &["GET", "kv3_bob:s1"],
                &["SET", "kv3_bob:p", "1"],
                &["DEL", "kv3_alice:p1"],
            ])
            .await;
        assert_eq!(&r[..3], &["+OK", "$x", "$nil"], "{at}: pipeline {r:?}");
        assert!(
            refused(&r[3], "39363") && r[4] == ":1",
            "{at}: pipeline {r:?}"
        );
        // MULTI/EXEC: a refused command's error in its place, the others
        // run; a key the transaction writes is the session's own.
        let r = a
            .pipe(&[
                &["MULTI"],
                &["SET", "kv3_alice:t1", "v"],
                &["GET", "kv3_alice:t1"],
                &["GET", "kv3_bob:s1"],
                &["SET", "kv3_bob:t", "1"],
                &["INCR", "kv3_alice:cnt"],
                &["EXISTS", "kv3_bob:h", "kv3_alice:t1"],
                &["DEL", "kv3_alice:t1", "kv3_alice:cnt"],
                &["EXEC"],
            ])
            .await;
        let exec = r.last().unwrap();
        assert!(
            exec.starts_with("*[+OK, $v, $nil, -") && exec.contains("39363"),
            "{at}: EXEC {exec}"
        );
        assert!(exec.ends_with(", :1, :1, :2]"), "{at}: EXEC {exec}");
        // WATCH: a hidden key's changes don't abort; the session's own do.
        assert_eq!(a.cmd(&["WATCH", "kv3_bob:s1"]).await, "+OK");
        assert_eq!(ar.cmd(&["SET", "kv3_bob:s1", "v"]).await, "+OK");
        let r = a
            .pipe(&[&["MULTI"], &["SET", "kv3_alice:w", "1"], &["EXEC"]])
            .await;
        assert_eq!(r[2], "*[+OK]", "{at}: WATCH hidden");
        assert_eq!(a.cmd(&["WATCH", "kv3_alice:s1"]).await, "+OK");
        assert_eq!(ar.cmd(&["SET", "kv3_alice:s1", "v"]).await, "+OK");
        let r = a
            .pipe(&[&["MULTI"], &["SET", "kv3_alice:w", "2"], &["EXEC"]])
            .await;
        assert_eq!(r[2], "*nil", "{at}: WATCH own");
        assert_eq!(a.cmd(&["DEL", "kv3_alice:w"]).await, ":1");
        // A MULTI that SELECTs the guarded database from another one.
        assert_eq!(a.cmd(&["SELECT", &OTHER.to_string()]).await, "+OK");
        let r = a
            .pipe(&[
                &["MULTI"],
                &["GET", "kv3_bob:d4"],
                &["SELECT", &D.to_string()],
                &["GET", "kv3_bob:s1"],
                &["GET", "kv3_alice:s2"],
                &["EXEC"],
            ])
            .await;
        assert_eq!(
            r.last().unwrap(),
            "*[$v, +OK, $nil, $v]",
            "{at}: MULTI with SELECT"
        );
        assert_eq!(a.cmd(&["SELECT", &D.to_string()]).await, "+OK");
    }

    // Keyspace notifications and PUBSUB CHANNELS name only keys alice may
    // see.
    assert_eq!(
        ar.cmd(&["CONFIG", "SET", "notify-keyspace-events", "KEA"])
            .await,
        "+OK"
    );
    let mut sub = Resp::open(&redis_addr(1), &alice, PW, D).await;
    let r = sub
        .pipe(&[
            &["PSUBSCRIBE", &format!("__keyspace@{D}__:kv3_*")],
            &["SUBSCRIBE", &format!("__keyevent@{D}__:set")],
        ])
        .await;
    assert!(r.iter().all(|x| x.starts_with("*[")), "{r:?}");
    let mut spy = Resp::open(&redis_addr(1), &u, &pw, D).await;
    let r = spy
        .cmd(&["SUBSCRIBE", &format!("__keyspace@{D}__:kv3_bob:s1")])
        .await;
    assert!(r.starts_with("*["), "{r}");
    let mut spy2 = Resp::open(&redis_addr(1), &u, &pw, D).await;
    let r = spy2
        .cmd(&["SUBSCRIBE", &format!("__keyspace@{D}__:kv3_alice:s2")])
        .await;
    assert!(r.starts_with("*["), "{r}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut a = Resp::open(&redis_addr(1), &alice, PW, D).await;
    let chans = items(
        &a.cmd(&["PUBSUB", "CHANNELS", &format!("__keyspace@{D}__:kv3_*")])
            .await,
    );
    assert!(
        chans.contains(&format!("__keyspace@{D}__:kv3_alice:s2"))
            && !chans.iter().any(|c| c.contains("kv3_bob")),
        "PUBSUB CHANNELS {chans:?}"
    );
    assert_eq!(ar.cmd(&["SET", "kv3_bob:s1", "n1"]).await, "+OK");
    assert_eq!(ar.cmd(&["SET", "kv3_alice:s1", "n2"]).await, "+OK");
    assert_eq!(ar.cmd(&["DEL", "kv3_bob:s1"]).await, ":1");
    let mut got = Vec::new();
    while let Some(m) = sub.message(6).await {
        got.push(m);
    }
    assert!(
        got.iter().any(|m| m.contains("kv3_alice:s1")),
        "alice's own notifications: {got:?}"
    );
    assert!(
        !got.iter().any(|m| m.contains("kv3_bob")),
        "a hidden key's name reached alice: {got:?}"
    );
    assert!(
        spy.message(6)
            .await
            .is_some_and(|m| m.contains("kv3_bob:s1")),
        "the owner's subscriber still hears bob's key"
    );
    drop((sub, spy, spy2));
    assert_eq!(
        ar.cmd(&["CONFIG", "SET", "notify-keyspace-events", ""])
            .await,
        "+OK"
    );
    assert_eq!(ar.cmd(&["SET", "kv3_bob:s1", "v"]).await, "+OK");

    // SQL as alice, both ports: the key relation and the element relations
    // through the key policy.
    let own_now = set_of(&["kv3_alice:h", "kv3_alice:s1", "kv3_alice:s2", "kv3_alice:z"]);
    for port in ["SPRIG_LIVE_GW1_MYSQL", "SPRIG_LIVE_GW1_MARIADB"] {
        let mut s = sql_conn_as(&var(port), &alice, PW).await;
        let keys: Vec<Vec<u8>> = s
            .query(format!("SELECT k FROM redis.db{D} ORDER BY k"))
            .await
            .unwrap();
        let keys: std::collections::BTreeSet<String> = keys
            .iter()
            .map(|k| String::from_utf8_lossy(k).into_owned())
            .collect();
        assert_eq!(keys, own_now, "{port}: keys");
        let hk: Vec<Vec<u8>> = s
            .query(format!("SELECT DISTINCT k FROM redis.db{D}__hash"))
            .await
            .unwrap();
        assert_eq!(hk, vec![b"kv3_alice:h".to_vec()], "{port}: hash");
        for rel in ["set", "list"] {
            let k: Vec<Vec<u8>> = s
                .query(format!("SELECT k FROM redis.db{D}__{rel}"))
                .await
                .unwrap();
            assert!(k.is_empty(), "{port}: {rel} {k:?}");
        }
        let n: Option<i64> = s
            .query_first(format!(
                "SELECT COUNT(*) FROM redis.db{D}__hash AS e JOIN redis.db{D} AS k ON k.k = e.k"
            ))
            .await
            .unwrap();
        assert_eq!(n, Some(2), "{port}: join");
    }
    // The owner (it manages the table) sees every key.
    assert_eq!(ar.cmd(&["GET", "kv3_bob:s1"]).await, "$v");
    assert_eq!(items(&ar.cmd(&["HGETALL", "kv3_bob:h"]).await).len(), 4);
    // A value policy (sets for everyone to read) reaches the set's members
    // through its key row; writing it still needs kv3_own.
    c.query_drop(format!(
        "CREATE POLICY kv3_sets ON redis.db{D} FOR SELECT USING (type = 'set')"
    ))
    .await
    .unwrap();
    let mut a = Resp::open(&redis_addr(1), &alice, PW, D).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut members = a.cmd(&["SMEMBERS", "kv3_bob:set"]).await;
    while members == "*[]" && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
        members = a.cmd(&["SMEMBERS", "kv3_bob:set"]).await;
    }
    assert_eq!(items(&members), set_of(&["m1", "m2"]), "value policy");
    let r = a.cmd(&["SADD", "kv3_bob:set", "m3"]).await;
    assert!(refused(&r, "39363"), "SADD: {r}");
    // The guarded keys are untouched.
    assert_eq!(
        ar.cmd(&["SMEMBERS", "kv3_bob:set"])
            .await
            .matches('$')
            .count(),
        2
    );
    assert_eq!(
        ar.cmd(&["LRANGE", "kv3_bob:l", "0", "-1"]).await,
        "*[$x, $y]"
    );
    assert_eq!(ar.cmd(&["ZRANGE", "kv3_bob:z", "0", "-1"]).await, "*[$m1]");
    assert_eq!(
        ar.cmd(&[
            "EXISTS",
            "kv3_bob:new",
            "kv3_bob:m",
            "kv3_alice:stolen",
            "kv3_alice:copy",
            "kv3_bob:t",
            "kv3_bob:p"
        ])
        .await,
        ":0"
    );
    assert_eq!(
        ar4.cmd(&["EXISTS", "kv3_alice:c", "kv3_bob:d4"]).await,
        ":1"
    );
    // Security off: alice sees every key again.
    c.query_drop(format!(
        "ALTER TABLE redis.db{D} DISABLE ROW LEVEL SECURITY"
    ))
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut g = a.cmd(&["GET", "kv3_bob:s1"]).await;
    while g == "$nil" && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
        g = a.cmd(&["GET", "kv3_bob:s1"]).await;
    }
    assert_eq!(g, "$v", "security off");
    for p in ["kv3_own", "kv3_sets"] {
        let _ = c
            .query_drop(format!("DROP POLICY IF EXISTS {p} ON redis.db{D}"))
            .await;
    }
    for a in [&mut ar, &mut ar4] {
        assert_eq!(a.cmd(&["FLUSHDB"]).await, "+OK");
    }
    for who in ["kv3_alice", "kv3_bob", "kv3_ro"] {
        let _ = c
            .query_drop(format!("DROP USER IF EXISTS '{who}'@'%'"))
            .await;
    }
}

/// Every key of Redis database `db` with its type, value and whether it
/// has an expiry, one line each, sorted.
async fn redis_dump_lines(a: &mut Resp) -> Vec<String> {
    let keys = scan_keys(&a.cmd(&["SCAN", "0", "COUNT", "100000"]).await);
    let mut out = Vec::new();
    for k in keys {
        let t = a.cmd(&["TYPE", &k]).await;
        let v = match t.as_str() {
            "+string" => a.cmd(&["GET", &k]).await,
            "+hash" => format!("{:?}", items(&a.cmd(&["HGETALL", &k]).await)),
            "+list" => a.cmd(&["LRANGE", &k, "0", "-1"]).await,
            "+set" => format!("{:?}", items(&a.cmd(&["SMEMBERS", &k]).await)),
            "+zset" => a.cmd(&["ZRANGE", &k, "0", "-1", "WITHSCORES"]).await,
            "+stream" => a.cmd(&["XRANGE", &k, "-", "+"]).await,
            other => other.to_owned(),
        };
        let ttl = a.cmd(&["PTTL", &k]).await != ":-1";
        out.push(format!("{k}\t{t}\t{v}\tttl={ttl}"));
    }
    out.sort();
    out
}

/// The upgrade check's two halves (SE1192): with `SPRIG_REDIS_POPULATE`
/// (the previous binary), keys of every type into Redis database 7; then
/// the database written to `SPRIG_REDIS_DUMP`, to be compared with the
/// dump the new binary writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_REDIS_DUMP; tools/live/README.md"]
async fn redis_dump() {
    let mut a = Resp::open(&redis_addr(1), &user(), &password(), 7).await;
    if std::env::var("SPRIG_REDIS_POPULATE").is_ok() {
        assert_eq!(a.cmd(&["FLUSHDB"]).await, "+OK");
        for i in 0..200 {
            let who = if i % 2 == 0 { "up_alice" } else { "up_bob" };
            let r = a
                .pipe(&[
                    &["SET", &format!("{who}:s{i}"), &format!("v{i}")],
                    &[
                        "HSET",
                        &format!("{who}:h{i}"),
                        "f",
                        &i.to_string(),
                        "g",
                        "x",
                    ],
                    &["RPUSH", &format!("{who}:l{i}"), "a", "b", &i.to_string()],
                    &["SADD", &format!("{who}:set{i}"), "m1", &format!("m{i}")],
                    &[
                        "ZADD",
                        &format!("{who}:z{i}"),
                        &i.to_string(),
                        "m",
                        "-inf",
                        "n",
                    ],
                    &["SET", &format!("{who}:e{i}"), "x", "EX", "100000"],
                ])
                .await;
            assert!(r.iter().all(|x| !x.starts_with('-')), "{r:?}");
        }
        let r = a.cmd(&["XADD", "up_alice:stream", "1-1", "f", "v"]).await;
        assert!(!r.starts_with('-'), "{r}");
    }
    let lines = redis_dump_lines(&mut a).await;
    assert!(lines.len() > 1000, "{} keys", lines.len());
    std::fs::write(var("SPRIG_REDIS_DUMP"), lines.join("\n") + "\n").unwrap();
    println!("dumped {} keys", lines.len());
}

/// After the upgrade: a policy attaches to the upgraded database 7 and
/// binds at once; the owner's dump is unchanged by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn redis_policy_attaches_after_upgrade() {
    const PW: &str = "Kv3-up-pw-1";
    let mut c = sql_conn().await;
    c.query_drop("CREATE DATABASE IF NOT EXISTS redis")
        .await
        .unwrap();
    let _ = c.query_drop("DROP USER IF EXISTS 'up_alice'@'%'").await;
    c.query_drop(format!("CREATE USER 'up_alice'@'%' IDENTIFIED BY '{PW}'"))
        .await
        .unwrap();
    c.query_drop("GRANT SELECT, INSERT, UPDATE, DELETE ON redis.* TO 'up_alice'@'%'")
        .await
        .unwrap();
    let _ = c
        .query_drop("DROP POLICY IF EXISTS up_own ON redis.db7")
        .await;
    let mut ar = Resp::open(&redis_addr(1), &user(), &password(), 7).await;
    let before = redis_dump_lines(&mut ar).await;
    for st in [
        "CREATE POLICY up_own ON redis.db7 USING (k LIKE 'up_alice:%')",
        "ALTER TABLE redis.db7 ENABLE ROW LEVEL SECURITY",
    ] {
        c.query_drop(st)
            .await
            .unwrap_or_else(|e| panic!("{st}: {e}"));
    }
    let mut a = Resp::open(&redis_addr(1), &login_of("up_alice"), PW, 7).await;
    assert_eq!(a.cmd(&["GET", "up_bob:s1"]).await, "$nil");
    assert_eq!(a.cmd(&["GET", "up_alice:s0"]).await, "$v0");
    let keys = scan_keys(&a.cmd(&["SCAN", "0", "COUNT", "100000"]).await);
    assert!(
        !keys.is_empty() && keys.iter().all(|k| k.starts_with("up_alice:")),
        "{} keys",
        keys.len()
    );
    let r = a.cmd(&["SET", "up_bob:s1", "x"]).await;
    assert!(refused(&r, "39363"), "{r}");
    let after = redis_dump_lines(&mut ar).await;
    assert_eq!(before, after, "the owner's view is unchanged");
    c.query_drop("DROP POLICY up_own ON redis.db7")
        .await
        .unwrap();
    c.query_drop("ALTER TABLE redis.db7 DISABLE ROW LEVEL SECURITY")
        .await
        .unwrap();
    let _ = c.query_drop("DROP USER IF EXISTS 'up_alice'@'%'").await;
    println!(
        "policy attached to the upgraded database; {} keys",
        after.len()
    );
}

/// The Redis database the key filter's live checks use (SE1430).
const RF_DB: u32 = 9;
const RF_PW: &str = "Rf-suite-pw-1";

/// Conditions the transcript's generated policy sets use.
const RF_ATOMS: &[&str] = &[
    "k LIKE 'rf_alice:%'",
    "k LIKE 'rf_bob:s%'",
    "k IN ('pub:x', 'rf_bob:h')",
    "SUBSTRING_INDEX(k, ':', 1) = 'rf_alice'",
    "k BETWEEN 'rf_alice:a' AND 'rf_alice:t'",
    "type = 'string'",
    "type <> 'list'",
    "expires_at IS NOT NULL",
    "JSON_VALUE(v, '$.owner') = 'rf_alice'",
    "v LIKE 'v%'",
    "LENGTH(k) < 11",
];
/// The commands they apply to.
const RF_FOR: &[&str] = &[
    "",
    "FOR SELECT ",
    "FOR INSERT ",
    "FOR UPDATE ",
    "FOR DELETE ",
];
/// Policy sets for the key filter's transcript: each a list of `CREATE
/// POLICY` bodies (after `CREATE POLICY rf_<i> ON redis.db9`). Fixed ones
/// for each class and shape, then generated ones.
fn rf_policy_sets() -> Vec<Vec<String>> {
    let own = "USING (k LIKE CONCAT(SUBSTRING_INDEX(CURRENT_USER(), '@', 1), ':%'))";
    let mut sets: Vec<Vec<String>> = vec![
        vec![own.into()],
        vec![own.into(), "FOR SELECT USING (LEFT(k, 4) = 'pub:')".into()],
        vec![
            own.into(),
            "AS RESTRICTIVE USING (k NOT LIKE '%:secret')".into(),
        ],
        vec![
            "FOR SELECT USING (k LIKE 'rf_%')".into(),
            "FOR INSERT WITH CHECK (k LIKE 'rf_alice:%')".into(),
            "FOR UPDATE USING (k LIKE 'rf_alice:%')".into(),
            "FOR DELETE USING (k LIKE 'rf_alice:s%')".into(),
        ],
        vec!["USING (type = 'string')".into()],
        vec![
            own.into(),
            "FOR SELECT USING (type IN ('hash', 'set'))".into(),
        ],
        vec!["USING (expires_at IS NULL AND k LIKE 'rf_alice:%')".into()],
        vec!["USING (JSON_VALUE(v, '$.owner') = SUBSTRING_INDEX(CURRENT_USER(), '@', 1))".into()],
        vec![format!(
            "{own} WITH CHECK (k LIKE '%:n1' OR k LIKE '%:cnt%' OR k LIKE '%:t1')"
        )],
        vec!["USING (k IN (SELECT a.k FROM rf_acl.acl AS a WHERE a.u = CURRENT_USER()))".into()],
        vec!["AS RESTRICTIVE USING (TRUE)".into()],
        vec!["USING (k > 10)".into()],
        vec!["USING (CAST(k AS CHAR) LIKE 'RF_ALICE%')".into()],
        vec!["USING (k LIKE 'rf_alice:%') WITH CHECK (type IS NULL)".into()],
    ];
    // Generated: conditions over k, type and v, per command, permissive
    // and restrictive.
    let mut x: u64 = 0x1430_5eed;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        usize::try_from(x % u64::try_from(n).unwrap()).unwrap()
    };
    for _ in 0..12 {
        let mut set = Vec::new();
        for _ in 0..=next(3) {
            let a = RF_ATOMS[next(RF_ATOMS.len())];
            let cond = if next(2) == 0 {
                a.to_owned()
            } else {
                format!("({a}) OR ({})", RF_ATOMS[next(RF_ATOMS.len())])
            };
            let restrictive = if next(4) == 0 { "AS RESTRICTIVE " } else { "" };
            let f = RF_FOR[next(RF_FOR.len())];
            let body = if f == "FOR INSERT " {
                format!("{restrictive}{f}WITH CHECK ({cond})")
            } else {
                format!("{restrictive}{f}USING ({cond})")
            };
            set.push(body);
        }
        sets.push(set);
    }
    sets
}

/// The owner's keys of the transcript, written again before each set.
const RF_SEED: &[&[&str]] = &[
    &["SET", "rf_alice:s1", "{\"owner\":\"rf_alice\"}"],
    &["SET", "rf_alice:s2", "v"],
    &["SET", "rf_alice:e", "v", "EX", "100000"],
    &["SET", "rf_alice:secret", "s"],
    &["HSET", "rf_alice:h", "f1", "a"],
    &["SADD", "rf_alice:set", "m1"],
    &["ZADD", "rf_alice:z", "1", "m1"],
    &["RPUSH", "rf_alice:l", "x"],
    &["SET", "rf_bob:s1", "{\"owner\":\"rf_alice\"}"],
    &["SET", "rf_bob:s2", "v2"],
    &["HSET", "rf_bob:h", "f1", "a", "f2", "b"],
    &["RPUSH", "rf_bob:l", "x", "y"],
    &["SADD", "rf_bob:set", "m1", "m2"],
    &["SET", "pub:x", "p"],
    &["SET", "20", "n"],
    &["SET", "5", "n"],
];

/// The script alice runs under each policy set: (commands sent as one
/// pipeline when more than one).
fn rf_script() -> Vec<Vec<Vec<&'static str>>> {
    let one = |c: &[&'static str]| vec![c.to_vec()];
    let mut s: Vec<Vec<Vec<&'static str>>> = Vec::new();
    for k in [
        "rf_alice:s1",
        "rf_alice:s2",
        "rf_bob:s1",
        "rf_bob:s2",
        "pub:x",
        "rf_alice:secret",
        "rf_none",
        "20",
        "5",
    ] {
        s.push(one(&["GET", k]));
    }
    for c in [
        &["MGET", "rf_alice:s1", "rf_bob:s1", "pub:x", "rf_none", "20"][..],
        &["EXISTS", "rf_alice:s1", "rf_bob:h", "rf_bob:l", "5"],
        &["TYPE", "rf_bob:h"],
        &["TYPE", "rf_alice:h"],
        &["HGETALL", "rf_bob:h"],
        &["HGETALL", "rf_alice:h"],
        &["SMEMBERS", "rf_bob:set"],
        &["LRANGE", "rf_bob:l", "0", "-1"],
        &["ZRANGE", "rf_alice:z", "0", "-1"],
        &["STRLEN", "rf_bob:s2"],
        &["KEYS", "*"],
        &["SCAN", "0", "COUNT", "1000"],
        &["DBSIZE"],
        &["SET", "rf_alice:n1", "x"],
        &["SET", "rf_bob:n1", "x"],
        &["SET", "rf_alice:s2", "y"],
        &["SET", "rf_bob:s2", "y"],
        &["HSET", "rf_bob:h", "f9", "z"],
        &["HSET", "rf_alice:h", "f9", "z"],
        &["INCR", "rf_alice:cnt"],
        &["INCR", "rf_bob:cnt"],
        &["APPEND", "pub:x", "z"],
        &["DEL", "rf_bob:s2", "rf_alice:s2"],
        &["UNLINK", "rf_bob:l"],
        &["GETDEL", "rf_alice:secret"],
        &["RENAME", "rf_alice:s1", "rf_alice:s1b"],
        &["COPY", "rf_bob:s1", "rf_alice:copy"],
        &["SUNIONSTORE", "rf_alice:u", "rf_bob:set", "rf_alice:set"],
        &["MSET", "rf_alice:m", "1", "rf_bob:m", "2"],
        &["EXPIRE", "rf_bob:s1", "100000"],
        &["SET", "", "empty"],
    ] {
        s.push(one(c));
    }
    s.push(vec![
        vec!["SET", "rf_alice:p1", "x"],
        vec!["GET", "rf_alice:p1"],
        vec!["GET", "rf_bob:s1"],
        vec!["SET", "rf_bob:p", "1"],
        vec!["DEL", "rf_alice:p1"],
        vec!["INCR", "rf_alice:pc"],
        vec!["KEYS", "rf_alice:p*"],
    ]);
    s.push(vec![
        vec!["MULTI"],
        vec!["SET", "rf_alice:t1", "v"],
        vec!["GET", "rf_alice:t1"],
        vec!["GET", "rf_bob:s1"],
        vec!["SET", "rf_bob:t", "1"],
        vec!["INCR", "rf_alice:cnt2"],
        vec!["EXISTS", "rf_bob:h", "rf_alice:t1"],
        vec!["DEL", "rf_alice:t1", "rf_alice:cnt2"],
        vec!["EXEC"],
    ]);
    s
}

/// A reply with what changes from run to run (a TTL's seconds, a SCAN
/// reply's order) made stable.
fn rf_stable(cmd: &[&str], reply: &str) -> String {
    match cmd.first().copied() {
        Some("KEYS") => format!("{:?}", items(reply)),
        Some("SCAN") => format!("{:?}", scan_keys(reply)),
        Some("TTL") if reply.starts_with(':') && reply != ":-1" && reply != ":-2" => ":T".into(),
        _ => reply.to_owned(),
    }
}

/// The key filter's live differential (SE1430): every policy set of
/// [`rf_policy_sets`], alice's script and the owner's dump after it,
/// written to `SPRIG_RLS_TRANSCRIPT`. Run once with `rls.key_filter` on
/// and once off (tools: the gate script), then compared: the two must be
/// equal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_RLS_TRANSCRIPT; tools/live/README.md"]
async fn redis_rls_transcript() {
    let mut c = sql_conn().await;
    for st in [
        "CREATE DATABASE IF NOT EXISTS redis",
        "CREATE DATABASE IF NOT EXISTS rf_acl",
        "DROP TABLE IF EXISTS rf_acl.acl",
        "CREATE TABLE rf_acl.acl (u VARCHAR(64), k VARBINARY(64), PRIMARY KEY (u, k))",
        "INSERT INTO rf_acl.acl VALUES ('rf_alice@%', 'rf_bob:s1'), ('rf_alice@%', 'rf_alice:s2'), ('rf_alice@%', 'rf_alice:n1')",
        "DROP USER IF EXISTS 'rf_alice'@'%'",
    ] {
        c.query_drop(st)
            .await
            .unwrap_or_else(|e| panic!("{st}: {e}"));
    }
    c.query_drop(format!(
        "CREATE USER 'rf_alice'@'%' IDENTIFIED BY '{RF_PW}'"
    ))
    .await
    .unwrap();
    for st in [
        "GRANT SELECT, INSERT, UPDATE, DELETE, DROP, EXECUTE ON redis.* TO 'rf_alice'@'%'",
        "GRANT SELECT ON rf_acl.* TO 'rf_alice'@'%'",
    ] {
        c.query_drop(st).await.unwrap();
    }
    let sets = rf_policy_sets();
    let mut out = Vec::new();
    let mut owner = Resp::open(&redis_addr(1), &user(), &password(), RF_DB).await;
    let alice = login_of("rf_alice");
    let mut policies = 0;
    for (i, set) in sets.iter().enumerate() {
        // A fresh start: no policy, the owner's keys.
        for p in 0..policies {
            let _ = c
                .query_drop(format!("DROP POLICY IF EXISTS rf_{p} ON redis.db{RF_DB}"))
                .await;
        }
        assert_eq!(owner.cmd(&["FLUSHDB"]).await, "+OK");
        for cmd in RF_SEED {
            let r = owner.cmd(cmd).await;
            assert!(!r.starts_with('-'), "{cmd:?}: {r}");
        }
        for (p, body) in set.iter().enumerate() {
            let st = format!("CREATE POLICY rf_{p} ON redis.db{RF_DB} {body}");
            c.query_drop(&st)
                .await
                .unwrap_or_else(|e| panic!("{st}: {e}"));
            out.push(format!("== set {i}: {st}"));
        }
        policies = policies.max(set.len());
        c.query_drop(format!(
            "ALTER TABLE redis.db{RF_DB} ENABLE ROW LEVEL SECURITY"
        ))
        .await
        .unwrap();
        // A new login: the policies as they are now.
        let mut a = Resp::open(&redis_addr(1), &alice, RF_PW, RF_DB).await;
        for step in rf_script() {
            let cmds: Vec<&[&str]> = step.iter().map(Vec::as_slice).collect();
            let replies = a.pipe(&cmds).await;
            for (cmd, r) in cmds.iter().zip(replies) {
                out.push(format!("{} -> {}", cmd.join(" "), rf_stable(cmd, &r)));
            }
        }
        // WATCH of a key the owner changes.
        out.push(format!("WATCH -> {}", a.cmd(&["WATCH", "rf_bob:s1"]).await));
        assert_eq!(owner.cmd(&["SET", "rf_bob:s1", "w"]).await, "+OK");
        let r = a
            .pipe(&[&["MULTI"], &["SET", "rf_alice:w", "1"], &["EXEC"]])
            .await;
        out.push(format!("WATCH EXEC -> {}", r[2]));
        for line in redis_dump_lines(&mut owner).await {
            out.push(format!("dump {line}"));
        }
    }
    for p in 0..policies {
        let _ = c
            .query_drop(format!("DROP POLICY IF EXISTS rf_{p} ON redis.db{RF_DB}"))
            .await;
    }
    c.query_drop(format!(
        "ALTER TABLE redis.db{RF_DB} DISABLE ROW LEVEL SECURITY"
    ))
    .await
    .unwrap();
    assert_eq!(owner.cmd(&["FLUSHDB"]).await, "+OK");
    let _ = c.query_drop("DROP USER IF EXISTS 'rf_alice'@'%'").await;
    let _ = c.query_drop("DROP DATABASE IF EXISTS rf_acl").await;
    std::fs::write(var("SPRIG_RLS_TRANSCRIPT"), out.join("\n") + "\n").unwrap();
    println!("{} policy sets, {} lines", sets.len(), out.len());
}

/// A policy change binds a login's next command (SE1430): each change
/// made on gateway 1, then alice's open connections on every gateway
/// asked again at once and until the change shows (10 s at most). The
/// first answer on gateway 1 and the settled answers go to
/// `SPRIG_RLS_CHANGES`, to compare with the key filter on and off; how
/// long each gateway took is printed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_RLS_CHANGES; tools/live/README.md"]
async fn redis_rls_policy_changes() {
    let mut c = sql_conn().await;
    c.query_drop("CREATE DATABASE IF NOT EXISTS redis")
        .await
        .unwrap();
    for p in ["rc_own", "rc_r"] {
        let _ = c
            .query_drop(format!("DROP POLICY IF EXISTS {p} ON redis.db{RF_DB}"))
            .await;
    }
    let _ = c.query_drop("DROP USER IF EXISTS 'rf_carol'@'%'").await;
    c.query_drop(format!(
        "CREATE USER 'rf_carol'@'%' IDENTIFIED BY '{RF_PW}'"
    ))
    .await
    .unwrap();
    c.query_drop("ALTER USER 'rf_carol'@'%' ATTRIBUTE '{\"team\": \"rc_a\"}'")
        .await
        .unwrap();
    c.query_drop("GRANT SELECT, INSERT, UPDATE, DELETE ON redis.* TO 'rf_carol'@'%'")
        .await
        .unwrap();
    let mut owner = Resp::open(&redis_addr(1), &user(), &password(), RF_DB).await;
    assert_eq!(owner.cmd(&["FLUSHDB"]).await, "+OK");
    for k in ["rc_a:1", "rc_b:1"] {
        assert_eq!(owner.cmd(&["SET", k, "v"]).await, "+OK");
    }
    let n = gateways().await;
    let carol = login_of("rf_carol");
    let mut conns = Vec::new();
    for gw in 1..=n {
        conns.push(Resp::open(&redis_addr(gw), &carol, RF_PW, RF_DB).await);
    }
    // Before any policy: carol reads both (and the filter is built).
    for a in &mut conns {
        assert_eq!(a.cmd(&["GET", "rc_b:1"]).await, "$v");
    }
    let t = format!("redis.db{RF_DB}");
    // (change, probe command, the answer once it shows)
    let steps: Vec<(String, [&str; 2], &str)> = vec![
        (
            format!("CREATE POLICY rc_own ON {t} USING (k LIKE 'rc_a:%')"),
            ["GET", "rc_b:1"],
            "$v",
        ),
        (
            format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"),
            ["GET", "rc_b:1"],
            "$nil",
        ),
        (
            format!("ALTER POLICY rc_own ON {t} USING (k LIKE 'rc_b:%')"),
            ["GET", "rc_b:1"],
            "$v",
        ),
        (
            format!("CREATE POLICY rc_r ON {t} AS RESTRICTIVE USING (k <> 'rc_b:1')"),
            ["GET", "rc_b:1"],
            "$nil",
        ),
        (format!("DROP POLICY rc_r ON {t}"), ["GET", "rc_b:1"], "$v"),
        (
            format!(
                "ALTER POLICY rc_own ON {t} USING (k LIKE CONCAT(SPRIG_USER_ATTR('team'), ':%'))"
            ),
            ["GET", "rc_b:1"],
            "$nil",
        ),
        (
            "ALTER USER 'rf_carol'@'%' ATTRIBUTE '{\"team\": \"rc_b\"}'".to_owned(),
            ["GET", "rc_b:1"],
            "$v",
        ),
        (
            format!("ALTER POLICY rc_own ON {t} USING (k LIKE 'rc_a:%')"),
            ["GET", "rc_b:1"],
            "$nil",
        ),
        (
            format!("ALTER TABLE {t} DISABLE ROW LEVEL SECURITY"),
            ["GET", "rc_b:1"],
            "$v",
        ),
    ];
    let mut out = Vec::new();
    for (st, probe, want) in &steps {
        c.query_drop(st.as_str())
            .await
            .unwrap_or_else(|e| panic!("{st}: {e}"));
        let changed = Instant::now();
        for (i, a) in conns.iter_mut().enumerate() {
            let first = a.cmd(probe).await;
            let mut got = first.clone();
            while got != *want && changed.elapsed() < Duration::from_secs(10) {
                tokio::time::sleep(Duration::from_millis(20)).await;
                got = a.cmd(probe).await;
            }
            println!(
                "gw{} {st}: first {first}, settled {got} after {} ms",
                i + 1,
                changed.elapsed().as_millis()
            );
            assert_eq!(&got, want, "gw{} {st}", i + 1);
            if i == 0 {
                out.push(format!("{st}: first {first}"));
            }
        }
    }
    let _ = c
        .query_drop(format!("DROP POLICY IF EXISTS rc_own ON {t}"))
        .await;
    assert_eq!(owner.cmd(&["FLUSHDB"]).await, "+OK");
    let _ = c.query_drop("DROP USER IF EXISTS 'rf_carol'@'%'").await;
    std::fs::write(var("SPRIG_RLS_CHANGES"), out.join("\n") + "\n").unwrap();
}
