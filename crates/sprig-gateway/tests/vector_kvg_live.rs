//! Redis Search `VECTOR` fields and Neo4j vector indexes on engine
//! databases, through a live gateway.
//!
//! - `redis_vectors_match_redis8`: every step of
//!   `tests/data/vector_kvg_redis8.json` (recorded from a `redis:8-alpine`
//!   container as a black box by `tests/data/vector_kvg_record.py`) runs on
//!   the gateway's Redis port; replies must equal Redis's (scores within
//!   1e-5), except the steps listed in [`REDIS_KNOWN`].
//! - `neo4j_vectors_match_neo4j`: the same for
//!   `tests/data/vector_kvg_neo4j.json` (`neo4j:2026.10.1-community`) over
//!   Bolt, on the graph `veckvg.g`, except [`NEO4J_KNOWN`].
//! - `vectors_survive_a_leader_change`: three gateways; a Redis index and
//!   a graph vector index written before the unit's leader stops, more
//!   writes through another gateway after, and every gateway's KNN answer
//!   equal to the exact one computed here.
//! - `exact_search_cost`: what an exact KNN costs today (no graph yet):
//!   5,000 hashes and 5,000 nodes of 128 values, p50 and p95 of 20
//!   searches through each port (printed).
//!
//! Runs on the stack of `tools/live/stack.sh`:
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test vector_kvg_live -- --ignored --test-threads 1 \
//!     redis_vectors_match_redis8 neo4j_vectors_match_neo4j exact_search_cost
//! # three gateways:
//! SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3 && tools/live/stack.sh tenant live
//! export SPRIG_LIVE_STACK=tools/live/stack.sh
//! export SPRIG_LIVE_TENANT_ID=$(tools/live/stack.sh ctl -o json tenant show live | jq .tenant_id)
//! cargo test -p sprig-gateway --test vector_kvg_live -- --ignored vectors_survive_a_leader_change
//! ```
//!
//! The variables are `stack.sh env`'s (`SPRIG_LIVE_USER`,
//! `SPRIG_LIVE_PASSWORD`, `SPRIG_LIVE_GW<n>_REDIS` / `_BOLT` / `_MYSQL` /
//! `_HTTP`), plus `SPRIG_LIVE_STACK` and `SPRIG_LIVE_TENANT_ID` for the
//! three-gateway test. Uses Redis database 0 (keys `vk:*`, `vc:*`, `vd:*`,
//! `vm:*`; flushed) and the database `veckvg`, dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::many_single_char_names,
    clippy::cast_possible_wrap,
    missing_docs
)]

use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value as Json, json};
use sprig_proto_bolt::PackValue;
use sprig_proto_bolt::client::BoltClient;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

/// Redis steps whose answer differs, by the step's first three arguments,
/// with why.
const REDIS_KNOWN: &[(&str, &str)] = &[];

/// Neo4j steps whose answer differs, by statement, with why.
const NEO4J_KNOWN: &[(&str, &str)] = &[
    (
        "CALL db.index.vector.queryNodes('vk_rel', 2, [0.31,0.2,0.1]) YIELD node RETURN node",
        "the same ArgumentError; Neo4j's text also prints its internal index description",
    ),
    (
        "CREATE VECTOR INDEX vk_emb FOR (n:VkDoc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}",
        "the same EquivalentSchemaRuleAlreadyExists; Neo4j's text prints its internal index description, ours the name",
    ),
    (
        "CREATE VECTOR INDEX vk_bad FOR (n:VkB) ON n.v OPTIONS {indexConfig: {`vector.bogus`: 1}}",
        "the same InvalidArguments; the list of supported settings is Neo4j 5.26's",
    ),
];

fn var(k: &str) -> String {
    std::env::var(k)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("{k} is not set (a live test: see this file's docs)"))
}

fn data(name: &str) -> Json {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data")
        .join(name);
    serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap()
}

// ------------------------------------------------------------------ Redis

/// A small RESP client: replies as the recorder writes them.
struct Resp {
    r: BufReader<tokio::net::tcp::OwnedReadHalf>,
    w: tokio::net::tcp::OwnedWriteHalf,
}

impl Resp {
    async fn connect(addr: &str) -> Self {
        let s = TcpStream::connect(addr).await.unwrap();
        let (r, w) = s.into_split();
        let mut c = Self {
            r: BufReader::new(r),
            w,
        };
        let auth = c
            .cmd(&[
                b"AUTH".to_vec(),
                var("SPRIG_LIVE_USER").into_bytes(),
                var("SPRIG_LIVE_PASSWORD").into_bytes(),
            ])
            .await;
        assert_eq!(auth, json!("OK"), "AUTH");
        c
    }

    async fn cmd(&mut self, args: &[Vec<u8>]) -> Json {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            out.extend_from_slice(a);
            out.extend_from_slice(b"\r\n");
        }
        self.w.write_all(&out).await.unwrap();
        Box::pin(self.read()).await
    }

    async fn read(&mut self) -> Json {
        let mut line = Vec::new();
        self.r.read_until(b'\n', &mut line).await.unwrap();
        let (t, rest) = (
            line[0],
            String::from_utf8_lossy(&line[1..line.len() - 2]).into_owned(),
        );
        match t {
            b'+' => json!(rest),
            b'-' => json!({"error": rest}),
            b':' | b'(' => json!(rest.parse::<i64>().unwrap()),
            b'$' => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return Json::Null;
                }
                let mut d = vec![0; usize::try_from(n).unwrap() + 2];
                self.r.read_exact(&mut d).await.unwrap();
                d.truncate(d.len() - 2);
                match String::from_utf8(d) {
                    Ok(s) => json!(s),
                    Err(e) => json!({"bytes": hex(e.as_bytes())}),
                }
            }
            b'*' | b'~' | b'>' => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return Json::Null;
                }
                let mut v = Vec::new();
                for _ in 0..n {
                    v.push(Box::pin(self.read()).await);
                }
                Json::Array(v)
            }
            b'%' => {
                let n: usize = rest.parse().unwrap();
                let mut v = Vec::new();
                for _ in 0..n {
                    let k = Box::pin(self.read()).await;
                    let x = Box::pin(self.read()).await;
                    v.push(json!([k, x]));
                }
                json!({"map": v})
            }
            b'_' => Json::Null,
            b',' => json!({"double": rest}),
            b'#' => json!(rest == "t"),
            other => panic!("unexpected RESP type {}", other as char),
        }
    }
}

fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    b.iter().fold(String::new(), |mut s, x| {
        let _ = write!(s, "{x:02x}");
        s
    })
}

/// A recorded argument as bytes (`{"f32": [...]}`, `{"f64": [...]}`).
fn arg(a: &Json) -> Vec<u8> {
    match a {
        Json::String(s) => s.clone().into_bytes(),
        Json::Object(m) if m.contains_key("f32") => m["f32"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|x| (x.as_f64().unwrap() as f32).to_le_bytes())
            .collect(),
        Json::Object(m) if m.contains_key("f64") => m["f64"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|x| x.as_f64().unwrap().to_le_bytes())
            .collect(),
        other => other.to_string().into_bytes(),
    }
}

/// Two replies are the same: strings equal or numbers within 1e-5
/// (scores are 32-bit floats computed in another order), arrays in order.
fn same(a: &Json, b: &Json) -> bool {
    match (a, b) {
        (Json::String(x), Json::String(y)) => x == y || close(x, y),
        (Json::Array(x), Json::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q))
        }
        (Json::Number(x), Json::Number(y)) => {
            (x.as_f64().unwrap() - y.as_f64().unwrap()).abs()
                <= 1e-5 * y.as_f64().unwrap().abs().max(1.0)
        }
        _ => a == b,
    }
}

fn close(x: &str, y: &str) -> bool {
    match (x.parse::<f64>(), y.parse::<f64>()) {
        (Ok(p), Ok(q)) => (p - q).abs() <= 1e-5 * q.abs().max(1.0) || (p.is_nan() && q.is_nan()),
        _ => false,
    }
}

/// A RESP2 `FT.SEARCH` reply as (total, [(key, fields as sorted pairs)]).
/// A document of a search reply: its key and its fields, sorted.
type DocOf = (String, Vec<(String, Json)>);

fn search_of(v: &Json) -> Option<(i64, Vec<DocOf>)> {
    let a = v.as_array()?;
    let total = a.first()?.as_i64()?;
    let mut docs = Vec::new();
    let mut i = 1;
    while i < a.len() {
        let key = a[i].as_str()?.to_owned();
        let mut fields = Vec::new();
        if let Some(Json::Array(f)) = a.get(i + 1) {
            for p in f.chunks(2) {
                fields.push((p[0].as_str()?.to_owned(), p[1].clone()));
            }
            fields.sort_by(|x, y| x.0.cmp(&y.0));
            i += 2;
        } else {
            i += 1;
        }
        docs.push((key, fields));
    }
    Some((total, docs))
}

fn same_docs(a: &[DocOf], b: &[DocOf]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.0 == y.0
                && x.1.len() == y.1.len()
                && x.1
                    .iter()
                    .zip(&y.1)
                    .all(|(p, q)| p.0 == q.0 && same(&p.1, &q.1))
        })
}

/// Whether `got` passes step `check` against `want`.
fn passes(check: &str, got: &Json, want: &Json) -> bool {
    match check {
        "skip" => true,
        "exact" => same(got, want),
        "search" | "search_unordered" => {
            let (Some((gt, mut gd)), Some((wt, mut wd))) = (search_of(got), search_of(want)) else {
                return same(got, want);
            };
            if check == "search_unordered" {
                gd.sort_by(|x, y| x.0.cmp(&y.0));
                wd.sort_by(|x, y| x.0.cmp(&y.0));
            }
            gt == wt && same_docs(&gd, &wd)
        }
        "set" => {
            let sorted = |v: &Json| {
                let mut s: Vec<String> = v
                    .as_array()
                    .map(|a| a.iter().map(Json::to_string).collect())
                    .unwrap_or_default();
                s.sort();
                s
            };
            sorted(got) == sorted(want)
        }
        "info" => {
            let pick = |v: &Json| -> Vec<(String, Json)> {
                let a = v.as_array().cloned().unwrap_or_default();
                a.chunks(2)
                    .filter_map(|p| Some((p[0].as_str()?.to_owned(), p.get(1)?.clone())))
                    .filter(|(k, _)| {
                        matches!(
                            k.as_str(),
                            "index_name"
                                | "index_definition"
                                | "attributes"
                                | "num_docs"
                                | "hash_indexing_failures"
                        )
                    })
                    .collect()
            };
            let (g, w) = (pick(got), pick(want));
            g.len() == w.len()
                && g.iter()
                    .zip(&w)
                    .all(|(x, y)| x.0 == y.0 && same(&x.1, &y.1))
        }
        other => panic!("unknown check {other}"),
    }
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn redis_vectors_match_redis8() {
    let mut c = Resp::connect(&var("SPRIG_LIVE_GW1_REDIS")).await;
    let d = data("vector_kvg_redis8.json");
    let steps = d["steps"].as_array().unwrap();
    let (mut equal, mut known, mut bad) = (0, 0, Vec::new());
    for s in steps {
        let args: Vec<Vec<u8>> = s["args"].as_array().unwrap().iter().map(arg).collect();
        let name: Vec<String> = s["args"]
            .as_array()
            .unwrap()
            .iter()
            .take(3)
            .map(|a| a.as_str().unwrap_or("<vector>").to_owned())
            .collect();
        let name = name.join(" ");
        let check = s["check"].as_str().unwrap();
        let got = c.cmd(&args).await;
        if passes(check, &got, &s["reply"]) {
            equal += 1;
        } else if REDIS_KNOWN.iter().any(|(k, _)| *k == name) {
            known += 1;
        } else {
            bad.push(format!(
                "{name} ({check})\n  redis: {}\n  ours:  {got}",
                s["reply"]
            ));
        }
    }
    println!(
        "redis vectors: {equal} equal, {known} known, {} other of {}",
        bad.len(),
        steps.len()
    );
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

// ------------------------------------------------------------------ Neo4j

async fn sql(addr: &str) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default()
                .with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ));
    Conn::new(opts).await.unwrap()
}

async fn bolt(addr: &str) -> BoltClient<TcpStream> {
    let s = TcpStream::connect(addr).await.unwrap();
    let mut c = BoltClient::handshake(s, None).await.unwrap();
    c.login(&var("SPRIG_LIVE_USER"), &var("SPRIG_LIVE_PASSWORD"))
        .await
        .unwrap();
    c
}

/// A Bolt value as Neo4j's HTTP API shows it (a node as its properties).
fn plain(v: &PackValue) -> Json {
    match v {
        PackValue::Null => Json::Null,
        PackValue::Bool(b) => json!(b),
        PackValue::Int(i) => json!(i),
        PackValue::Float(f) => json!(f),
        PackValue::String(s) => json!(s),
        PackValue::Bytes(b) => json!(hex(b)),
        PackValue::List(l) => Json::Array(l.iter().map(plain).collect()),
        PackValue::Map(m) => Json::Object(m.iter().map(|(k, x)| (k.clone(), plain(x))).collect()),
        PackValue::Struct { tag: 0x4E, fields } => fields.get(2).map_or(Json::Null, plain),
        PackValue::Struct { fields, .. } => Json::Array(fields.iter().map(plain).collect()),
    }
}

/// Numbers within 1e-6 (scores are 32-bit floats), maps by key.
fn same_value(a: &Json, b: &Json) -> bool {
    match (a, b) {
        (Json::Number(x), Json::Number(y)) => {
            (x.as_f64().unwrap() - y.as_f64().unwrap()).abs() <= 1e-6
        }
        (Json::Array(x), Json::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_value(p, q))
        }
        (Json::Object(x), Json::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| same_value(v, w)))
        }
        _ => a == b,
    }
}

async fn graph_answer(c: &mut BoltClient<TcpStream>, q: &str, db: &str) -> Json {
    match c.query(q, vec![], vec![("db", PackValue::str(db))]).await {
        Ok(r) => json!({
            "columns": r.fields,
            "rows": r.records.iter().map(|row| row.iter().map(plain).collect::<Vec<_>>()).collect::<Vec<_>>(),
        }),
        Err(e) => json!({"error": e.code, "message": e.message}),
    }
}

fn graph_passes(check: &str, got: &Json, want: &Json) -> bool {
    match check {
        "skip" => true,
        "rows" => {
            same_value(&got["columns"], &want["columns"]) && same_value(&got["rows"], &want["rows"])
        }
        "error" => {
            got["error"] == want["error"]
                && want["message"]
                    .as_str()
                    .zip(got["message"].as_str())
                    // Neo4j adds the position of a syntax error.
                    .is_some_and(|(w, g)| w.starts_with(g) || g == w.split(" (line ").next().unwrap_or(w))
        }
        other => panic!("unknown check {other}"),
    }
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_BOLT, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn neo4j_vectors_match_neo4j() {
    let mut s = sql(&var("SPRIG_LIVE_GW1_MYSQL")).await;
    s.query_drop("DROP DATABASE IF EXISTS veckvg")
        .await
        .unwrap();
    s.query_drop("CREATE DATABASE veckvg").await.unwrap();
    s.query_drop("CREATE GRAPH veckvg.g").await.unwrap();
    let mut c = bolt(&var("SPRIG_LIVE_GW1_BOLT")).await;
    let d = data("vector_kvg_neo4j.json");
    let steps = d["steps"].as_array().unwrap();
    let (mut equal, mut known, mut bad) = (0, 0, Vec::new());
    for st in steps {
        let q = st["q"].as_str().unwrap();
        let check = st["check"].as_str().unwrap();
        let got = graph_answer(&mut c, q, "veckvg.g").await;
        if graph_passes(check, &got, &st["reply"]) {
            equal += 1;
        } else if NEO4J_KNOWN.iter().any(|(k, _)| *k == q) && got["error"] == st["reply"]["error"] {
            known += 1;
        } else {
            bad.push(format!(
                "{q} ({check})\n  neo4j: {}\n  ours:  {got}",
                st["reply"]
            ));
        }
    }
    println!(
        "neo4j vectors: {equal} equal, {known} known, {} other of {}",
        bad.len(),
        steps.len()
    );
    s.query_drop("DROP DATABASE IF EXISTS veckvg")
        .await
        .unwrap();
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

// ---------------------------------------------------- three gateways

fn http_addrs() -> Vec<String> {
    (1..=3)
        .map(|n| var(&format!("SPRIG_LIVE_GW{n}_HTTP")))
        .collect()
}

async fn http_get(addr: &str, path: &str) -> Json {
    let Ok(mut s) = TcpStream::connect(addr).await else {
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

async fn leader(http: &[String], unit: u64, up: &[usize]) -> Option<usize> {
    for &n in up {
        let v = http_get(&http[n - 1], "/admin/v1/engine/units").await;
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

/// Item `i`'s vector.
fn vec_of(i: i64) -> [f32; 4] {
    let x = i as f32;
    [
        x.sin(),
        (x * 0.7).cos(),
        (x * 0.3).sin() + 0.5,
        1.0 / (1.0 + x),
    ]
}

/// The exact top 5 by squared L2 (Redis, f32 values) or by Neo4j's cosine
/// score (the values as the statement's text gave them, the score rounded to
/// f32, ties by id), as each server ranks them.
fn top5(items: &[(i64, [f32; 4])], q: &[f32; 4], cosine: bool) -> Vec<i64> {
    let as_text = |x: f32| format!("{x:e}").parse::<f64>().unwrap();
    let mut d: Vec<(f64, i64)> = items
        .iter()
        .map(|(id, v)| {
            let (mut dot, mut na, mut nb, mut l2) = (0f64, 0f64, 0f64, 0f64);
            for k in 0..4 {
                let (a, b) = if cosine {
                    (as_text(v[k]), as_text(q[k]))
                } else {
                    (f64::from(v[k]), f64::from(q[k]))
                };
                dot += a * b;
                na += a * a;
                nb += b * b;
                l2 += (a - b) * (a - b);
            }
            let key = if cosine {
                let score = f64::midpoint(1.0, (dot / (na * nb).sqrt()).clamp(-1.0, 1.0));
                -f64::from(score as f32)
            } else {
                l2
            };
            (key, *id)
        })
        .collect();
    d.sort_by(|a, b| a.partial_cmp(b).unwrap());
    d.iter().take(5).map(|x| x.1).collect()
}

async fn redis_top(addr: &str, q: &[f32; 4]) -> Option<Vec<i64>> {
    TcpStream::connect(addr).await.ok()?;
    let mut c = Resp::connect(addr).await;
    let r = c
        .cmd(&[
            b"FT.SEARCH".to_vec(),
            b"vm_i".to_vec(),
            b"*=>[KNN 5 @v $q AS s]".to_vec(),
            b"PARAMS".to_vec(),
            b"2".to_vec(),
            b"q".to_vec(),
            q.iter().flat_map(|x| x.to_le_bytes()).collect(),
            b"SORTBY".to_vec(),
            b"s".to_vec(),
            b"NOCONTENT".to_vec(),
            b"DIALECT".to_vec(),
            b"2".to_vec(),
        ])
        .await;
    let a = r.as_array()?;
    a.iter()
        .skip(1)
        .map(|k| k.as_str()?.strip_prefix("vm:")?.parse().ok())
        .collect()
}

async fn graph_top(addr: &str, q: &[f32; 4]) -> Option<Vec<i64>> {
    TcpStream::connect(addr).await.ok()?;
    let mut c = bolt(addr).await;
    let lit = format!(
        "[{}]",
        q.iter()
            .map(|x| format!("{x:e}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let r = c
        .query(
            &format!("CALL db.index.vector.queryNodes('vm_g', 5, {lit}) YIELD node RETURN node.id"),
            vec![],
            vec![("db", PackValue::str("veckvg.g"))],
        )
        .await
        .ok()?;
    r.records
        .iter()
        .map(|row| match row.first() {
            Some(PackValue::Int(i)) => Some(*i),
            _ => None,
        })
        .collect()
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW<1-3>_REDIS/_BOLT/_MYSQL/_HTTP, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_STACK, SPRIG_LIVE_TENANT_ID; tools/live/README.md"]
async fn vectors_survive_a_leader_change() {
    let http = http_addrs();
    let redis: Vec<String> = (1..=3)
        .map(|n| var(&format!("SPRIG_LIVE_GW{n}_REDIS")))
        .collect();
    let bolts: Vec<String> = (1..=3)
        .map(|n| var(&format!("SPRIG_LIVE_GW{n}_BOLT")))
        .collect();
    let unit: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let a = wait_for("a leader", 30, || leader(&http, unit, &[1, 2, 3])).await;
    println!("leader before: gw{a}");
    let mut s = sql(&var(&format!("SPRIG_LIVE_GW{a}_MYSQL"))).await;
    s.query_drop("DROP DATABASE IF EXISTS veckvg")
        .await
        .unwrap();
    s.query_drop("CREATE DATABASE veckvg").await.unwrap();
    s.query_drop("CREATE GRAPH veckvg.g").await.unwrap();
    drop(s);
    let mut r = Resp::connect(&redis[a - 1]).await;
    r.cmd(&[b"FLUSHDB".to_vec()]).await;
    let create =
        "FT.CREATE vm_i PREFIX 1 vm: SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 4 DISTANCE_METRIC L2";
    let ok = r
        .cmd(
            &create
                .split(' ')
                .map(|w| w.as_bytes().to_vec())
                .collect::<Vec<_>>(),
        )
        .await;
    assert_eq!(ok, json!("OK"));
    let mut g = bolt(&bolts[a - 1]).await;
    let db = || vec![("db", PackValue::str("veckvg.g"))];
    g.query(
        "CREATE VECTOR INDEX vm_g FOR (n:VmItem) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
        vec![],
        db(),
    )
    .await
    .unwrap();
    let mut items: Vec<(i64, [f32; 4])> = Vec::new();
    let put = |i: i64, v: [f32; 4]| {
        let mut a = vec![
            b"HSET".to_vec(),
            format!("vm:{i}").into_bytes(),
            b"v".to_vec(),
        ];
        a.push(v.iter().flat_map(|x| x.to_le_bytes()).collect());
        a
    };
    let props = |i: i64, v: &[f32; 4]| {
        format!(
            "{{id: {i}, v: [{}]}}",
            v.iter()
                .map(|x| format!("{x:e}"))
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    for i in 1..=200 {
        r.cmd(&put(i, vec_of(i))).await;
        items.push((i, vec_of(i)));
    }
    let nodes: Vec<String> = (1..=200)
        .map(|i| format!("(:VmItem {})", props(i, &vec_of(i))))
        .collect();
    g.query(&format!("CREATE {}", nodes.join(", ")), vec![], db())
        .await
        .unwrap();
    // The graph holds the same 200 items; Redis changes below don't touch it.
    let mut gitems: Vec<(i64, [f32; 4])> = items.clone();
    drop(r);
    drop(g);
    stack("stop", a);
    let rest: Vec<usize> = (1..=3).filter(|&n| n != a).collect();
    let b = wait_for("a new leader", 180, || leader(&http, unit, &rest)).await;
    println!("leader after: gw{b}");
    let w = rest[0];
    let mut r = wait_for("a Redis session on the new leader", 60, || {
        let addr = redis[w - 1].clone();
        async move {
            let mut c = Resp::connect(&addr).await;
            (c.cmd(&[b"PING".to_vec()]).await == json!("PONG")).then_some(c)
        }
    })
    .await;
    for i in 201..=260 {
        let x = r.cmd(&put(i, vec_of(i))).await;
        assert!(x.is_i64(), "{x}");
        items.push((i, vec_of(i)));
    }
    for i in (1..=60).step_by(3) {
        let v = vec_of(i + 1000);
        r.cmd(&put(i, v)).await;
        items.iter_mut().find(|x| x.0 == i).unwrap().1 = v;
    }
    let del: Vec<Vec<u8>> = std::iter::once(b"DEL".to_vec())
        .chain((241..=260).map(|i| format!("vm:{i}").into_bytes()))
        .collect();
    r.cmd(&del).await;
    items.retain(|x| x.0 <= 240);
    let mut g = bolt(&bolts[w - 1]).await;
    for i in (2..=80).step_by(4) {
        let v = vec_of(i + 2000);
        g.query(
            &format!("MATCH (n:VmItem {{id: {i}}}) SET n = {}", props(i, &v)),
            vec![],
            db(),
        )
        .await
        .unwrap();
        gitems.iter_mut().find(|x| x.0 == i).unwrap().1 = v;
    }
    g.query(
        "MATCH (n:VmItem) WHERE n.id > 190 DETACH DELETE n",
        vec![],
        db(),
    )
    .await
    .unwrap();
    gitems.retain(|x| x.0 <= 190);
    drop(r);
    drop(g);
    let queries = [
        [0.3f32, -0.2, 0.9, 0.1],
        [0.9, 0.1, -0.5, 0.2],
        [-0.4, 0.6, 0.6, 0.05],
    ];
    for q in &queries {
        let want_r = top5(&items, q, false);
        let want_g = top5(&gitems, q, true);
        for &n in &rest {
            let got = wait_for(&format!("gw{n} Redis"), 60, || redis_top(&redis[n - 1], q)).await;
            assert_eq!(got, want_r, "gw{n} redis {q:?}");
            let got = wait_for(&format!("gw{n} Bolt"), 60, || graph_top(&bolts[n - 1], q)).await;
            assert_eq!(got, want_g, "gw{n} graph {q:?}");
        }
    }
    stack("start", a);
    for q in &queries {
        let want_r = top5(&items, q, false);
        let want_g = top5(&gitems, q, true);
        let got = wait_for(&format!("gw{a} Redis again"), 120, || {
            let (addr, want) = (redis[a - 1].clone(), want_r.clone());
            async move { redis_top(&addr, q).await.filter(|g| *g == want) }
        })
        .await;
        assert_eq!(got, want_r);
        let got = wait_for(&format!("gw{a} Bolt again"), 120, || {
            let (addr, want) = (bolts[a - 1].clone(), want_g.clone());
            async move { graph_top(&addr, q).await.filter(|g| *g == want) }
        })
        .await;
        assert_eq!(got, want_g);
    }
    let mut r = Resp::connect(&redis[a - 1]).await;
    r.cmd(&[b"FT.DROPINDEX".to_vec(), b"vm_i".to_vec(), b"DD".to_vec()])
        .await;
    let mut s = sql(&var(&format!("SPRIG_LIVE_GW{a}_MYSQL"))).await;
    s.query_drop("DROP DATABASE IF EXISTS veckvg")
        .await
        .unwrap();
    println!(
        "vector leader change: {} Redis hashes and {} graph nodes, the exact top 5 equal on all three gateways",
        items.len(),
        gitems.len()
    );
}

impl Resp {
    /// Sends every command, then reads every reply (one round trip).
    async fn pipeline(&mut self, cmds: &[Vec<Vec<u8>>]) -> Vec<Json> {
        let mut out = Vec::new();
        for args in cmds {
            out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
            for a in args {
                out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
                out.extend_from_slice(a);
                out.extend_from_slice(b"\r\n");
            }
        }
        self.w.write_all(&out).await.unwrap();
        let mut r = Vec::with_capacity(cmds.len());
        for _ in cmds {
            r.push(Box::pin(self.read()).await);
        }
        r
    }
}

fn pct(mut v: Vec<Duration>) -> (f64, f64) {
    v.sort();
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    (ms(v[v.len() / 2]), ms(v[v.len() * 95 / 100]))
}

fn wide(i: usize) -> Vec<f32> {
    (0..128)
        .map(|k| ((i * 31 + k * 7) as f32 * 0.013).sin())
        .collect()
}

#[tokio::test]
#[ignore = "live: needs SPRIG_LIVE_GW1_REDIS, SPRIG_LIVE_GW1_BOLT, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn exact_search_cost() {
    const N: usize = 5_000;
    let mut r = Resp::connect(&var("SPRIG_LIVE_GW1_REDIS")).await;
    r.cmd(&[b"FLUSHDB".to_vec()]).await;
    let create = "FT.CREATE vs_i PREFIX 1 vs: SCHEMA v VECTOR FLAT 6 TYPE FLOAT32 DIM 128 DISTANCE_METRIC COSINE";
    let ok = r
        .cmd(
            &create
                .split(' ')
                .map(|w| w.as_bytes().to_vec())
                .collect::<Vec<_>>(),
        )
        .await;
    assert_eq!(ok, json!("OK"));
    for chunk in (0..N).collect::<Vec<_>>().chunks(500) {
        let cmds: Vec<Vec<Vec<u8>>> = chunk
            .iter()
            .map(|&i| {
                vec![
                    b"HSET".to_vec(),
                    format!("vs:{i}").into_bytes(),
                    b"v".to_vec(),
                    wide(i).iter().flat_map(|x| x.to_le_bytes()).collect(),
                ]
            })
            .collect();
        r.pipeline(&cmds).await;
    }
    let mut times = Vec::new();
    for t in 0..20 {
        let q: Vec<u8> = wide(N + t).iter().flat_map(|x| x.to_le_bytes()).collect();
        let start = Instant::now();
        let got = r
            .cmd(&[
                b"FT.SEARCH".to_vec(),
                b"vs_i".to_vec(),
                b"*=>[KNN 10 @v $q AS s]".to_vec(),
                b"PARAMS".to_vec(),
                b"2".to_vec(),
                b"q".to_vec(),
                q,
                b"SORTBY".to_vec(),
                b"s".to_vec(),
                b"NOCONTENT".to_vec(),
                b"DIALECT".to_vec(),
                b"2".to_vec(),
            ])
            .await;
        times.push(start.elapsed());
        assert_eq!(got.as_array().map(Vec::len), Some(11), "{got}");
    }
    let (p50, p95) = pct(times);
    println!("redis exact KNN 10 over {N} x 128: p50 {p50:.1} ms, p95 {p95:.1} ms");
    r.cmd(&[b"FT.DROPINDEX".to_vec(), b"vs_i".to_vec(), b"DD".to_vec()])
        .await;

    let mut s = sql(&var("SPRIG_LIVE_GW1_MYSQL")).await;
    s.query_drop("DROP DATABASE IF EXISTS veckvg")
        .await
        .unwrap();
    s.query_drop("CREATE DATABASE veckvg").await.unwrap();
    s.query_drop("CREATE GRAPH veckvg.g").await.unwrap();
    let mut g = bolt(&var("SPRIG_LIVE_GW1_BOLT")).await;
    let db = || vec![("db", PackValue::str("veckvg.g"))];
    g.query(
        "CREATE VECTOR INDEX vs_g FOR (n:VsItem) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 128}}",
        vec![],
        db(),
    )
    .await
    .unwrap();
    for chunk in (0..N).collect::<Vec<_>>().chunks(250) {
        let rows: Vec<PackValue> = chunk
            .iter()
            .map(|&i| {
                PackValue::map([
                    ("id", PackValue::Int(i as i64)),
                    (
                        "v",
                        PackValue::List(
                            wide(i)
                                .iter()
                                .map(|x| PackValue::Float(f64::from(*x)))
                                .collect(),
                        ),
                    ),
                ])
            })
            .collect();
        g.query(
            "UNWIND $rows AS r CREATE (:VsItem {id: r.id, v: r.v})",
            vec![("rows", PackValue::List(rows))],
            db(),
        )
        .await
        .unwrap();
    }
    let mut times = Vec::new();
    for t in 0..20 {
        let q = PackValue::List(
            wide(N + t)
                .iter()
                .map(|x| PackValue::Float(f64::from(*x)))
                .collect(),
        );
        let start = Instant::now();
        let got = g
            .query(
                "CALL db.index.vector.queryNodes('vs_g', 10, $q) YIELD node, score RETURN node.id, score",
                vec![("q", q)],
                db(),
            )
            .await
            .unwrap();
        times.push(start.elapsed());
        assert_eq!(got.records.len(), 10);
    }
    let (p50, p95) = pct(times);
    println!("graph exact queryNodes 10 over {N} x 128: p50 {p50:.1} ms, p95 {p95:.1} ms");
    s.query_drop("DROP DATABASE IF EXISTS veckvg")
        .await
        .unwrap();
}
