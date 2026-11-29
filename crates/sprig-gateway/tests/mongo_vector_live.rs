//! MongoDB `$vectorSearch` and vector search indexes on engine
//! collections, through the MongoDB Rust driver: exact searches equal a
//! brute-force answer computed here, approximate ones are measured
//! against exact ones (recall@10), filters and `BinData` vectors, the
//! errors, the index commands, and (with three gateways) a leader change
//! and an index dropped on another leader leaving no graph on any node.
//!
//! Needs the local stack of `tools/live/stack.sh` and a tenant made by
//! `stack.sh tenant`:
//!
//! ```sh
//! tools/live/stack.sh up 1            # or `up 3` for the leader-change test
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! export SPRIG_LIVE_STACK=tools/live/stack.sh
//! export SPRIG_LIVE_TENANT_ID=$(tools/live/stack.sh ctl -o json tenant show live | jq .tenant_id)
//! cargo test -p sprig-gateway --test mongo_vector_live -- --ignored --test-threads 1 --nocapture
//! ```
//!
//! The variables are `stack.sh env`'s (`SPRIG_LIVE_USER`,
//! `SPRIG_LIVE_PASSWORD`, `SPRIG_LIVE_GW<n>_MONGO` and `_HTTP`), plus
//! `SPRIG_LIVE_STACK` and `SPRIG_LIVE_TENANT_ID` for the leader change,
//! and `SPRIG_LIVE_STATE` (the stack's state directory) for the graphs'
//! directories.
//! `SPRIG_TEST_VEC_N` sets the collection's size (default 3,000). Works in
//! the databases `vecmongo_live` and `vecmongo_multi`, dropped at the end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::many_single_char_names,
    clippy::float_cmp,
    missing_docs
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use mongodb::bson::{Binary, Bson, Document, doc};
use mongodb::{Client, Collection, Database};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (a live test: see this file's docs and tools/live/README.md)")
    })
}

async fn client(addr: &str) -> Client {
    let uri = format!(
        "mongodb://{}:{}@{addr}/?authSource=admin&directConnection=true&serverSelectionTimeoutMS=20000",
        var("SPRIG_LIVE_USER"),
        var("SPRIG_LIVE_PASSWORD")
    );
    Client::with_uri_str(&uri).await.unwrap()
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
    fn range(&mut self, lo: f64, hi: f64) -> f64 {
        lo + (hi - lo) * self.next()
    }
}

const DIMS: usize = 32;

/// `n` vectors around `n / 50` centres (real embeddings cluster).
fn clustered(g: &mut Rng, n: usize) -> Vec<Vec<f64>> {
    let centres: Vec<Vec<f64>> = (0..(n / 50).max(10))
        .map(|_| (0..DIMS).map(|_| g.range(-10.0, 10.0)).collect())
        .collect();
    (0..n)
        .map(|i| {
            centres[i % centres.len()]
                .iter()
                .map(|x| f64::from((x + g.range(-1.0, 1.0)) as f32))
                .collect()
        })
        .collect()
}

fn f32_binary(v: &[f64]) -> Bson {
    let f: Vec<f32> = v.iter().map(|x| *x as f32).collect();
    Bson::Binary(Binary::from(&mongodb::bson::binary::Vector::Float32(f)))
}

async fn load(c: &Collection<Document>, vecs: &[Vec<f64>]) {
    for (k, chunk) in vecs.chunks(500).enumerate() {
        let docs: Vec<Document> = chunk
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let id = (k * 500 + i) as i64;
                // Every tenth vector stored as BinData float32.
                let vb = if id % 10 == 3 {
                    f32_binary(v)
                } else {
                    Bson::Array(v.iter().map(|x| Bson::Double(*x)).collect())
                };
                doc! {"_id": id, "v": vb, "cat": (id % 5) as i32, "n": id}
            })
            .collect();
        c.insert_many(docs).await.unwrap();
    }
}

fn code_of(e: &mongodb::error::Error) -> i32 {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => c.code,
        _ => -1,
    }
}

async fn agg(c: &Collection<Document>, p: Vec<Document>) -> Result<Vec<Document>, i32> {
    let r = c.aggregate(p).await.map_err(|e| code_of(&e))?;
    r.try_collect().await.map_err(|e| code_of(&e))
}

fn search(q: &[f64], nc: Option<i32>, k: i32, filter: Option<Document>) -> Vec<Document> {
    let mut s = doc! {"index": "vx", "path": "v", "queryVector": q.to_vec(), "limit": k};
    match nc {
        Some(n) => s.insert("numCandidates", n),
        None => s.insert("exact", true),
    };
    if let Some(f) = filter {
        s.insert("filter", f);
    }
    vec![
        doc! {"$vectorSearch": s},
        doc! {"$project": {"_id": 1, "s": {"$meta": "vectorSearchScore"}}},
    ]
}

fn hits(d: &[Document]) -> Vec<(i64, f64)> {
    d.iter()
        .map(|x| (x.get_i64("_id").unwrap(), x.get_f64("s").unwrap()))
        .collect()
}

fn euclid(a: &[f64], b: &[f64]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(x, y)| {
            let d = f64::from(*x as f32) - f64::from(*y as f32);
            d * d
        })
        .sum::<f64>()
        .sqrt()
}

/// The `k` nearest ids and scores, by brute force here.
fn brute(vecs: &[Vec<f64>], q: &[f64], k: usize, keep: impl Fn(i64) -> bool) -> Vec<(i64, f64)> {
    let mut d: Vec<(f64, i64)> = vecs
        .iter()
        .enumerate()
        .filter(|(i, _)| keep(*i as i64))
        .map(|(i, v)| (euclid(v, q), i as i64))
        .collect();
    d.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    d.truncate(k);
    d.into_iter().map(|(x, i)| (i, 1.0 / (1.0 + x))).collect()
}

async fn create_index(db: &Database, coll: &str) {
    db.run_command(doc! {"createSearchIndexes": coll, "indexes": [{"name": "vx", "type": "vectorSearch",
        "definition": {"fields": [
            {"type": "vector", "path": "v", "numDimensions": DIMS as i32, "similarity": "euclidean"},
            {"type": "filter", "path": "cat"}, {"type": "filter", "path": "n"}]}}]})
        .await
        .unwrap();
}

/// Waits until index `vx` is queryable; how long that took. Fails when the
/// listing says the node searches exactly (no graph where one should be).
async fn queryable(c: &Collection<Document>, within: Duration) -> Duration {
    let t = Instant::now();
    loop {
        let l = agg(c, vec![doc! {"$listSearchIndexes": {"name": "vx"}}])
            .await
            .unwrap();
        if l.first().and_then(|d| d.get_bool("queryable").ok()) == Some(true) {
            assert_eq!(l[0].get_str("status").unwrap(), "READY");
            if let Ok(m) = l[0].get_str("message") {
                panic!("no graph behind index vx: {m}");
            }
            return t.elapsed();
        }
        assert!(t.elapsed() < within, "not queryable in {within:?}: {l:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// recall@k of `got` against `want`.
fn overlap(want: &[(i64, f64)], got: &[(i64, f64)]) -> usize {
    want.iter()
        .filter(|w| got.iter().any(|g| g.0 == w.0))
        .count()
}

/// p50 / p99 and queries per second of `n` searches on 8 clients.
async fn latency(
    c: &Collection<Document>,
    queries: Arc<Vec<Vec<f64>>>,
    nc: Option<i32>,
) -> (Duration, Duration, f64) {
    let next = Arc::new(AtomicUsize::new(0));
    let t = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let (c, next, queries) = (c.clone(), Arc::clone(&next), Arc::clone(&queries));
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= queries.len() {
                    return lat;
                }
                let s = Instant::now();
                agg(&c, search(&queries[i], nc, 10, None)).await.unwrap();
                lat.push(s.elapsed());
            }
        }));
    }
    let mut lat = Vec::new();
    for t in tasks {
        lat.extend(t.await.unwrap());
    }
    let wall = t.elapsed();
    lat.sort();
    (
        lat[lat.len() / 2],
        lat[(lat.len() * 99 / 100).min(lat.len() - 1)],
        lat.len() as f64 / wall.as_secs_f64(),
    )
}

fn size() -> usize {
    std::env::var("SPRIG_TEST_VEC_N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3_000)
}

#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MONGO; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn vector_search_on_engine_collections() {
    let cl = client(&var("SPRIG_LIVE_GW1_MONGO")).await;
    let db = cl.database("vecmongo_live");
    db.drop().await.unwrap();
    let c = db.collection::<Document>("items");
    let n = size();
    let mut g = Rng(42);
    let vecs = clustered(&mut g, n);
    let t = Instant::now();
    load(&c, &vecs).await;
    println!("loaded {n} x {DIMS} in {:?}", t.elapsed());
    let t = Instant::now();
    create_index(&db, "items").await;
    let built = queryable(&c, Duration::from_secs(600)).await;
    println!(
        "index queryable {built:?} after createSearchIndexes ({:?} in all)",
        t.elapsed()
    );
    let queries: Vec<Vec<f64>> = (0..50)
        .map(|i| {
            vecs[(i * 7919) % n]
                .iter()
                .map(|x| x + g.range(-0.5, 0.5))
                .collect()
        })
        .collect();
    // Exact equals brute force, ids and scores.
    for q in &queries {
        let got = hits(&agg(&c, search(q, None, 10, None)).await.unwrap());
        let want = brute(&vecs, q, 10, |_| true);
        assert_eq!(
            got.iter().map(|x| x.0).collect::<Vec<_>>(),
            want.iter().map(|x| x.0).collect::<Vec<_>>()
        );
        for (a, b) in got.iter().zip(&want) {
            assert!((a.1 - b.1).abs() < 1e-9, "{a:?} {b:?}");
        }
    }
    // Approximate against exact.
    let (mut hit, mut total) = (0, 0);
    for q in &queries {
        let ex = hits(&agg(&c, search(q, None, 10, None)).await.unwrap());
        let ap = hits(&agg(&c, search(q, Some(100), 10, None)).await.unwrap());
        total += ex.len();
        hit += overlap(&ex, &ap);
        // Every approximate hit has its exact score.
        for (id, s) in &ap {
            let d = euclid(&vecs[*id as usize], q);
            assert!((s - 1.0 / (1.0 + d)).abs() < 1e-9);
        }
    }
    let recall = hit as f64 / total as f64;
    println!("recall@10 at numCandidates 100: {recall:.3}");
    assert!(recall >= 0.95, "recall@10 {recall}");
    // Filtered, approximate and exact.
    let f = doc! {"cat": 2, "n": {"$gte": (n / 3) as i64}};
    let keep = |i: i64| i % 5 == 2 && i >= (n / 3) as i64;
    let (mut hit, mut total) = (0, 0);
    for q in queries.iter().take(20) {
        let ex = hits(&agg(&c, search(q, None, 10, Some(f.clone()))).await.unwrap());
        assert_eq!(
            ex.iter().map(|x| x.0).collect::<Vec<_>>(),
            brute(&vecs, q, 10, keep)
                .iter()
                .map(|x| x.0)
                .collect::<Vec<_>>()
        );
        let ap = hits(
            &agg(&c, search(q, Some(100), 10, Some(f.clone())))
                .await
                .unwrap(),
        );
        assert_eq!(ap.len(), 10);
        assert!(ap.iter().all(|x| keep(x.0)));
        total += ex.len();
        hit += overlap(&ex, &ap);
    }
    let frecall = hit as f64 / total as f64;
    println!("filtered (cat 2, n >= {}) recall@10: {frecall:.3}", n / 3);
    assert!(frecall >= 0.9, "filtered recall@10 {frecall}");
    // A BinData query vector.
    let q = &queries[0];
    let mut p = search(q, Some(100), 5, None);
    p[0].get_document_mut("$vectorSearch")
        .unwrap()
        .insert("queryVector", f32_binary(q));
    let got = hits(&agg(&c, p).await.unwrap());
    assert_eq!(got.len(), 5);
    assert_eq!(got[0].0, brute(&vecs, q, 1, |_| true)[0].0);
    // Errors as Atlas's rules say.
    let o = db.collection::<Document>("other");
    o.insert_one(doc! {"_id": 1}).await.unwrap();
    let vs = search(q, None, 3, None).remove(0);
    let cases: Vec<(Collection<Document>, Vec<Document>, i32)> = vec![
        (c.clone(), vec![doc! {"$match": {}}, vs.clone()], 40602),
        (
            o.clone(),
            vec![doc! {"$lookup": {"from": "items", "pipeline": [vs.clone()], "as": "j"}}],
            51047,
        ),
        (c.clone(), vec![doc! {"$facet": {"a": [vs.clone()]}}], 40600),
        (
            c.clone(),
            search(q, None, 3, Some(doc! {"other": 1})),
            39739,
        ),
        (c.clone(), search(&q[..8], None, 3, None), 39736),
        (c.clone(), search(q, Some(5), 10, None), 39738),
    ];
    for (coll, p, want) in cases {
        assert_eq!(agg(&coll, p.clone()).await.unwrap_err(), want, "{p:?}");
    }
    // An unknown index finds nothing.
    let mut p = search(q, None, 3, None);
    p[0].get_document_mut("$vectorSearch")
        .unwrap()
        .insert("index", "nope");
    assert!(agg(&c, p).await.unwrap().is_empty());
    // Latency on 8 clients.
    let many: Arc<Vec<Vec<f64>>> = Arc::new(
        (0..400)
            .map(|i| {
                vecs[(i * 104_729) % n]
                    .iter()
                    .map(|x| x + g.range(-0.5, 0.5))
                    .collect()
            })
            .collect(),
    );
    let (p50, p99, qps) = latency(&c, Arc::clone(&many), Some(100)).await;
    println!("approximate (numCandidates 100): p50 {p50:?}, p99 {p99:?}, {qps:.0} queries/s");
    let (p50, p99, qps) = latency(&c, many, None).await;
    println!("exact: p50 {p50:?}, p99 {p99:?}, {qps:.0} queries/s");
    // A new document is found; a deleted one isn't.
    let far = vec![500.0; DIMS];
    c.insert_one(doc! {"_id": -1i64, "v": far.clone(), "cat": 0, "n": -1i64})
        .await
        .unwrap();
    let got = hits(&agg(&c, search(&far, Some(20), 1, None)).await.unwrap());
    assert_eq!(got[0].0, -1);
    c.delete_one(doc! {"_id": -1i64}).await.unwrap();
    let got = hits(&agg(&c, search(&far, Some(20), 1, None)).await.unwrap());
    assert_ne!(got[0].0, -1);
    // The commands: update keeps the id, drop removes it.
    let l = agg(&c, vec![doc! {"$listSearchIndexes": {}}])
        .await
        .unwrap();
    assert_eq!(l.len(), 1);
    let id = l[0].get_str("id").unwrap().to_owned();
    db.run_command(
        doc! {"updateSearchIndex": "items", "name": "vx", "definition": {"fields": [
        {"type": "vector", "path": "v", "numDimensions": DIMS as i32, "similarity": "cosine"}]}},
    )
    .await
    .unwrap();
    queryable(&c, Duration::from_secs(600)).await;
    let l = agg(&c, vec![doc! {"$listSearchIndexes": {"name": "vx"}}])
        .await
        .unwrap();
    assert_eq!(l[0].get_str("id").unwrap(), id);
    assert_eq!(
        l[0].get_document("latestDefinition")
            .unwrap()
            .get_array("fields")
            .unwrap()
            .len(),
        1
    );
    db.run_command(doc! {"dropSearchIndex": "items", "name": "vx"})
        .await
        .unwrap();
    assert!(
        agg(&c, vec![doc! {"$listSearchIndexes": {}}])
            .await
            .unwrap()
            .is_empty()
    );
    db.drop().await.unwrap();
}

async fn http_get(addr: &str, path: &str) -> Value {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return Value::Null;
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    if s.write_all(req.as_bytes()).await.is_err() {
        return Value::Null;
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(body).unwrap_or(Value::Null)
}

/// The gateway among `up` that leads `unit`.
async fn leader(gw: &BTreeMap<u64, (String, String)>, unit: u64, up: &[u64]) -> Option<u64> {
    for &n in up {
        let v = http_get(&gw[&n].1, "/admin/v1/engine/units").await;
        if v["units"].as_array().is_some_and(|a| {
            a.iter()
                .any(|u| u["unit"].as_u64() == Some(unit) && u["leading"].as_bool() == Some(true))
        }) {
            return Some(n);
        }
    }
    None
}

fn stack(cmd: &str, n: u64) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args([cmd, &format!("gw{n}")])
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {cmd} gw{n}");
}

/// Three gateways: the index is built on the unit's leader; after a kill
/// -9 of that leader the next one answers the same exact results at once,
/// builds its own graph from the replicated documents, and finds writes
/// made after the change.
#[ignore = "live: needs SPRIG_LIVE_STACK, SPRIG_LIVE_TENANT_ID, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MONGO/_HTTP; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn vector_search_survives_a_leader_change() {
    let gw: BTreeMap<u64, (String, String)> = (1..=3u64)
        .map(|n| {
            (
                n,
                (
                    var(&format!("SPRIG_LIVE_GW{n}_MONGO")),
                    var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
                ),
            )
        })
        .collect();
    let unit: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let all = [1u64, 2, 3];
    let a = leader(&gw, unit, &all).await.expect("a leader");
    println!("unit {unit} led by gw{a}");
    let cl = client(&gw[&a].0).await;
    let db = cl.database("vecmongo_multi");
    db.drop().await.unwrap();
    let c = db.collection::<Document>("items");
    let n = size();
    let mut g = Rng(7);
    let vecs = clustered(&mut g, n);
    load(&c, &vecs).await;
    create_index(&db, "items").await;
    let built = queryable(&c, Duration::from_secs(600)).await;
    println!("built on gw{a} in {built:?}");
    let queries: Vec<Vec<f64>> = (0..30)
        .map(|i| {
            vecs[(i * 7919) % n]
                .iter()
                .map(|x| x + g.range(-0.5, 0.5))
                .collect()
        })
        .collect();
    let mut before = Vec::new();
    let (mut hit, mut total) = (0, 0);
    for q in &queries {
        let ex = hits(&agg(&c, search(q, None, 10, None)).await.unwrap());
        let ap = hits(&agg(&c, search(q, Some(100), 10, None)).await.unwrap());
        total += ex.len();
        hit += overlap(&ex, &ap);
        before.push(ex);
    }
    println!("recall@10 on gw{a}: {:.3}", hit as f64 / total as f64);
    drop(cl);
    // The leader goes.
    stack("kill", a);
    let rest: Vec<u64> = all.iter().copied().filter(|x| *x != a).collect();
    let t = Instant::now();
    let b = loop {
        if let Some(b) = leader(&gw, unit, &rest).await {
            break b;
        }
        if t.elapsed() > Duration::from_secs(120) {
            for n in &rest {
                println!(
                    "gw{n} units: {}",
                    http_get(&gw[n].1, "/admin/v1/engine/units").await
                );
            }
            panic!("no new leader in 120 s");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    println!("gw{b} leads after {:?}", t.elapsed());
    let cl = client(&gw[&b].0).await;
    let c = cl
        .database("vecmongo_multi")
        .collection::<Document>("items");
    // Exact results at once, the same as before.
    let t = Instant::now();
    let ex0 = loop {
        match agg(&c, search(&queries[0], None, 10, None)).await {
            Ok(d) => break hits(&d),
            Err(e) => {
                assert!(
                    t.elapsed() < Duration::from_secs(60),
                    "searches fail on gw{b}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    };
    println!("first search on gw{b} answered after {:?}", t.elapsed());
    assert_eq!(ex0, before[0]);
    // Approximate searches answer during the new leader's build (exactly
    // until its graph is ready), then from its graph.
    let ap = hits(
        &agg(&c, search(&queries[1], Some(100), 10, None))
            .await
            .unwrap(),
    );
    assert_eq!(ap.len(), 10);
    let rebuilt = queryable(&c, Duration::from_secs(600)).await;
    println!("graph on gw{b} queryable {rebuilt:?} after the first listing");
    let (mut hit, mut total) = (0, 0);
    for (q, ex) in queries.iter().zip(&before) {
        let now = hits(&agg(&c, search(q, None, 10, None)).await.unwrap());
        assert_eq!(&now, ex);
        let ap = hits(&agg(&c, search(q, Some(100), 10, None)).await.unwrap());
        total += ex.len();
        hit += overlap(ex, &ap);
    }
    let recall = hit as f64 / total as f64;
    println!("recall@10 on gw{b} after the change: {recall:.3}");
    assert!(recall >= 0.95, "recall@10 {recall}");
    // A write after the change is found.
    let far = vec![500.0; DIMS];
    c.insert_one(doc! {"_id": -1i64, "v": far.clone(), "cat": 0, "n": -1i64})
        .await
        .unwrap();
    let got = hits(&agg(&c, search(&far, Some(20), 1, None)).await.unwrap());
    assert_eq!(got[0].0, -1);
    // The old leader comes back as a follower.
    stack("start", a);
    cl.database("vecmongo_multi").drop().await.unwrap();
}

async fn http_post(addr: &str, path: &str, body: &Value) -> Value {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return Value::Null;
    };
    let b = body.to_string();
    let req = format!(
        "POST {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
        b.len()
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return Value::Null;
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(body).unwrap_or(Value::Null)
}

/// The collection graph directories (`v<object>/c<slot>-...`) node `n`
/// keeps for `unit`.
fn graph_dirs(n: u64, unit: u64) -> std::collections::BTreeSet<String> {
    let root = std::path::PathBuf::from(var("SPRIG_LIVE_STATE"))
        .join(format!("engine-{n}"))
        .join("vidx")
        .join(format!("u{unit}"));
    let mut out = std::collections::BTreeSet::new();
    let Ok(objs) = std::fs::read_dir(&root) else {
        return out;
    };
    for o in objs.flatten() {
        let on = o.file_name().to_string_lossy().into_owned();
        // Collections are engine objects past 0x4D00_0000.
        if on
            .strip_prefix('v')
            .and_then(|x| x.parse::<u32>().ok())
            .is_none_or(|x| x <= 0x4D00_0000)
        {
            continue;
        }
        for c in std::fs::read_dir(o.path()).into_iter().flatten().flatten() {
            out.insert(format!("{on}/{}", c.file_name().to_string_lossy()));
        }
    }
    out
}

/// The graph's slot part of a directory name (`v<object>/c<slot>-`).
fn slot_of(d: &str) -> String {
    d.split_once('-').map_or(d, |(a, _)| a).to_owned()
}

/// Waits until `want` leads `unit`; the time it took.
async fn wait_leader(
    gw: &BTreeMap<u64, (String, String)>,
    unit: u64,
    want: impl Fn(u64) -> bool,
    all: &[u64],
) -> u64 {
    let t = Instant::now();
    loop {
        if let Some(l) = leader(gw, unit, all).await
            && want(l)
        {
            return l;
        }
        assert!(
            t.elapsed() < Duration::from_secs(120),
            "leadership didn't move in 120 s"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Three gateways (ai-review15 L6): the unit's leader builds the graph,
/// hands the unit over (drain), the index is dropped on the new leader,
/// and the first leader leads again within the 300 s a former leader
/// keeps its graphs. No node may keep the graph's directory afterwards,
/// and the first leader lists no index (it read the record again).
#[ignore = "live: needs SPRIG_LIVE_STATE, SPRIG_LIVE_TENANT_ID, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MONGO/_HTTP; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_index_dropped_on_another_leader_leaves_no_graph() {
    let gw: BTreeMap<u64, (String, String)> = (1..=3u64)
        .map(|n| {
            (
                n,
                (
                    var(&format!("SPRIG_LIVE_GW{n}_MONGO")),
                    var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
                ),
            )
        })
        .collect();
    let unit: u64 = var("SPRIG_LIVE_TENANT_ID").parse().unwrap();
    let all = [1u64, 2, 3];
    let a = leader(&gw, unit, &all).await.expect("a leader");
    let before: Vec<_> = all.iter().map(|n| graph_dirs(*n, unit)).collect();
    let cl = client(&gw[&a].0).await;
    let db = cl.database("vecmongo_sweep");
    db.drop().await.unwrap();
    let c = db.collection::<Document>("items");
    let mut g = Rng(11);
    let vecs = clustered(&mut g, 2_000);
    load(&c, &vecs).await;
    create_index(&db, "items").await;
    let built = queryable(&c, Duration::from_secs(600)).await;
    let made: Vec<String> = graph_dirs(a, unit)
        .difference(&before[(a - 1) as usize])
        .cloned()
        .collect();
    println!("graph on gw{a} in {built:?}: {made:?}");
    assert!(!made.is_empty(), "no graph directory on the leader gw{a}");
    drop(cl);
    // gw{a} hands the unit over; the index is dropped on the new leader.
    let t_moved = Instant::now();
    let r = http_post(
        &gw[&a].1,
        "/admin/v1/engine/drain",
        &serde_json::json!({"deadline_seconds": 60, "reason": "vec-mongo L6 test"}),
    )
    .await;
    println!("drain gw{a}: {r}");
    let b = wait_leader(&gw, unit, |l| l != a, &all).await;
    println!("gw{b} leads after {:?}", t_moved.elapsed());
    let cl = client(&gw[&b].0).await;
    let db = cl.database("vecmongo_sweep");
    db.run_command(doc! {"dropSearchIndex": "items", "name": "vx"})
        .await
        .unwrap();
    drop(cl);
    // gw{a} leads again: undrained, and the others drained if its
    // preferred-leader thread doesn't bring the unit back.
    let r = http_post(
        &gw[&a].1,
        "/admin/v1/engine/undrain",
        &serde_json::json!({}),
    )
    .await;
    println!("undrain gw{a}: {r}");
    let others: Vec<u64> = all.iter().copied().filter(|n| *n != a).collect();
    let t = Instant::now();
    let mut drained = Vec::new();
    loop {
        if leader(&gw, unit, &all).await == Some(a) {
            break;
        }
        if t.elapsed() > Duration::from_secs(15) && drained.is_empty() {
            for n in &others {
                let gwn = gw[n].1.clone();
                drained.push(tokio::spawn(async move {
                    http_post(
                        &gwn,
                        "/admin/v1/engine/drain",
                        &serde_json::json!({"deadline_seconds": 60, "reason": "vec-mongo L6 test"}),
                    )
                    .await
                }));
            }
        }
        assert!(
            t.elapsed() < Duration::from_secs(120),
            "gw{a} didn't lead again in 120 s"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let away = t_moved.elapsed();
    println!("gw{a} leads again {away:?} after it handed the unit over");
    assert!(
        away < Duration::from_secs(240),
        "too slow to test the 300 s keep: {away:?}"
    );
    for h in drained {
        let _ = h.await;
    }
    for n in &others {
        let _ = http_post(&gw[n].1, "/admin/v1/engine/undrain", &serde_json::json!({})).await;
    }
    // gw{a} lists no index: it read the collection's record again.
    let cl = client(&gw[&a].0).await;
    let c = cl
        .database("vecmongo_sweep")
        .collection::<Document>("items");
    let t = Instant::now();
    loop {
        match agg(&c, vec![doc! {"$listSearchIndexes": {}}]).await {
            Ok(l) => {
                assert!(l.is_empty(), "gw{a} lists a dropped index: {l:?}");
                break;
            }
            Err(e) => {
                assert!(
                    t.elapsed() < Duration::from_secs(60),
                    "listing fails on gw{a}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    }
    // No node keeps the graph (each node's sweep runs once a minute).
    let slots: Vec<String> = made.iter().map(|d| slot_of(d)).collect();
    let t = Instant::now();
    loop {
        let left: Vec<(u64, String)> = all
            .iter()
            .flat_map(|n| {
                graph_dirs(*n, unit)
                    .into_iter()
                    .filter(|d| slots.contains(&slot_of(d)))
                    .map(move |d| (*n, d))
            })
            .collect();
        if left.is_empty() {
            println!(
                "no node keeps the dropped index's graph {:?} after gw{a} led again",
                t.elapsed()
            );
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(180),
            "graph directories of a dropped index stay: {left:?}"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    cl.database("vecmongo_sweep").drop().await.unwrap();
}

/// A node whose first client is MongoDB serves a collection's vector index
/// with a graph behind it, with no SQL connection ever made (SE937). Before,
/// the apply-time indexes (vector graphs) started with the SQL backend,
/// which nothing had opened on such a node: the index searched exactly
/// ("no graph behind index vx"), unless the MongoDB path opened the SQL
/// backend itself (vec-mongo's stopgap). (Text and `search` indexes on
/// engine collections answer 39662 for now, so only the vector index is
/// checked.) Run it first on a fresh single-gateway stack (`stack.sh
/// purge`, `up 1`, `tenant live`), before any SQL client.
#[ignore = "live: needs SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MONGO on a fresh stack; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mongo_only_node_serves_its_vector_index() {
    let cl = client(&var("SPRIG_LIVE_GW1_MONGO")).await;
    let db = cl.database("vecmongo_first");
    db.drop().await.unwrap();
    let c = db.collection::<Document>("notes");
    let mut g = Rng(7);
    let vecs = clustered(&mut g, 400);
    load(&c, &vecs).await;
    create_index(&db, "notes").await;
    let built = queryable(&c, Duration::from_secs(120)).await;
    let q = vecs[17].clone();
    let approx = hits(&agg(&c, search(&q, Some(100), 10, None)).await.unwrap());
    let exact = hits(&agg(&c, search(&q, None, 10, None)).await.unwrap());
    println!(
        "mongo-only node: vector index queryable after {built:?}, approx {} hits (top {:?}), exact top {:?}",
        approx.len(),
        approx.first(),
        exact.first()
    );
    assert_eq!(approx.len(), 10);
    assert_eq!(approx.first().map(|x| x.0), exact.first().map(|x| x.0));
    db.drop().await.unwrap();
}
