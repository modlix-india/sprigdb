//! The Vectors API on an engine database: searches served by the node's
//! vector graph and checked against brute force, exact searches that never
//! read the graph, who may call what, the per-call limits, and a leader
//! change on three nodes.
//!
//! - `SPRIG_TEST_KV_HTTP`: the gateway's HTTP listener.
//! - `SPRIG_TEST_REDIS_SPRIG`: a tenant login, read from the URL
//!   (`redis://acme.app:pw@...`); its MySQL port is `SPRIG_LIVE_GW1_MYSQL`.
//! - `SPRIG_TEST_REDIS_SPRIG2`: another tenant's login.
//! - Three nodes: `SPRIG_LIVE_GW2_HTTP`, `SPRIG_LIVE_GW3_HTTP`, the stack
//!   script in `SPRIG_VEC_STACK` (`tools/live/stack.sh`) and its state
//!   directory in `SPRIG_LIVE_STATE`.
//!
//! Uses database `vecapi_e` (dropped at the end) and the users `vecapi_r`
//! and `vecapi_n` (dropped at the end).

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::too_many_lines,
    clippy::unwrap_used,
    clippy::doc_markdown,
    clippy::many_single_char_names
)]

use std::time::{Duration, Instant};

use base64::Engine as _;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value as J, json};
use sprig_vector::Metric;
use sprig_vector::brute::{recall, top_k};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DB: &str = "vecapi_e";
const DIMS: usize = 24;

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|s| !s.is_empty())
}

fn need(name: &str) -> String {
    var(name).unwrap_or_else(|| {
        panic!("live test run without {name}: see tools/live/README.md");
    })
}

fn creds(url: &str) -> String {
    let body = url.trim_start_matches("redis://");
    body.rsplit_once('@').map_or("", |x| x.0).to_owned()
}

fn basic(c: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(c)
    )
}

fn b64(s: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(s)
}

async fn http(addr: &str, auth: &str, method: &str, path: &str, body: Option<&J>) -> (u16, J) {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return (0, J::Null);
    };
    let b = body.map(ToString::to_string).unwrap_or_default();
    let authz = if auth.is_empty() {
        String::new()
    } else {
        format!("Authorization: {}\r\n", basic(auth))
    };
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{authz}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
        b.len()
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return (0, J::Null);
    }
    let mut out = Vec::new();
    if s.read_to_end(&mut out).await.is_err() {
        return (0, J::Null);
    }
    let text = String::from_utf8_lossy(&out).into_owned();
    let status: u16 = text
        .split(' ')
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let (head, rest) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut b = String::new();
        let mut r = rest;
        while let Some((len, more)) = r.split_once("\r\n") {
            let n = usize::from_str_radix(len.trim(), 16).unwrap_or(0);
            if n == 0 {
                break;
            }
            b.push_str(&more[..n]);
            r = &more[n + 2..];
        }
        b
    } else {
        rest.to_owned()
    };
    (
        status,
        serde_json::from_str(&body).unwrap_or(J::String(body)),
    )
}

struct Rng(u64);
impl Rng {
    fn f(&mut self) -> f32 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 11) as f64 / (1u64 << 53) as f64) as f32 * 2.0 - 1.0
    }
    fn vec(&mut self) -> Vec<f32> {
        (0..DIMS).map(|_| self.f()).collect()
    }
}

/// The tenant login's MySQL connection (`user` and `pw` override it).
async fn mysql(user: &str, pw: &str) -> Conn {
    let addr = need("SPRIG_LIVE_GW1_MYSQL");
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(pw))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(opts).await.unwrap()
}

fn hit_ids(v: &J) -> Vec<Vec<u8>> {
    v["hits"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|h| {
                    base64::engine::general_purpose::STANDARD
                        .decode(h["id"].as_str().unwrap_or(""))
                        .unwrap()
                })
                .collect()
        })
        .unwrap_or_default()
}

fn hit_distances(v: &J) -> Vec<f64> {
    v["hits"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|h| h["distance"].as_f64().unwrap_or(f64::NAN))
                .collect()
        })
        .unwrap_or_default()
}

/// Upserts `items` (`(id, vector, group)`) in calls of `per`.
async fn upsert(
    addr: &str,
    auth: &str,
    index: &str,
    items: &[(Vec<u8>, Vec<f32>, u32)],
    per: usize,
) {
    for chunk in items.chunks(per) {
        let body: Vec<J> = chunk
            .iter()
            .map(|(id, v, g)| json!({"id": b64(id), "vector": v, "metadata": json!({"g": g}).to_string()}))
            .collect();
        let (st, v) = http(
            addr,
            auth,
            "POST",
            &format!("/v1/databases/{DB}/vectorIndexes/{index}:upsert"),
            Some(&json!({ "items": body })),
        )
        .await;
        assert_eq!(
            (st, v["upserted"].clone()),
            (200, json!(chunk.len().to_string())),
            "{v}"
        );
    }
}

async fn search(addr: &str, auth: &str, index: &str, body: &J) -> (u16, J) {
    http(
        addr,
        auth,
        "POST",
        &format!("/v1/databases/{DB}/vectorIndexes/{index}:search"),
        Some(body),
    )
    .await
}

/// The plan the SQL planner picks for the API's search statement, as
/// EXPLAIN's `type` column (`index` = the vector index, `ALL` = a scan).
async fn explain_type(c: &mut Conn, hint: &str, q: &[f32]) -> String {
    let text: Vec<String> = q.iter().map(|x| format!("{x:?}")).collect();
    let rows: Vec<mysql_async::Row> = c
        .query(format!(
            "EXPLAIN SELECT id FROM {DB}.emb {hint} ORDER BY VEC_DISTANCE_EUCLIDEAN(v, VEC_FromText('[{}]')) LIMIT 10",
            text.join(",")
        ))
        .await
        .unwrap();
    let r = rows.first().unwrap();
    let t: Option<Option<String>> = r.get("type");
    let k: Option<Option<String>> = r.get("key");
    format!(
        "{} {}",
        t.flatten().unwrap_or_default(),
        k.flatten().unwrap_or_default()
    )
}

#[ignore = "live: needs SPRIG_TEST_KV_HTTP, SPRIG_TEST_REDIS_SPRIG, SPRIG_LIVE_GW1_MYSQL; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graph_search_recall_exact_grants_and_limits() {
    let addr = need("SPRIG_TEST_KV_HTTP");
    let url = need("SPRIG_TEST_REDIS_SPRIG");
    let auth = creds(&url);
    let (user, pw) = auth.split_once(':').unwrap();
    let (tenant, _) = user.split_once('.').unwrap();
    let mut c = mysql(user, pw).await;
    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        "DROP USER IF EXISTS 'vecapi_r'@'%'".to_owned(),
        "DROP USER IF EXISTS 'vecapi_n'@'%'".to_owned(),
    ] {
        c.query_drop(q).await.unwrap();
    }
    let base = format!("/v1/databases/{DB}/vectorIndexes");

    // An index with its graph from the start, and one without.
    let (st, v) = http(&addr, &auth, "POST", &base, Some(&json!({"index": "emb", "dimensions": DIMS, "similarity": "euclidean", "ann_mode": "on"}))).await;
    assert_eq!((st, v["ann_state"].clone()), (200, json!("ready")), "{v}");
    let (st, v) = http(&addr, &auth, "POST", &base, Some(&json!({"index": "flat", "dimensions": DIMS, "similarity": "euclidean", "ann_mode": "off"}))).await;
    assert_eq!(st, 200, "{v}");

    let mut rng = Rng(11);
    let n = 6_000u32;
    let items: Vec<(Vec<u8>, Vec<f32>, u32)> = (0..n)
        .map(|i| (format!("i{i:05}").into_bytes(), rng.vec(), i % 10))
        .collect();
    let t = Instant::now();
    upsert(&addr, &auth, "emb", &items, 1_000).await;
    println!("upsert {n} x {DIMS}: {:?}", t.elapsed());
    upsert(&addr, &auth, "flat", &items, 1_000).await;
    let (st, v) = http(&addr, &auth, "GET", &format!("{base}/emb"), None).await;
    assert_eq!((st, v["rows"].clone()), (200, json!(n.to_string())), "{v}");

    // The planner's choice for the search statement: the graph by default,
    // a scan under the hints exact plans send (and `IGNORE INDEX`).
    let q0 = rng.vec();
    let qtext: Vec<String> = q0.iter().map(|x| format!("{x:?}")).collect();
    for hint in [
        "",
        "IGNORE INDEX (ann)",
        "USE INDEX (PRIMARY)",
        "USE INDEX FOR ORDER BY (PRIMARY)",
        "FORCE INDEX (PRIMARY)",
        "USE INDEX ()",
    ] {
        for sql in [
            format!(
                "SELECT id FROM {DB}.emb {hint} WHERE (TRUE) ORDER BY VEC_DISTANCE_EUCLIDEAN(v, VEC_FromText('[{}]')), id LIMIT 3",
                qtext.join(",")
            ),
            format!(
                "EXPLAIN SELECT id FROM {DB}.emb {hint} ORDER BY VEC_DISTANCE_EUCLIDEAN(v, VEC_FromText('[{}]')) LIMIT 3",
                qtext.join(",")
            ),
        ] {
            let r: Result<Vec<mysql_async::Row>, _> = c.query(&sql).await;
            println!(
                "probe '{hint}' {}: {}",
                if sql.starts_with("EXPLAIN") {
                    "explain"
                } else {
                    "select"
                },
                match r {
                    Ok(rows) => format!("ok, {} rows", rows.len()),
                    Err(e) => format!("ERR {e}"),
                }
            );
        }
    }
    let mut seen = Vec::new();
    for hint in [
        "",
        "USE INDEX FOR ORDER BY (PRIMARY)",
        "IGNORE INDEX (ann)",
        "IGNORE INDEX (other)",
    ] {
        seen.push((hint, explain_type(&mut c, hint, &q0).await));
    }
    println!("EXPLAIN type/key by hint: {seen:?}");
    assert!(seen[0].1.starts_with("index"), "{seen:?}");
    assert!(seen[1].1.starts_with("ALL"), "{seen:?}");
    assert!(seen[2].1.starts_with("ALL"), "{seen:?}");
    assert!(seen[3].1.starts_with("index"), "{seen:?}");

    // Recall against brute force; exact equals brute force.
    let refs: Vec<(&[u8], &[f32])> = items
        .iter()
        .map(|(id, v, _)| (id.as_slice(), v.as_slice()))
        .collect();
    let (mut r_ann, mut r_ann100, mut r_flt) = (0.0, 0.0, 0.0);
    let queries = 40;
    let (mut t_ann, mut t_exact) = (Duration::ZERO, Duration::ZERO);
    for _ in 0..queries {
        let q = rng.vec();
        let want = top_k(Metric::Euclidean, &q, refs.iter().copied(), 10);
        let want_ids: Vec<Vec<u8>> = want.iter().map(|w| w.0.clone()).collect();

        let t = Instant::now();
        let (st, v) = search(
            &addr,
            &auth,
            "emb",
            &json!({"query": q, "k": 10, "exact": true}),
        )
        .await;
        t_exact += t.elapsed();
        assert_eq!((st, v["plan"].clone()), (200, json!("exact")), "{v}");
        assert_eq!(
            hit_ids(&v),
            want_ids,
            "exact search differs from brute force"
        );
        for (d, w) in hit_distances(&v).iter().zip(&want) {
            assert!((d - w.1).abs() < 1e-4, "distance {d} vs {}", w.1);
        }

        let t = Instant::now();
        let (st, v) = search(&addr, &auth, "emb", &json!({"query": q, "k": 10})).await;
        t_ann += t.elapsed();
        assert_eq!((st, v["plan"].clone()), (200, json!("ann")), "{v}");
        r_ann += recall(&want_ids, &hit_ids(&v));
        // Distances are exact even when the list is approximate.
        for (id, d) in hit_ids(&v).iter().zip(hit_distances(&v)) {
            let e = items.iter().find(|x| &x.0 == id).unwrap();
            let x = sprig_vector::brute::distance(Metric::Euclidean, &q, &e.1);
            assert!((d - x).abs() < 1e-4, "ann distance {d} vs exact {x}");
        }

        let (st, v) = search(
            &addr,
            &auth,
            "emb",
            &json!({"query": q, "k": 10, "num_candidates": 100}),
        )
        .await;
        assert_eq!(st, 200, "{v}");
        r_ann100 += recall(&want_ids, &hit_ids(&v));

        // A filter on metadata (10%): pushed down, exact over the group.
        let g: Vec<(&[u8], &[f32])> = items
            .iter()
            .filter(|x| x.2 == 3)
            .map(|(id, v, _)| (id.as_slice(), v.as_slice()))
            .collect();
        let want_g: Vec<Vec<u8>> = top_k(Metric::Euclidean, &q, g, 10)
            .into_iter()
            .map(|w| w.0)
            .collect();
        let (st, v) = search(
            &addr,
            &auth,
            "emb",
            &json!({"query": q, "k": 10, "filter": "{\"g\": 3}"}),
        )
        .await;
        assert_eq!(st, 200, "{v}");
        r_flt += recall(&want_g, &hit_ids(&v));

        // The index without a graph: exact.
        let (st, v) = search(&addr, &auth, "flat", &json!({"query": q, "k": 10})).await;
        assert_eq!((st, v["plan"].clone()), (200, json!("exact")), "{v}");
        assert_eq!(hit_ids(&v), want_ids);
    }
    let q = f64::from(queries);
    println!(
        "recall@10 over {queries} queries ({n} x {DIMS}): ann {:.3}, ann numCandidates 100 {:.3}, filtered (10%) {:.3}; mean latency ann {:?}, exact {:?}",
        r_ann / q,
        r_ann100 / q,
        r_flt / q,
        t_ann / queries,
        t_exact / queries
    );
    assert!(r_ann / q >= 0.95, "recall {}", r_ann / q);
    assert!(r_ann100 / q >= 0.95, "recall {}", r_ann100 / q);
    assert!(r_flt / q >= 0.99, "filtered recall {}", r_flt / q);

    // Deletes leave the graph's answers at once.
    let gone = hit_ids(
        &search(&addr, &auth, "emb", &json!({"query": q0, "k": 3}))
            .await
            .1,
    );
    let (st, v) = http(
        &addr,
        &auth,
        "POST",
        &format!("{base}/emb:delete"),
        Some(&json!({"ids": gone.iter().map(|i| b64(i)).collect::<Vec<_>>()})),
    )
    .await;
    assert_eq!((st, v["deleted"].clone()), (200, json!("3")), "{v}");
    let after = hit_ids(
        &search(&addr, &auth, "emb", &json!({"query": q0, "k": 10}))
            .await
            .1,
    );
    assert!(
        gone.iter().all(|g| !after.contains(g)),
        "deleted ids still found"
    );

    // Limits.
    let big: Vec<J> = (0..10_001)
        .map(|i| json!({"id": b64(format!("x{i}").as_bytes()), "vector": vec![0.5f32; DIMS]}))
        .collect();
    let (st, v) = http(
        &addr,
        &auth,
        "POST",
        &format!("{base}/emb:upsert"),
        Some(&json!({"items": big})),
    )
    .await;
    println!("upsert of 10,001 items: {st} {v}");
    assert_eq!((st, v["code"].clone()), (400, json!(39738)), "{v}");
    let ids: Vec<String> = (0..10_001)
        .map(|i| b64(format!("x{i}").as_bytes()))
        .collect();
    let (st, v) = http(
        &addr,
        &auth,
        "POST",
        &format!("{base}/emb:delete"),
        Some(&json!({"ids": ids})),
    )
    .await;
    assert_eq!((st, v["code"].clone()), (400, json!(39738)), "{v}");
    let (st, v) = http(
        &addr,
        &auth,
        "POST",
        &format!("{base}/emb:upsert"),
        Some(&json!({"items": [{"id": b64(b"short"), "vector": [1.0, 2.0]}]})),
    )
    .await;
    assert_eq!((st, v["code"].clone()), (400, json!(39736)), "{v}");
    let (st, v) = search(&addr, &auth, "emb", &json!({"query": [1.0, 2.0], "k": 3})).await;
    assert_eq!((st, v["code"].clone()), (400, json!(39736)), "{v}");
    let (st, v) = search(&addr, &auth, "emb", &json!({"query": q0, "k": 0})).await;
    assert_eq!((st, v["code"].clone()), (400, json!(39738)), "{v}");
    let (st, v) = search(
        &addr,
        &auth,
        "emb",
        &json!({"query": q0, "k": 10, "num_candidates": 10_001}),
    )
    .await;
    assert_eq!((st, v["code"].clone()), (400, json!(39738)), "{v}");
    let (st, v) = http(
        &addr,
        &auth,
        "POST",
        &base,
        Some(&json!({"index": "huge", "dimensions": 16_384})),
    )
    .await;
    assert_eq!((st, v["code"].clone()), (400, json!(39736)), "{v}");

    // Who may call what: a reader (SELECT only), a user with no grant on
    // the database, another tenant.
    for q in [
        "CREATE USER 'vecapi_r'@'%' IDENTIFIED BY 'Vecapi-r-1'".to_owned(),
        "CREATE USER 'vecapi_n'@'%' IDENTIFIED BY 'Vecapi-n-1'".to_owned(),
        format!("GRANT SELECT ON {DB}.* TO 'vecapi_r'@'%'"),
    ] {
        c.query_drop(q).await.unwrap();
    }
    let reader = format!("{tenant}.vecapi_r:Vecapi-r-1");
    let nobody = format!("{tenant}.vecapi_n:Vecapi-n-1");
    let one = json!({"items": [{"id": b64(b"r1"), "vector": vec![0.1f32; DIMS]}]});
    let mut seen = Vec::new();
    for _ in 0..50 {
        let (st, v) = search(&addr, &reader, "emb", &json!({"query": q0, "k": 3})).await;
        if st == 200 {
            break;
        }
        seen.push(format!("{st} {v}"));
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (st, v) = search(&addr, &reader, "emb", &json!({"query": q0, "k": 3})).await;
    assert_eq!(st, 200, "reader search: {v} (earlier: {seen:?})");
    assert_eq!(hit_ids(&v).len(), 3);
    let (st, v) = http(
        &addr,
        &reader,
        "POST",
        &format!("{base}/emb:upsert"),
        Some(&one),
    )
    .await;
    println!("reader upsert: {st} {v}");
    assert!(st == 403 || st == 400, "reader upsert: {st} {v}");
    let (st, v) = http(
        &addr,
        &reader,
        "POST",
        &format!("{base}/emb:delete"),
        Some(&json!({"ids": [b64(b"i00001")]})),
    )
    .await;
    println!("reader delete: {st} {v}");
    assert!(st == 403 || st == 400, "reader delete: {st} {v}");
    let (st, v) = http(
        &addr,
        &reader,
        "POST",
        &base,
        Some(&json!({"index": "mine", "dimensions": 3})),
    )
    .await;
    println!("reader create: {st} {v}");
    assert_ne!(st, 200, "reader create: {v}");
    let (st, v) = http(&addr, &reader, "DELETE", &format!("{base}/emb"), None).await;
    println!("reader drop: {st} {v}");
    assert_ne!(st, 200, "reader drop: {v}");
    for (what, method, path, body) in [
        ("get", "GET", format!("{base}/emb"), None),
        (
            "search",
            "POST",
            format!("{base}/emb:search"),
            Some(json!({"query": q0, "k": 3})),
        ),
        (
            "upsert",
            "POST",
            format!("{base}/emb:upsert"),
            Some(one.clone()),
        ),
    ] {
        let (st, v) = http(&addr, &nobody, method, &path, body.as_ref()).await;
        println!("no-grant user {what}: {st} {v}");
        assert_ne!(st, 200, "no-grant user {what}: {v}");
        assert!(v.get("hits").is_none(), "{v}");
    }
    if let Some(u2) = var("SPRIG_TEST_REDIS_SPRIG2") {
        let other = creds(&u2);
        // The other tenant with a database of its own (a tenant with none
        // yet is another case: see the board, 29 Nov).
        let mut c2 = {
            let (u, p) = other.split_once(':').unwrap();
            mysql(u, p).await
        };
        c2.query_drop("CREATE DATABASE IF NOT EXISTS vecapi_e2")
            .await
            .unwrap();
        for (what, method, path, body) in [
            ("get", "GET", format!("{base}/emb"), None),
            (
                "search",
                "POST",
                format!("{base}/emb:search"),
                Some(json!({"query": q0, "k": 3})),
            ),
            (
                "delete",
                "POST",
                format!("{base}/emb:delete"),
                Some(json!({"ids": [b64(b"i00001")]})),
            ),
        ] {
            let (st, v) = http(&addr, &other, method, &path, body.as_ref()).await;
            println!("other tenant {what}: {st} {v}");
            assert_eq!(
                (st, v["code"].clone()),
                (404, json!(39735)),
                "other tenant {what}: {v}"
            );
        }
        // Its own index of the same name is its own.
        let (st, v) = http(
            &addr,
            &other,
            "POST",
            &base,
            Some(&json!({"index": "emb", "dimensions": 2})),
        )
        .await;
        assert_eq!(st, 200, "{v}");
        let (st, v) = http(&addr, &other, "GET", &format!("{base}/emb"), None).await;
        assert_eq!(
            (st, v["rows"].clone(), v["dimensions"].clone()),
            (200, json!("0"), json!(2)),
            "{v}"
        );
        let (st, _) = http(&addr, &other, "DELETE", &format!("{base}/emb"), None).await;
        assert_eq!(st, 200);
        for q in [
            format!("DROP DATABASE IF EXISTS {DB}"),
            "DROP DATABASE IF EXISTS vecapi_e2".to_owned(),
        ] {
            c2.query_drop(q).await.unwrap();
        }
        let (st, v) = http(&addr, &auth, "GET", &format!("{base}/emb"), None).await;
        assert_eq!((st, v["dimensions"].clone()), (200, json!(DIMS)), "{v}");
    }

    for q in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        "DROP USER IF EXISTS 'vecapi_r'@'%'".to_owned(),
        "DROP USER IF EXISTS 'vecapi_n'@'%'".to_owned(),
    ] {
        c.query_drop(q).await.unwrap();
    }
}

/// Which node leads `unit`, as `gw` sees it.
async fn leader_seen(gw: &str, unit: u64) -> Option<u64> {
    let (_, v) = http(gw, "", "GET", "/admin/v1/engine/units", None).await;
    v["units"]
        .as_array()?
        .iter()
        .find(|u| u["unit"].as_u64() == Some(unit))
        .and_then(|u| u["leader"].as_u64())
}

/// The tenant's id, from the stack's `tenants` file.
fn tenant_id(name: &str) -> u64 {
    let f = std::fs::read_to_string(format!("{}/tenants", need("SPRIG_LIVE_STATE"))).unwrap();
    f.lines()
        .filter_map(|l| l.split_once(' '))
        .find(|(t, _)| *t == name)
        .and_then(|(_, id)| id.trim().parse().ok())
        .unwrap()
}

fn stack(args: &[&str]) {
    let s = need("SPRIG_VEC_STACK");
    let out = std::process::Command::new("bash")
        .arg(&s)
        .args(args)
        .output()
        .unwrap();
    println!(
        "stack {args:?}: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Retries a search on `gw` until it answers 200 (a new leader may take a
/// moment), at most `wait`.
async fn search_until(gw: &str, auth: &str, body: &J, wait: Duration) -> J {
    let t = Instant::now();
    loop {
        let (st, v) = search(gw, auth, "emb3", body).await;
        if st == 200 {
            return v;
        }
        assert!(
            t.elapsed() < wait,
            "no answer from {gw} in {wait:?}: {st} {v}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[ignore = "live: needs a 3-gateway stack: SPRIG_LIVE_GW2_HTTP, SPRIG_LIVE_GW3_HTTP, SPRIG_VEC_STACK, SPRIG_LIVE_STATE"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_nodes_leader_change() {
    let url = need("SPRIG_TEST_REDIS_SPRIG");
    let auth = creds(&url);
    let (user, pw) = auth.split_once(':').unwrap();
    let (tenant, _) = user.split_once('.').unwrap();
    let gws = [
        need("SPRIG_LIVE_GW1_HTTP"),
        need("SPRIG_LIVE_GW2_HTTP"),
        need("SPRIG_LIVE_GW3_HTTP"),
    ];
    let unit = tenant_id(tenant);
    let mut c = mysql(user, pw).await;
    c.query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await
        .unwrap();
    drop(c);
    let base = format!("/v1/databases/{DB}/vectorIndexes");
    let (st, v) = http(
        &gws[0],
        &auth,
        "POST",
        &base,
        Some(
            &json!({"index": "emb3", "dimensions": DIMS, "similarity": "cosine", "ann_mode": "on"}),
        ),
    )
    .await;
    assert_eq!(st, 200, "{v}");
    let mut rng = Rng(5);
    let before: Vec<(Vec<u8>, Vec<f32>, u32)> = (0..3_000)
        .map(|i| (format!("b{i:05}").into_bytes(), rng.vec(), i % 4))
        .collect();
    upsert(&gws[0], &auth, "emb3", &before, 500).await;

    // Every node answers the same exact list, and its graph's list.
    let q = rng.vec();
    let refs = |all: &[(Vec<u8>, Vec<f32>, u32)]| -> Vec<Vec<u8>> {
        top_k(
            Metric::Cosine,
            &q,
            all.iter().map(|(i, v, _)| (i.as_slice(), v.as_slice())),
            10,
        )
        .into_iter()
        .map(|w| w.0)
        .collect()
    };
    let want = refs(&before);
    for gw in &gws {
        let v = search_until(
            gw,
            &auth,
            &json!({"query": q, "k": 10, "exact": true}),
            Duration::from_secs(30),
        )
        .await;
        assert_eq!(hit_ids(&v), want, "exact on {gw}");
        let v = search_until(
            gw,
            &auth,
            &json!({"query": q, "k": 10}),
            Duration::from_secs(30),
        )
        .await;
        let r = recall(&want, &hit_ids(&v));
        println!("{gw}: plan {}, recall@10 {r:.2}", v["plan"]);
        assert!(r >= 0.8, "recall {r} on {gw}");
    }

    // Stop the unit's leader.
    let mut lead = None;
    for _ in 0..60 {
        lead = leader_seen(&gws[0], unit).await;
        if lead.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let lead = lead.expect("no leader for the tenant's unit") as usize;
    println!("unit {unit}: leader gw{lead}; stopping it");
    stack(&["stop", &format!("gw{lead}")]);
    let t0 = Instant::now();
    let others: Vec<usize> = (1..=3).filter(|n| *n != lead).collect();
    let mut new_lead = None;
    while t0.elapsed() < Duration::from_secs(60) {
        if let Some(l) = leader_seen(&gws[others[0] - 1], unit).await
            && l as usize != lead
        {
            new_lead = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    println!("new leader {new_lead:?} after {:?}", t0.elapsed());
    assert!(new_lead.is_some(), "no new leader in 60 s");

    // Writes and searches go on through the other two.
    let after: Vec<(Vec<u8>, Vec<f32>, u32)> = (0..1_000)
        .map(|i| (format!("a{i:05}").into_bytes(), rng.vec(), i % 4))
        .collect();
    let t = Instant::now();
    loop {
        let body: Vec<J> = after
            .iter()
            .map(|(id, v, _)| json!({"id": b64(id), "vector": v}))
            .collect();
        let (st, v) = http(
            &gws[others[0] - 1],
            &auth,
            "POST",
            &format!("{base}/emb3:upsert"),
            Some(&json!({"items": body})),
        )
        .await;
        if st == 200 {
            assert_eq!(v["upserted"], json!("1000"), "{v}");
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(120),
            "upsert after the leader change: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    println!("upsert after the change answered after {:?}", t.elapsed());
    let mut all = before.clone();
    all.extend(after.iter().cloned());
    // A query near a new item finds it.
    let probe = after[7].1.clone();
    let want_all = top_k(
        Metric::Cosine,
        &probe,
        all.iter().map(|(i, v, _)| (i.as_slice(), v.as_slice())),
        10,
    )
    .into_iter()
    .map(|w| w.0)
    .collect::<Vec<_>>();
    for n in &others {
        let gw = &gws[n - 1];
        let v = search_until(
            gw,
            &auth,
            &json!({"query": probe, "k": 10, "exact": true}),
            Duration::from_secs(60),
        )
        .await;
        assert_eq!(hit_ids(&v), want_all, "exact on gw{n} after the change");
        let v = search_until(
            gw,
            &auth,
            &json!({"query": probe, "k": 10}),
            Duration::from_secs(60),
        )
        .await;
        let ids = hit_ids(&v);
        println!(
            "gw{n} after the change: plan {}, recall@10 {:.2}",
            v["plan"],
            recall(&want_all, &ids)
        );
        assert_eq!(
            ids.first(),
            Some(&after[7].0),
            "gw{n}: the new item isn't first"
        );
    }

    // The old leader comes back and catches up.
    stack(&["start", &format!("gw{lead}")]);
    let v = search_until(
        &gws[lead - 1],
        &auth,
        &json!({"query": probe, "k": 10, "exact": true}),
        Duration::from_secs(120),
    )
    .await;
    assert_eq!(
        hit_ids(&v),
        want_all,
        "exact on the old leader after its return"
    );
    let t = Instant::now();
    loop {
        let v = search_until(
            &gws[lead - 1],
            &auth,
            &json!({"query": probe, "k": 10}),
            Duration::from_secs(60),
        )
        .await;
        if hit_ids(&v).first() == Some(&after[7].0) {
            println!("old leader's graph caught up after {:?}", t.elapsed());
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(60),
            "old leader's graph list: {v}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let (_, v) = http(
        &gws[others[0] - 1],
        &auth,
        "DELETE",
        &format!("{base}/emb3"),
        None,
    )
    .await;
    println!("drop: {v}");
    let mut c = mysql(user, pw).await;
    c.query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await
        .unwrap();
}
