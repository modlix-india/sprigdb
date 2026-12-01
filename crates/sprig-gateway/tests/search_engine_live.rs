//! Search indexes on engine tables through the search service, live
//! (SE1060–SE1062): `sprig_search()` and `Search.Query` over REST read the
//! table's apply-time full-text index, the one `MATCH` reads.
//!
//! - `CREATE SEARCH INDEX` starts no MariaDB-era copy; `SHOW SEARCH
//!   INDEXES` shows the engine index's state on the node;
//! - `sprig_search()` finds the rows `MATCH` finds, with its scores, best
//!   first; field-scoped words, `+`/`-`, prefixes, phrases and fuzzy terms
//!   find what the rows say; options (`limit`, `highlight`), a join with the
//!   table, `EXPLAIN`'s `SEARCH` row, a statement with both `sprig_search()`
//!   and `MATCH`;
//! - a write is found by the next search (and, with a second gateway, by a
//!   search there);
//! - REST: pages through the cursor, a filter on a number field, facets on
//!   a keyword field, a regex refused (39823);
//! - a `TEXT` field on a number column is refused; a dropped index answers
//!   39820.
//!
//! ```sh
//! export SPRIG_TEST_FTX_SQL=127.0.0.1:45107       # a gateway's MariaDB port
//! export SPRIG_TEST_FTX_HTTP=127.0.0.1:45101      # its HTTP port
//! export SPRIG_TEST_FTX_TENANT=acme               # login <tenant>.app
//! export SPRIG_TEST_FTX_PW=sprig-dev-app
//! export SPRIG_TEST_FTX_SQL2=127.0.0.1:45207      # optional: another gateway
//! export SPRIG_TEST_FTX_HTTP2=127.0.0.1:45201
//! cargo test -p sprig-gateway --test search_engine_live -- --ignored --nocapture
//! ```
//!
//! Works in the database `ftx_live`, dropped afterwards.

#![allow(
    clippy::unwrap_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::many_single_char_names,
    clippy::cast_possible_truncation
)]

use std::time::Duration;

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use mysql_async::prelude::Queryable;
use serde_json::{Value, json};

const DB: &str = "ftx_live";

struct Checks {
    failed: Vec<String>,
}

impl Checks {
    fn ok(&mut self, what: &str, cond: bool, detail: impl std::fmt::Display) {
        if cond {
            println!("ok   {what}: {detail}");
        } else {
            println!("FAIL {what}: {detail}");
            self.failed.push(format!("{what}: {detail}"));
        }
    }
}

fn var(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

async fn conn(addr: &str, user: &str, pw: &str) -> mysql_async::Conn {
    let (host, port) = addr.split_once(':').unwrap();
    let opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(pw))
        .prefer_socket(false)
        .ssl_opts(mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true));
    mysql_async::Conn::new(opts).await.unwrap()
}

async fn post(addr: &str, user: &str, pw: &str, path: &str, body: &Value) -> (u16, Value) {
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pw}"))
    );
    let req = hyper::Request::builder()
        .method("POST")
        .uri(path)
        .header("host", addr)
        .header("authorization", auth)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let (mut tx, c) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    tokio::spawn(c);
    let resp = tx.send_request(req).await.unwrap();
    let status = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

/// (id, score) rows of a two-column query.
async fn scored(c: &mut mysql_async::Conn, q: &str) -> Result<Vec<(i64, f64)>, String> {
    c.query::<(i64, f64), _>(q).await.map_err(|e| e.to_string())
}

async fn ids(c: &mut mysql_async::Conn, q: &str) -> Result<Vec<i64>, String> {
    let mut v: Vec<i64> = c.query::<i64, _>(q).await.map_err(|e| e.to_string())?;
    v.sort_unstable();
    Ok(v)
}

fn hit_ids(v: &Value) -> Vec<i64> {
    v["hits"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|h| {
                    let k: Value = serde_json::from_str(h["key"].as_str().unwrap_or("{}")).unwrap();
                    k["id"].as_i64().unwrap_or(-1)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The rows: every name says "shoe"; every third "red running shoe shoe";
/// every fifth has body "trail edition"; brands acme/zeta/hidden.
fn row(i: i64) -> (String, String, &'static str, i64) {
    let name = if i % 3 == 0 {
        format!("red running shoe shoe number {i}")
    } else {
        format!("blue walking shoe number {i}")
    };
    let body = if i % 5 == 0 {
        "trail edition".to_owned()
    } else {
        "plain".to_owned()
    };
    let brand = match i % 4 {
        0 => "hidden",
        2 => "zeta",
        _ => "acme",
    };
    (name, body, brand, i * 5)
}

#[ignore = "live: needs SPRIG_TEST_FTX_SQL and SPRIG_TEST_FTX_HTTP; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_service_on_engine_tables() {
    let (Some(sql), Some(http)) = (var("SPRIG_TEST_FTX_SQL"), var("SPRIG_TEST_FTX_HTTP")) else {
        panic!(
            "live test run without its environment: set SPRIG_TEST_FTX_SQL and SPRIG_TEST_FTX_HTTP"
        );
    };
    let tenant = var("SPRIG_TEST_FTX_TENANT").unwrap_or_else(|| "acme".into());
    let pw = var("SPRIG_TEST_FTX_PW").unwrap_or_else(|| "sprig-dev-app".into());
    let user = format!("{tenant}.app");
    let mut c = conn(&sql, &user, &pw).await;
    let mut ck = Checks { failed: Vec::new() };
    for s in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("USE {DB}"),
        "CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(200), body TEXT, brand VARCHAR(40), price INT)"
            .to_owned(),
    ] {
        c.query_drop(s).await.unwrap();
    }
    let n = 40i64;
    let values: Vec<String> = (1..=n)
        .map(|i| {
            let (name, body, brand, price) = row(i);
            format!("({i}, '{name}', '{body}', '{brand}', {price})")
        })
        .collect();
    c.query_drop(format!("INSERT INTO items VALUES {}", values.join(", ")))
        .await
        .unwrap();
    c.query_drop(
        "CREATE SEARCH INDEX items_text ON items (name TEXT, body TEXT, \
         brand KEYWORD WITH (facet = true, filter = true), price NUMBER WITH (filter = true, facet = true))",
    )
    .await
    .unwrap();
    let show: Vec<mysql_async::Row> = c.query("SHOW SEARCH INDEXES").await.unwrap();
    let states: Vec<String> = show
        .iter()
        .filter_map(|r| r.get::<String, _>("State"))
        .collect();
    ck.ok(
        "SHOW SEARCH INDEXES: the engine index's state",
        !states.is_empty() && states.iter().all(|s| s.contains("on this node")),
        format!("{states:?}"),
    );

    // sprig_search() = MATCH: rows and scores.
    let ss = scored(
        &mut c,
        "SELECT s.id, s.score FROM sprig_search('items_text', 'shoe running', JSON_OBJECT('limit', 100)) AS s \
         ORDER BY s.score DESC, s.id",
    )
    .await;
    let mm = scored(
        &mut c,
        "SELECT id, MATCH (name, body) AGAINST ('shoe running') AS sc FROM items \
         WHERE MATCH (name, body) AGAINST ('shoe running') ORDER BY sc DESC, id",
    )
    .await;
    let same = match (&ss, &mm) {
        (Ok(a), Ok(b)) => {
            let mut a = a.clone();
            let mut b = b.clone();
            a.sort_by_key(|x| x.0);
            b.sort_by_key(|x| x.0);
            a.len() == b.len()
                && a.iter()
                    .zip(&b)
                    .all(|(x, y)| x.0 == y.0 && (x.1 - y.1).abs() < 1e-4)
        }
        _ => false,
    };
    ck.ok(
        "sprig_search() finds MATCH's rows with MATCH's scores",
        same && ss
            .as_ref()
            .is_ok_and(|v| v.len() == usize::try_from(n).unwrap()),
        format!(
            "sprig_search {:?} / MATCH {:?}",
            ss.as_ref().map(|v| v.iter().take(4).collect::<Vec<_>>()),
            mm.as_ref().map(|v| v.iter().take(4).collect::<Vec<_>>())
        ),
    );
    let best_first = ss.as_ref().is_ok_and(|v| {
        v.windows(2).all(|w| w[0].1 >= w[1].1) && v.iter().take(13).all(|x| x.0 % 3 == 0)
    });
    ck.ok(
        "sprig_search(): the running rows first",
        best_first,
        "13 of them",
    );
    let d = ids(
        &mut c,
        "SELECT id FROM sprig_search('items_text', 'shoe') AS s",
    )
    .await;
    ck.ok(
        "sprig_search(): limit 10 by default",
        d.as_ref().is_ok_and(|v| v.len() == 10),
        format!("{d:?}"),
    );

    // The query string's forms, against what the rows say.
    let want = |f: &dyn Fn(i64) -> bool| -> Vec<i64> { (1..=n).filter(|i| f(*i)).collect() };
    for (q, expect) in [
        ("body:trail", want(&|i| i % 5 == 0)),
        ("name:trail", Vec::new()),
        ("+running -edition", want(&|i| i % 3 == 0 && i % 5 != 0)),
        ("runn*", want(&|i| i % 3 == 0)),
        ("\"running shoe\"", want(&|i| i % 3 == 0)),
        ("\"shoe running\"", Vec::new()),
        ("traill~1", want(&|i| i % 5 == 0)),
        ("walking AND trail", want(&|i| i % 3 != 0 && i % 5 == 0)),
    ] {
        let got = ids(
            &mut c,
            &format!(
                "SELECT id FROM sprig_search('items_text', '{}', JSON_OBJECT('limit', 100)) AS s",
                q.replace('\'', "''")
            ),
        )
        .await;
        ck.ok(
            &format!("sprig_search('{q}')"),
            got.as_ref().is_ok_and(|g| *g == expect),
            format!("{got:?} want {expect:?}"),
        );
    }

    // A join with the table; highlights.
    let j = ids(
        &mut c,
        "SELECT p.id FROM sprig_search('items_text', 'running', JSON_OBJECT('limit', 100)) AS s \
         JOIN items p ON p.id = s.id WHERE p.price < 50",
    )
    .await;
    ck.ok(
        "a join with the table",
        j.as_ref().is_ok_and(|v| *v == [3, 6, 9]),
        format!("{j:?}"),
    );
    let hl: Result<Vec<Option<String>>, _> = c
        .query(
            "SELECT s.highlights FROM sprig_search('items_text', 'running', \
             JSON_OBJECT('highlight', JSON_ARRAY('name'), 'limit', 3)) AS s",
        )
        .await;
    ck.ok(
        "highlights",
        hl.as_ref().is_ok_and(|v| {
            v.len() == 3
                && v.iter()
                    .all(|h| h.as_deref().is_some_and(|h| h.contains("running")))
        }),
        format!("{hl:?}"),
    );
    let plan: Result<Vec<mysql_async::Row>, _> = c
        .query("EXPLAIN SELECT s.id FROM sprig_search('items_text', 'shoe') AS s")
        .await;
    let search_row = plan.as_ref().ok().and_then(|p| {
        p.iter()
            .find(|r| r.get::<String, _>("select_type").as_deref() == Some("SEARCH"))
            .map(|r| r.get::<String, _>("key").unwrap_or_default())
    });
    ck.ok(
        "EXPLAIN: a SEARCH row naming the index",
        search_row.as_deref() == Some("items_text"),
        format!("{search_row:?} {:?}", plan.as_ref().err()),
    );
    let both = ids(
        &mut c,
        "SELECT p.id FROM sprig_search('items_text', 'trail', JSON_OBJECT('limit', 100)) AS s \
         JOIN items p ON p.id = s.id WHERE MATCH (p.name, p.body) AGAINST ('edition')",
    )
    .await;
    ck.ok(
        "sprig_search() and MATCH in one statement",
        both.as_ref().is_ok_and(|v| *v == want(&|i| i % 5 == 0)),
        format!("{both:?}"),
    );

    // A write is found by the next search.
    c.query_drop("INSERT INTO items VALUES (1000, 'zebra striped slipper', 'plain', 'acme', 7)")
        .await
        .unwrap();
    let z = ids(
        &mut c,
        "SELECT id FROM sprig_search('items_text', 'zebra', JSON_OBJECT('consistency', 'latest')) AS s",
    )
    .await;
    ck.ok(
        "a write is found by the next search",
        z.as_ref().is_ok_and(|v| *v == [1000]),
        format!("{z:?}"),
    );
    c.query_drop("UPDATE items SET name = 'okapi slipper' WHERE id = 1000")
        .await
        .unwrap();
    let z = ids(
        &mut c,
        "SELECT id FROM sprig_search('items_text', 'zebra') AS s",
    )
    .await;
    let o = ids(
        &mut c,
        "SELECT id FROM sprig_search('items_text', 'okapi') AS s",
    )
    .await;
    ck.ok(
        "an update moves the row",
        z.as_ref().is_ok_and(Vec::is_empty) && o.as_ref().is_ok_and(|v| *v == [1000]),
        format!("zebra {z:?} okapi {o:?}"),
    );
    if let (Some(sql2), Some(http2)) = (var("SPRIG_TEST_FTX_SQL2"), var("SPRIG_TEST_FTX_HTTP2")) {
        c.query_drop("INSERT INTO items VALUES (1001, 'quagga sandal', 'plain', 'zeta', 9)")
            .await
            .unwrap();
        let mut c2 = conn(&sql2, &user, &pw).await;
        c2.query_drop(format!("USE {DB}")).await.unwrap();
        let q = ids(
            &mut c2,
            "SELECT id FROM sprig_search('items_text', 'quagga') AS s",
        )
        .await;
        ck.ok(
            "another gateway's sprig_search() finds the write",
            q.as_ref().is_ok_and(|v| *v == [1001]),
            format!("{q:?}"),
        );
        let (st, v) = post(
            &http2,
            &user,
            &pw,
            &format!("/v1/databases/{DB}/search/items_text:query"),
            &json!({"query_string": "quagga", "consistency": "latest"}),
        )
        .await;
        ck.ok(
            "another gateway's Search.Query finds the write",
            st == 200 && hit_ids(&v) == [1001],
            format!("{st} {v}"),
        );
        c2.disconnect().await.unwrap();
    }

    // REST: pages, a filter, facets.
    let path = format!("/v1/databases/{DB}/search/items_text:query");
    let mut got: Vec<i64> = Vec::new();
    let mut scores: Vec<f64> = Vec::new();
    let mut after = String::new();
    for _ in 0..30 {
        let (st, v) = post(
            &http,
            &user,
            &pw,
            &path,
            &json!({"query_string": "shoe", "limit": 7, "after": after}),
        )
        .await;
        if st != 200 {
            ck.ok("Search.Query pages", false, format!("{st} {v}"));
            break;
        }
        got.extend(hit_ids(&v));
        scores.extend(
            v["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["score"].as_f64().unwrap_or(0.0)),
        );
        after = v["after"].as_str().unwrap_or("").to_owned();
        if after.is_empty() {
            break;
        }
    }
    let mut sorted = got.clone();
    sorted.sort_unstable();
    ck.ok(
        "Search.Query pages: every match once, best first",
        sorted == (1..=n).collect::<Vec<_>>() && scores.windows(2).all(|w| w[0] >= w[1]),
        format!("{} hits", got.len()),
    );
    let (st, v) = post(
        &http,
        &user,
        &pw,
        &path,
        &json!({"query": r#"{"text": {"query": "running", "path": "name"}}"#,
                "filter": r#"{"range": {"path": "price", "lte": 60}}"#,
                "facets": r#"{"brands": {"type": "string", "path": "brand", "numBuckets": 5}}"#,
                "highlight": ["name"], "include_row": true, "limit": 50}),
    )
    .await;
    let mut f = hit_ids(&v);
    f.sort_unstable();
    ck.ok(
        "Search.Query: a filter",
        st == 200 && f == [3, 6, 9, 12],
        format!("{st} {f:?}"),
    );
    let facets: Value =
        serde_json::from_str(v["facets"].as_str().unwrap_or("{}")).unwrap_or(Value::Null);
    ck.ok(
        "Search.Query: facets",
        facets["brands"]["buckets"] == json!([{"_id": "acme", "count": 2}, {"_id": "hidden", "count": 1}, {"_id": "zeta", "count": 1}]),
        facets.to_string(),
    );
    let row0 = v["hits"][0]["row"].as_str().unwrap_or("");
    ck.ok("Search.Query: rows", row0.contains("running"), row0);
    let (st, v) = post(
        &http,
        &user,
        &pw,
        &path,
        &json!({"query": r#"{"regex": {"query": "sh.*", "path": "name"}}"#}),
    )
    .await;
    ck.ok(
        "Search.Query: a regex is refused (39823)",
        st >= 400 && v.to_string().contains("39823"),
        format!("{st} {v}"),
    );

    // A TEXT field on a number column is refused when created.
    let e = c
        .query_drop("CREATE SEARCH INDEX by_price ON items (price TEXT)")
        .await;
    ck.ok(
        "a TEXT field on a number column is refused",
        e.as_ref()
            .is_err_and(|e| e.to_string().contains("can't be a text field")),
        format!("{e:?}"),
    );
    c.query_drop("DROP SEARCH INDEX items_text ON items")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let e = ids(
        &mut c,
        "SELECT id FROM sprig_search('items_text', 'shoe') AS s",
    )
    .await;
    ck.ok(
        "a dropped index: 39820",
        e.as_ref().is_err_and(|e| e.contains("39820")),
        format!("{e:?}"),
    );
    c.query_drop(format!("DROP DATABASE {DB}")).await.unwrap();
    c.disconnect().await.unwrap();
    assert!(
        ck.failed.is_empty(),
        "{} failed: {:#?}",
        ck.failed.len(),
        ck.failed
    );
}
