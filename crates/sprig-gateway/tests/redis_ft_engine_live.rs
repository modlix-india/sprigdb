//! `FT.SEARCH` full-text terms on a database stored on the engine
//! (SE1066), live, against a reference Redis with its query engine: the
//! same hashes and index on both, and for each query the set of matching
//! keys (and the total) must be equal; then, on SprigDB, scores best first
//! with `WITHSCORES`, `SORTBY` beside text terms, and a write found by the
//! next search.
//!
//! ```sh
//! export SPRIG_TEST_FTX_REDIS='redis://acme.app:pw@127.0.0.1:45109'
//! export SPRIG_TEST_FTX_REDIS_REF='redis://127.0.0.1:45904'
//! cargo test -p sprig-gateway --test redis_ft_engine_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::collections::BTreeSet;

use redis::Value;
use redis::aio::MultiplexedConnection;

fn var(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

async fn conn(url: &str) -> MultiplexedConnection {
    redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

async fn run(c: &mut MultiplexedConnection, args: &[&str]) -> redis::RedisResult<Value> {
    let mut cmd = redis::cmd(args[0]);
    for a in &args[1..] {
        cmd.arg(*a);
    }
    cmd.query_async(c).await
}

fn text(v: &Value) -> String {
    match v {
        Value::BulkString(b) => String::from_utf8_lossy(b).into_owned(),
        Value::SimpleString(s) => s.clone(),
        Value::Int(i) => i.to_string(),
        Value::Double(d) => d.to_string(),
        other => format!("{other:?}"),
    }
}

/// (total, keys) of `FT.SEARCH idx q NOCONTENT LIMIT 0 1000`.
async fn keys(c: &mut MultiplexedConnection, q: &str) -> Result<(i64, BTreeSet<String>), String> {
    let v = run(
        c,
        &[
            "FT.SEARCH",
            "ftx_idx",
            q,
            "NOCONTENT",
            "LIMIT",
            "0",
            "1000",
            "DIALECT",
            "2",
        ],
    )
    .await
    .map_err(|e| e.to_string())?;
    let Value::Array(a) = v else {
        return Err(format!("{v:?}"));
    };
    let total = match a.first() {
        Some(Value::Int(n)) => *n,
        other => return Err(format!("{other:?}")),
    };
    Ok((total, a[1..].iter().map(text).collect()))
}

const DOCS: &[(&str, &str, &str, i64)] = &[
    ("ftx:1", "Red running shoes for the road", "acme,sale", 50),
    ("ftx:2", "Blue walking shoe", "zeta", 30),
    ("ftx:3", "He runs the trail every morning", "acme", 10),
    ("ftx:4", "A shoe is a shoe is a shoe", "acme,zeta", 70),
    ("ftx:5", "Coffee and cake", "cafe", 5),
    (
        "ftx:6",
        "Trail runner's guide to mountain running",
        "books",
        25,
    ),
    ("ftx:7", "running shoe", "acme", 40),
    ("ftx:8", "shoe running", "zeta,sale", 45),
    ("ftx:9", "Nothing to see here", "misc", 1),
];

const QUERIES: &[&str] = &[
    "shoe",
    "shoes",
    "running",
    "run",
    "runs",
    "running shoe",
    "running | coffee",
    "shoe -blue",
    "\"running shoe\"",
    "\"shoe running\"",
    "@title:trail",
    "trai*",
    "%shoo%",
    "shoe @tags:{sale}",
    "running @price:[20 45]",
    "the",
    "zebra",
];

#[ignore = "live: needs SPRIG_TEST_FTX_REDIS; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ft_search_text_terms_on_the_engine() {
    let Some(url) = var("SPRIG_TEST_FTX_REDIS") else {
        panic!("live test run without its environment: set SPRIG_TEST_FTX_REDIS");
    };
    let mut failed: Vec<String> = Vec::new();
    let mut ok = |what: &str, cond: bool, detail: String| {
        if cond {
            println!("ok   {what}: {detail}");
        } else {
            println!("FAIL {what}: {detail}");
            failed.push(format!("{what}: {detail}"));
        }
    };
    let mut targets = vec![conn(&url).await];
    if let Some(r) = var("SPRIG_TEST_FTX_REDIS_REF") {
        targets.push(conn(&r).await);
    }
    for c in &mut targets {
        let _ = run(c, &["FT.DROPINDEX", "ftx_idx"]).await;
        for (k, _, _, _) in DOCS {
            let _ = run(c, &["DEL", k]).await;
        }
        for (k, t, tags, p) in DOCS {
            run(
                c,
                &["HSET", k, "title", t, "tags", tags, "price", &p.to_string()],
            )
            .await
            .unwrap();
        }
        run(
            c,
            &[
                "FT.CREATE",
                "ftx_idx",
                "ON",
                "HASH",
                "PREFIX",
                "1",
                "ftx:",
                "SCHEMA",
                "title",
                "TEXT",
                "tags",
                "TAG",
                "price",
                "NUMERIC",
            ],
        )
        .await
        .unwrap();
    }
    // Indexing on the reference is asynchronous: wait for its documents.
    if targets.len() > 1 {
        for _ in 0..50 {
            if keys(&mut targets[1], "*").await.is_ok_and(|(n, _)| n == 9) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    let mut same = 0;
    for q in QUERIES {
        let got = keys(&mut targets[0], q).await;
        if targets.len() > 1 {
            let want = keys(&mut targets[1], q).await;
            let eq = got == want;
            same += usize::from(eq);
            ok(
                &format!("'{q}' = reference"),
                eq,
                format!("sprig {got:?} reference {want:?}"),
            );
        } else {
            ok(&format!("'{q}'"), got.is_ok(), format!("{got:?}"));
        }
    }
    if targets.len() > 1 {
        println!(
            "FT.SEARCH: {same} of {} queries equal to the reference",
            QUERIES.len()
        );
    }
    let c = &mut targets[0];
    // Scores: best first, the denser document above.
    let v = run(
        c,
        &["FT.SEARCH", "ftx_idx", "shoe", "WITHSCORES", "NOCONTENT"],
    )
    .await;
    let order: Vec<String> = match &v {
        Ok(Value::Array(a)) => a[1..].iter().step_by(2).map(text).collect(),
        _ => Vec::new(),
    };
    let scores: Vec<f64> = match &v {
        Ok(Value::Array(a)) => a[2..]
            .iter()
            .step_by(2)
            .map(|x| text(x).parse().unwrap_or(-1.0))
            .collect(),
        _ => Vec::new(),
    };
    ok(
        "WITHSCORES: best first",
        order.first().map(String::as_str) == Some("ftx:4")
            && scores.windows(2).all(|w| w[0] >= w[1]),
        format!("{order:?} {scores:?}"),
    );
    let v = run(
        c,
        &[
            "FT.SEARCH",
            "ftx_idx",
            "shoe",
            "SORTBY",
            "price",
            "ASC",
            "NOCONTENT",
        ],
    )
    .await;
    let order: Vec<String> = match &v {
        Ok(Value::Array(a)) => a[1..].iter().map(text).collect(),
        _ => Vec::new(),
    };
    ok(
        "SORTBY beside text terms",
        order == ["ftx:2", "ftx:7", "ftx:8", "ftx:1", "ftx:4"],
        format!("{order:?}"),
    );
    run(
        c,
        &[
            "HSET",
            "ftx:10",
            "title",
            "zebra stripes",
            "tags",
            "x",
            "price",
            "3",
        ],
    )
    .await
    .unwrap();
    let z = keys(c, "zebra").await;
    ok(
        "a write is found by the next search",
        z.as_ref()
            .is_ok_and(|(n, k)| *n == 1 && k.contains("ftx:10")),
        format!("{z:?}"),
    );
    for c in &mut targets {
        let _ = run(c, &["FT.DROPINDEX", "ftx_idx"]).await;
        for k in DOCS.iter().map(|d| d.0).chain(["ftx:10"]) {
            let _ = run(c, &["DEL", k]).await;
        }
    }
    assert!(failed.is_empty(), "{} failed: {failed:#?}", failed.len());
}
