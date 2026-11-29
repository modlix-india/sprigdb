#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use bytes::Bytes;
use sprig_proto_redis::Frame;

use super::super::{EngineDb, Uids, Versions, Waiters};
use crate::layout::Space;
use crate::mem::MemUnit;

fn dbs(unit: &Arc<MemUnit>) -> (Arc<EngineDb<MemUnit>>, Arc<EngineDb<MemUnit>>) {
    let all: Arc<[Space]> = (0..16).map(|d| Space::redis(9, d)).collect();
    let uids = Uids::new(Arc::clone(unit), 9);
    let versions = Versions::new();
    let waiters = Arc::new(Waiters::default());
    let mk = |i: usize| {
        EngineDb::new(
            Arc::clone(unit),
            all[i],
            Arc::clone(&all),
            Arc::clone(&uids),
            Arc::clone(&versions),
            Arc::clone(&waiters),
        )
    };
    (mk(0), mk(1))
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn vec32(x: &[f32]) -> Bytes {
    Bytes::from(x.iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<u8>>())
}

async fn run(d: &EngineDb<MemUnit>, a: Vec<Bytes>) -> Frame {
    d.run_batch(&[&a[..]]).await.pop().unwrap()
}

fn words(s: &str) -> Vec<Bytes> {
    s.split(' ').map(b).collect()
}

/// The keys and score fields of a RESP2 `FT.SEARCH` reply with
/// `RETURN 1 <score>`.
fn keys_scores(f: &Frame) -> (i64, Vec<(String, String)>) {
    let Frame::Array(v) = f else { panic!("{f:?}") };
    let Frame::Integer(total) = v[0] else {
        panic!("{f:?}")
    };
    let mut out = Vec::new();
    let mut i = 1;
    while i < v.len() {
        let Frame::Bulk(k) = &v[i] else {
            panic!("{f:?}")
        };
        let score = match v.get(i + 1) {
            Some(Frame::Array(fs)) if fs.len() >= 2 => match &fs[1] {
                Frame::Bulk(s) => String::from_utf8_lossy(s).into_owned(),
                _ => String::new(),
            },
            _ => String::new(),
        };
        out.push((String::from_utf8_lossy(k).into_owned(), score));
        i += if matches!(v.get(i + 1), Some(Frame::Array(_))) {
            2
        } else {
            1
        };
    }
    (total, out)
}

fn err_text(f: &Frame) -> String {
    match f {
        Frame::Error(e) => String::from_utf8_lossy(e).into_owned(),
        other => panic!("not an error: {other:?}"),
    }
}

async fn seed(d: &EngineDb<MemUnit>) {
    assert_eq!(
        run(
            d,
            words("FT.CREATE i ON HASH PREFIX 1 k: SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 g TAG SEPARATOR | n NUMERIC SORTABLE")
        )
        .await,
        Frame::ok()
    );
    for (k, x, g, n) in [
        ("k:1", 1.0, "x|y", "1"),
        ("k:2", 2.0, "y", "2"),
        ("k:3", 3.0, "z", "3"),
        ("k:4", 4.0, "x", "4"),
        ("k:5", 5.0, "Z", "5"),
    ] {
        let a = vec![
            b("HSET"),
            b(k),
            b("v"),
            vec32(&[x, 0.0]),
            b("g"),
            b(g),
            b("n"),
            b(n),
        ];
        run(d, a).await;
    }
}

fn knn(filter: &str, extra: &[&str]) -> Vec<Bytes> {
    let mut a = vec![
        b("FT.SEARCH"),
        b("i"),
        b(&format!("{filter}=>[KNN 10 @v $q AS s]")),
        b("PARAMS"),
        b("2"),
        b("q"),
        vec32(&[0.0, 0.0]),
    ];
    a.extend(extra.iter().map(|x| b(x)));
    a.extend([b("RETURN"), b("1"), b("s"), b("DIALECT"), b("2")]);
    a
}

#[tokio::test]
async fn knn_with_tag_and_numeric_filters_answers_as_redis() {
    let unit = Arc::new(MemUnit::new());
    let (d, _) = dbs(&unit);
    seed(&d).await;
    let ks = |v: &[(&str, &str)]| -> Vec<(String, String)> {
        v.iter()
            .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
            .collect()
    };
    // As a redis:8-alpine container answers (sprig-gateway tests/data/vector_kvg_redis8.json).
    for (filter, want) in [
        ("(@g:{x})", ks(&[("k:1", "1"), ("k:4", "16")])),
        (
            "(@g:{x|z})",
            ks(&[("k:1", "1"), ("k:3", "9"), ("k:4", "16"), ("k:5", "25")]),
        ),
        (
            "(-@g:{x})",
            ks(&[("k:2", "4"), ("k:3", "9"), ("k:5", "25")]),
        ),
        ("(@g:{x} @n:[2 +inf])", ks(&[("k:4", "16")])),
        (
            "(@g:{y} | @n:[(4 5])",
            ks(&[("k:1", "1"), ("k:2", "4"), ("k:5", "25")]),
        ),
        ("(@n:[-inf (3])", ks(&[("k:1", "1"), ("k:2", "4")])),
        (
            "((@g:{x}|@g:{z}) -@n:[4 4])",
            ks(&[("k:1", "1"), ("k:3", "9"), ("k:5", "25")]),
        ),
        ("(@g:{X})", ks(&[("k:1", "1"), ("k:4", "16")])),
        (
            "*",
            ks(&[
                ("k:1", "1"),
                ("k:2", "4"),
                ("k:3", "9"),
                ("k:4", "16"),
                ("k:5", "25"),
            ]),
        ),
    ] {
        let r = run(&d, knn(filter, &["SORTBY", "s"])).await;
        let (total, got) = keys_scores(&r);
        assert_eq!(got, want, "{filter}");
        assert_eq!(total, i64::try_from(want.len()).unwrap(), "{filter}");
    }
    // KNN 3, then SORTBY another field, then LIMIT.
    let mut a = knn("*", &["SORTBY", "n", "DESC", "LIMIT", "0", "2"]);
    a[2] = b("*=>[KNN 3 @v $q AS s]");
    let (total, got) = keys_scores(&run(&d, a).await);
    assert_eq!(total, 3);
    assert_eq!(got, ks(&[("k:3", "9"), ("k:2", "4")]));
}

#[tokio::test]
async fn indexes_live_in_db_0_and_go_with_flushdb() {
    let unit = Arc::new(MemUnit::new());
    let (d0, d1) = dbs(&unit);
    seed(&d0).await;
    assert_eq!(
        err_text(&run(&d1, words("FT.CREATE j SCHEMA v TAG")).await),
        "Cannot create index on db != 0"
    );
    // A search from another database searches database 0's keys.
    let (total, _) = keys_scores(&run(&d1, knn("*", &[])).await);
    assert_eq!(total, 5);
    assert_eq!(
        run(&d0, words("FT._LIST")).await,
        Frame::Array(vec![Frame::Bulk(b("i"))])
    );
    assert_eq!(
        err_text(&run(&d0, words("FT.CREATE i SCHEMA v TAG")).await),
        "SEARCH_INDEX_EXISTS Index already exists"
    );
    // A flush of another database keeps them; database 0's drops them,
    // as Redis 8 does.
    run(&d1, words("FLUSHDB")).await;
    assert_eq!(
        run(&d0, words("FT._LIST")).await,
        Frame::Array(vec![Frame::Bulk(b("i"))])
    );
    run(&d0, words("FLUSHDB")).await;
    assert_eq!(run(&d0, words("FT._LIST")).await, Frame::Array(Vec::new()));
    assert_eq!(
        err_text(&run(&d0, knn("*", &[])).await),
        "SEARCH_INDEX_NOT_FOUND Index not found: i"
    );
}

#[tokio::test]
async fn writes_expiry_and_bad_documents_are_seen_at_once() {
    let unit = Arc::new(MemUnit::new());
    let (d, _) = dbs(&unit);
    seed(&d).await;
    // A wrong-size vector or a non-number is not a document.
    run(&d, vec![b("HSET"), b("k:6"), b("v"), vec32(&[0.5])]).await;
    run(
        &d,
        vec![
            b("HSET"),
            b("k:7"),
            b("v"),
            vec32(&[0.1, 0.0]),
            b("n"),
            b("nope"),
        ],
    )
    .await;
    // A hash without the vector is a document, not a KNN hit.
    run(&d, words("HSET k:8 g x")).await;
    // Outside the prefix, or not a hash.
    run(&d, vec![b("HSET"), b("other"), b("v"), vec32(&[0.0, 0.0])]).await;
    run(&d, words("SET k:9 str")).await;
    let (total, got) = keys_scores(&run(&d, knn("*", &["SORTBY", "s"])).await);
    assert_eq!(total, 5, "{got:?}");
    let all = run(&d, words("FT.SEARCH i * NOCONTENT LIMIT 0 100")).await;
    let Frame::Array(v) = &all else { panic!() };
    assert_eq!(v[0], Frame::Integer(6), "{all:?}");
    // FT.INFO counts the failures.
    let Frame::Array(info) = run(&d, words("FT.INFO i")).await else {
        panic!()
    };
    let at = |name: &str| {
        let i = info
            .iter()
            .position(|f| *f == Frame::Bulk(b(name)))
            .unwrap();
        info[i + 1].clone()
    };
    assert_eq!(at("num_docs"), Frame::Integer(6));
    assert_eq!(at("hash_indexing_failures"), Frame::Integer(2));
    // An update and a delete are seen by the next search.
    run(&d, vec![b("HSET"), b("k:5"), b("v"), vec32(&[0.0, 0.0])]).await;
    run(&d, words("DEL k:1")).await;
    run(&d, words("PEXPIRE k:2 1")).await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let (_, got) = keys_scores(&run(&d, knn("*", &["SORTBY", "s"])).await);
    let keys: Vec<&str> = got.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, ["k:5", "k:3", "k:4"]);
}

#[tokio::test]
async fn dropindex_dd_deletes_only_documents() {
    let unit = Arc::new(MemUnit::new());
    let (d, d1) = dbs(&unit);
    seed(&d).await;
    run(&d, vec![b("HSET"), b("k:6"), b("v"), vec32(&[0.5])]).await;
    run(&d, words("SET other 1")).await;
    // From database 1, as Redis allows: database 0's documents go.
    assert_eq!(run(&d1, words("FT.DROPINDEX i DD")).await, Frame::ok());
    let Frame::Array(keys) = run(&d, words("KEYS *")).await else {
        panic!()
    };
    let mut keys: Vec<Frame> = keys;
    keys.sort_by_key(|f| format!("{f:?}"));
    assert_eq!(keys, vec![Frame::Bulk(b("k:6")), Frame::Bulk(b("other"))]);
    assert_eq!(
        err_text(&run(&d, words("FT.DROPINDEX i")).await),
        "SEARCH_INDEX_NOT_FOUND Index not found: i"
    );
    assert_eq!(run(&d, words("FT._LIST")).await, Frame::Array(Vec::new()));
}

#[tokio::test]
async fn cosine_ip_float64_and_resp3_shapes() {
    let unit = Arc::new(MemUnit::new());
    let (d, _) = dbs(&unit);
    run(&d, words("FT.CREATE c SCHEMA v VECTOR FLAT 6 TYPE FLOAT32 DIM 3 DISTANCE_METRIC IP w VECTOR FLAT 6 TYPE FLOAT64 DIM 2 DISTANCE_METRIC COSINE")).await;
    let w64 = |x: &[f64]| Bytes::from(x.iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<u8>>());
    run(
        &d,
        vec![
            b("HSET"),
            b("a"),
            b("v"),
            vec32(&[0.3, 0.1, 0.7]),
            b("w"),
            w64(&[1.0, 0.0]),
        ],
    )
    .await;
    run(
        &d,
        vec![
            b("HSET"),
            b("z"),
            b("v"),
            vec32(&[0.0, 0.0, 0.0]),
            b("w"),
            w64(&[0.0, 0.0]),
        ],
    )
    .await;
    let q = vec![
        b("FT.SEARCH"),
        b("c"),
        b("*=>[KNN 5 @v $q AS s]"),
        b("PARAMS"),
        b("2"),
        b("q"),
        vec32(&[0.31, 0.2, 0.5]),
        b("SORTBY"),
        b("s"),
        b("RETURN"),
        b("1"),
        b("s"),
        b("DIALECT"),
        b("2"),
    ];
    let (_, got) = keys_scores(&run(&d, q.clone()).await);
    assert_eq!(got[0], ("a".to_owned(), "0.537000000477".to_owned()));
    assert_eq!(got[1], ("z".to_owned(), "1".to_owned()));
    let q2 = vec![
        b("FT.SEARCH"),
        b("c"),
        b("*=>[KNN 5 @w $q AS s]"),
        b("PARAMS"),
        b("2"),
        b("q"),
        w64(&[1.0, 1.0]),
        b("RETURN"),
        b("1"),
        b("s"),
        b("DIALECT"),
        b("2"),
    ];
    let (_, got) = keys_scores(&run(&d, q2).await);
    // 1 - cos 45 degrees; the zero vector's NaN last.
    assert_eq!(got[0], ("a".to_owned(), "0.292893218813".to_owned()));
    assert_eq!(got[1], ("z".to_owned(), "nan".to_owned()));
    let r3 = d.run_batch_as(&[&q[..]], true).await.pop().unwrap();
    let Frame::Map(m) = r3 else { panic!("{r3:?}") };
    let keys: Vec<Frame> = m.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
        keys,
        [
            "attributes",
            "format",
            "results",
            "total_results",
            "warning"
        ]
        .map(|x| Frame::Bulk(b(x)))
    );
}

#[tokio::test]
async fn ft_commands_in_a_pipeline_run_in_order_and_refuse_inside_multi() {
    let unit = Arc::new(MemUnit::new());
    let (d, _) = dbs(&unit);
    let create = words("FT.CREATE p SCHEMA v VECTOR FLAT 6 TYPE FLOAT32 DIM 1 DISTANCE_METRIC L2");
    let hset = [b("HSET"), b("x"), b("v"), vec32(&[2.0])];
    let search = vec![
        b("FT.SEARCH"),
        b("p"),
        b("*=>[KNN 1 @v $q]"),
        b("PARAMS"),
        b("2"),
        b("q"),
        vec32(&[0.0]),
        b("NOCONTENT"),
        b("DIALECT"),
        b("2"),
    ];
    let r = d.run_batch(&[&create[..], &hset[..], &search[..]]).await;
    assert_eq!(r[0], Frame::ok());
    assert_eq!(
        r[2],
        Frame::Array(vec![Frame::Integer(1), Frame::Bulk(b("x"))])
    );
    // Without NOCONTENT: the score, then the hash's fields.
    let full: Vec<Bytes> = search
        .iter()
        .filter(|a| a.as_ref() != b"NOCONTENT")
        .cloned()
        .collect();
    assert_eq!(
        run(&d, full).await,
        Frame::Array(vec![
            Frame::Integer(1),
            Frame::Bulk(b("x")),
            Frame::Array(vec![
                Frame::Bulk(b("__v_score")),
                Frame::Bulk(b("4")),
                Frame::Bulk(b("v")),
                Frame::Bulk(vec32(&[2.0])),
            ]),
        ])
    );
    let r = d.exec_watched(&[&search[..]], &[], false).await.unwrap();
    assert!(err_text(&r[0]).contains("can't run inside MULTI"), "{r:?}");
}

/// More documents than a candidate list holds before it trims: KNN, SORTBY
/// and LIMIT pages still equal a full sort computed here.
#[tokio::test]
async fn many_documents_rank_as_a_full_sort() {
    let unit = Arc::new(MemUnit::new());
    let (d, _) = dbs(&unit);
    run(&d, words("FT.CREATE m PREFIX 1 m: SCHEMA v VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 n NUMERIC g TAG")).await;
    let n = 3_000usize;
    let point = |i: usize| {
        let x = i as f32;
        [(x * 0.37).sin() * 10.0, (x * 0.11).cos() * 10.0]
    };
    for chunk in (0..n).collect::<Vec<_>>().chunks(500) {
        let cmds: Vec<Vec<Bytes>> = chunk
            .iter()
            .map(|&i| {
                vec![
                    b("HSET"),
                    b(&format!("m:{i:05}")),
                    b("v"),
                    vec32(&point(i)),
                    b("n"),
                    b(&((i * 7919) % 1000).to_string()),
                    b("g"),
                    b(if i % 3 == 0 { "a" } else { "b" }),
                ]
            })
            .collect();
        let refs: Vec<&[Bytes]> = cmds.iter().map(|c| &c[..]).collect();
        d.run_batch(&refs).await;
    }
    // KNN 25 with a filter, by distance.
    let q = [1.5f32, -2.0];
    let mut want: Vec<(f32, String)> = (0..n)
        .filter(|i| i % 3 == 0)
        .map(|i| {
            let p = point(i);
            let d2 = (p[0] - q[0]) * (p[0] - q[0]) + (p[1] - q[1]) * (p[1] - q[1]);
            (d2, format!("m:{i:05}"))
        })
        .collect();
    want.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    let a = vec![
        b("FT.SEARCH"),
        b("m"),
        b("(@g:{a})=>[KNN 25 @v $q AS s]"),
        b("PARAMS"),
        b("2"),
        b("q"),
        vec32(&q),
        b("SORTBY"),
        b("s"),
        b("LIMIT"),
        b("0"),
        b("25"),
        b("NOCONTENT"),
        b("DIALECT"),
        b("2"),
    ];
    let Frame::Array(r) = run(&d, a).await else {
        panic!()
    };
    assert_eq!(r[0], Frame::Integer(25));
    let got: Vec<Frame> = r[1..].to_vec();
    let expect: Vec<Frame> = want
        .iter()
        .take(25)
        .map(|(_, k)| Frame::Bulk(b(k)))
        .collect();
    assert_eq!(got, expect);
    // Filter-only, SORTBY a number descending, a page deep in the result:
    // ties in key order, as a stable sort of all matches gives.
    let mut all: Vec<(usize, String)> = (0..n)
        .filter(|i| i % 3 != 0)
        .map(|i| ((i * 7919) % 1000, format!("m:{i:05}")))
        .collect();
    all.sort_by(|x, y| y.0.cmp(&x.0));
    let a = words("FT.SEARCH m @g:{b} SORTBY n DESC LIMIT 1500 7 NOCONTENT");
    let Frame::Array(r) = run(&d, a).await else {
        panic!()
    };
    assert_eq!(r[0], Frame::Integer(i64::try_from(all.len()).unwrap()));
    let expect: Vec<Frame> = all[1500..1507]
        .iter()
        .map(|(_, k)| Frame::Bulk(b(k)))
        .collect();
    assert_eq!(r[1..].to_vec(), expect);
    // No SORTBY: key order, counted in full.
    let Frame::Array(r) = run(&d, words("FT.SEARCH m * LIMIT 2990 20 NOCONTENT")).await else {
        panic!()
    };
    assert_eq!(r[0], Frame::Integer(3000));
    assert_eq!(r.len(), 11);
    assert_eq!(r[1], Frame::Bulk(b("m:02990")));
}

/// A query nested past the limit is refused, through the command, with
/// the gateway still answering.
#[tokio::test]
async fn deep_and_long_queries_are_refused() {
    let unit = Arc::new(MemUnit::new());
    let (d, _) = dbs(&unit);
    seed(&d).await;
    let deep = format!("{}*{}", "(".repeat(30_000), ")".repeat(30_000));
    let e = err_text(&run(&d, vec![b("FT.SEARCH"), b("i"), b(&deep)]).await);
    assert!(
        e.starts_with("SEARCH_QUERY_BAD Query is nested too deeply"),
        "{e}"
    );
    let long = "-".repeat(1 << 20) + "*";
    let e = err_text(&run(&d, vec![b("FT.SEARCH"), b("i"), b(&long)]).await);
    assert!(e.starts_with("SEARCH_QUERY_BAD Query is too long"), "{e}");
    let ok = format!("{}*{}", "(".repeat(64), ")".repeat(64));
    let r = run(&d, vec![b("FT.SEARCH"), b("i"), b(&ok), b("NOCONTENT")]).await;
    assert!(
        matches!(&r, Frame::Array(v) if v[0] == Frame::Integer(5)),
        "{r:?}"
    );
}
