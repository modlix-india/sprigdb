//! `$vectorSearch`, `$listSearchIndexes` and the search index commands
//! on the engine document store: exact searches against brute force, the
//! approximate path through a host's candidates (re-ranked, filtered,
//! grown, finished exactly), row-level security, transactions, and the
//! commands' answers.

#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::doc_markdown,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::many_single_char_names,
    clippy::float_cmp
)]

#[path = "docstore_common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bson::{Bson, Document, doc};
use common::{Bed, TENANT, ids};
use sprig_doc::docstore::Name;
use sprig_doc::docstore::guard::{self, CollPolicies, Filter, RowGuard};
use sprig_doc::docstore::vector::{GraphSpec, GraphState, VectorHost, last_search};
use sprig_doc::filter::parse;
use sprig_engine::txn::CommitPath;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
    fn vec(&mut self, n: usize) -> Vec<f64> {
        (0..n).map(|_| self.next() * 2.0 - 1.0).collect()
    }
}

fn first(r: &Document) -> Vec<Document> {
    r.get_document("cursor")
        .unwrap_or_else(|_| panic!("{r}"))
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|x| x.as_document().unwrap().clone())
        .collect()
}

fn code(r: &Document) -> i32 {
    r.get_i32("code")
        .unwrap_or_else(|_| panic!("not an error: {r}"))
}

const DIMS: usize = 8;

/// 400 documents `{_id, v, w, cat, n, owner}`: `v` and `w` 8-d vectors,
/// `cat` one of four, `n` the id, `owner` a or b; plus a few without
/// (or with a bad) vector.
async fn seed(b: &Bed) -> Vec<(i32, Vec<f64>, Vec<f64>, String)> {
    let mut g = Rng(5);
    let mut rows = Vec::new();
    let mut docs = Vec::new();
    for i in 0..400 {
        let v = g.vec(DIMS);
        let w = g.vec(DIMS);
        let cat = ["a", "b", "c", "d"][i % 4].to_owned();
        docs.push(
            doc! {"_id": i as i32, "v": v.clone(), "w": w.clone(), "cat": &cat, "n": i as i32,
            "owner": if i % 3 == 0 { "a" } else { "b" }},
        );
        rows.push((i as i32, v, w, cat));
    }
    docs.push(doc! {"_id": 1000, "cat": "a"});
    docs.push(doc! {"_id": 1001, "v": [1, 2, 3], "cat": "a"});
    docs.push(doc! {"_id": 1002, "v": "nope", "cat": "a"});
    for chunk in docs.chunks(100) {
        let r = b
            .run("d", doc! {"insert": "c", "documents": chunk.to_vec()})
            .await;
        assert_eq!(
            r.get_i32("ok")
                .ok()
                .or(r.get_f64("ok").ok().map(|f| f as i32)),
            Some(1),
            "{r}"
        );
    }
    rows
}

async fn create(b: &Bed, name: &str, def: Document) -> Document {
    b.run(
        "d",
        doc! {"createSearchIndexes": "c", "indexes": [{"name": name, "type": "vectorSearch", "definition": def}]},
    )
    .await
}

fn std_def() -> Document {
    doc! {"fields": [
        {"type": "vector", "path": "v", "numDimensions": DIMS as i32, "similarity": "euclidean"},
        {"type": "vector", "path": "w", "numDimensions": DIMS as i32, "similarity": "cosine"},
        {"type": "filter", "path": "cat"},
        {"type": "filter", "path": "n"},
    ]}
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

fn cosine_d(a: &[f64], b: &[f64]) -> f64 {
    let (mut dot, mut na, mut nb) = (0.0, 0.0, 0.0);
    for (x, y) in a.iter().zip(b) {
        let (x, y) = (f64::from(*x as f32), f64::from(*y as f32));
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    1.0 - dot / (na * nb).sqrt()
}

/// Brute force: the `k` ids nearest `q`, among rows `keep` passes.
fn brute(
    rows: &[(i32, Vec<f64>, Vec<f64>, String)],
    q: &[f64],
    k: usize,
    cos: bool,
    keep: impl Fn(&(i32, Vec<f64>, Vec<f64>, String)) -> bool,
) -> Vec<(i32, f64)> {
    let mut d: Vec<(f64, i32)> = rows
        .iter()
        .filter(|r| keep(r))
        .map(|r| {
            let dist = if cos {
                cosine_d(&r.2, q)
            } else {
                euclid(&r.1, q)
            };
            (dist, r.0)
        })
        .collect();
    d.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    d.truncate(k);
    d.into_iter().map(|(x, i)| (i, x)).collect()
}

fn stage(path: &str, q: &[f64], k: i32, exact: bool, filter: Option<Document>) -> Document {
    let mut s = doc! {"index": "vx", "path": path, "queryVector": q.to_vec(), "limit": k};
    if exact {
        s.insert("exact", true);
    } else {
        s.insert("numCandidates", k * 10);
    }
    if let Some(f) = filter {
        s.insert("filter", f);
    }
    doc! {"$vectorSearch": s}
}

async fn search(b: &Bed, st: Document) -> Vec<(i32, f64)> {
    let r = b
        .run(
            "d",
            doc! {"aggregate": "c", "pipeline": [st, {"$project": {"_id": 1, "s": {"$meta": "vectorSearchScore"}}}], "cursor": {}},
        )
        .await;
    first(&r)
        .iter()
        .map(|d| (d.get_i32("_id").unwrap(), d.get_f64("s").unwrap()))
        .collect()
}

#[tokio::test]
async fn exact_searches_equal_brute_force() {
    let b = Bed::mem();
    let rows = seed(&b).await;
    let r = create(&b, "vx", std_def()).await;
    assert_eq!(r.get_array("indexesCreated").unwrap().len(), 1, "{r}");
    let mut g = Rng(99);
    for t in 0..20 {
        let q = g.vec(DIMS);
        let k = 1 + (t % 12);
        // Euclidean on v.
        let got = search(&b, stage("v", &q, k as i32, true, None)).await;
        let want = brute(&rows, &q, k, false, |_| true);
        assert_eq!(
            got.iter().map(|x| x.0).collect::<Vec<_>>(),
            want.iter().map(|x| x.0).collect::<Vec<_>>()
        );
        for ((_, s), (_, d)) in got.iter().zip(&want) {
            assert!((s - 1.0 / (1.0 + d)).abs() < 1e-9, "{s} vs {d}");
        }
        // Cosine on w, with a filter.
        let f = doc! {"$or": [{"cat": "a"}, {"n": {"$gte": 350}}]};
        let got = search(&b, stage("w", &q, k as i32, true, Some(f))).await;
        let want = brute(&rows, &q, k, true, |r| r.3 == "a" || r.0 >= 350);
        assert_eq!(
            got.iter().map(|x| x.0).collect::<Vec<_>>(),
            want.iter().map(|x| x.0).collect::<Vec<_>>()
        );
        for ((_, s), (_, d)) in got.iter().zip(&want) {
            assert!((s - (1.0 - d / 2.0)).abs() < 1e-9, "{s} vs {d}");
        }
    }
    // Without a host every search is exact, numCandidates or not.
    let q = g.vec(DIMS);
    let got = search(&b, stage("v", &q, 5, false, None)).await;
    assert!(!last_search().approximate);
    assert_eq!(
        got.iter().map(|x| x.0).collect::<Vec<_>>(),
        brute(&rows, &q, 5, false, |_| true)
            .iter()
            .map(|x| x.0)
            .collect::<Vec<_>>()
    );
    // Scores never leak as fields; later stages see the hits in order.
    let r = b
        .run(
            "d",
            doc! {"aggregate": "c", "pipeline": [stage("v", &q, 5, true, None),
            {"$sort": {"score": {"$meta": "vectorSearchScore"}}}, {"$limit": 2}], "cursor": {}},
        )
        .await;
    let docs = first(&r);
    assert_eq!(docs.len(), 2);
    assert_eq!(docs[0].get_i32("_id").unwrap(), got[0].0);
    for d in &docs {
        assert!(d.keys().all(|k| !k.starts_with("__sprig")), "{d}");
    }
}

#[tokio::test]
async fn stage_rules_and_errors() {
    let b = Bed::mem();
    seed(&b).await;
    create(&b, "vx", std_def()).await;
    b.run("d", doc! {"insert": "o", "documents": [{"_id": 1}]})
        .await;
    let q = vec![0.1; DIMS];
    let agg = |coll: &str, p: Vec<Document>| doc! {"aggregate": coll, "pipeline": p, "cursor": {}};
    // First stage only.
    let r = b
        .run(
            "d",
            agg(
                "c",
                vec![doc! {"$match": {}}, stage("v", &q, 3, true, None)],
            ),
        )
        .await;
    assert_eq!(code(&r), 40602, "{r}");
    let r = b
        .run(
            "d",
            agg(
                "c",
                vec![doc! {"$match": {}}, doc! {"$listSearchIndexes": {}}],
            ),
        )
        .await;
    assert_eq!(code(&r), 40602, "{r}");
    // Not inside $lookup or $facet.
    let r = b
        .run(
            "d",
            agg(
                "o",
                vec![doc! {"$lookup": {"from": "c", "pipeline": [stage("v", &q, 3, true, None)], "as": "j"}}],
            ),
        )
        .await;
    assert_eq!(code(&r), 51047, "{r}");
    let r = b
        .run(
            "d",
            agg(
                "c",
                vec![doc! {"$facet": {"a": [stage("v", &q, 3, true, None)]}}],
            ),
        )
        .await;
    assert_eq!(code(&r), 40600, "{r}");
    // Allowed inside $unionWith, and its results may go to a $lookup.
    let r = b
        .run(
            "d",
            agg(
                "o",
                vec![
                    doc! {"$unionWith": {"coll": "c", "pipeline": [stage("v", &q, 3, true, None)]}},
                    doc! {"$lookup": {"from": "o", "localField": "_id", "foreignField": "_id", "as": "j"}},
                ],
            ),
        )
        .await;
    assert_eq!(first(&r).len(), 4, "{r}");
    // Errors.
    let r = b
        .run(
            "d",
            agg(
                "c",
                vec![stage("v", &q, 3, true, Some(doc! {"owner": "a"}))],
            ),
        )
        .await;
    assert_eq!(code(&r), 39739, "{r}");
    let r = b
        .run(
            "d",
            agg(
                "c",
                vec![stage("v", &q, 3, true, Some(doc! {"cat": {"$regex": "a"}}))],
            ),
        )
        .await;
    assert_eq!(code(&r), 2, "{r}");
    let r = b
        .run("d", agg("c", vec![stage("v", &[0.1; 4], 3, true, None)]))
        .await;
    assert_eq!(code(&r), 39736, "{r}");
    let r = b
        .run("d", agg("c", vec![stage("cat", &q, 3, true, None)]))
        .await;
    assert_eq!(code(&r), 2, "{r}");
    let r = b
        .run("d", agg("c", vec![doc! {"$vectorSearch": {"index": "vx", "path": "v", "queryVector": q.clone(), "limit": 30, "numCandidates": 20}}]))
        .await;
    assert_eq!(code(&r), 39738, "{r}");
    // An index that doesn't exist finds nothing, as in Atlas; so does a
    // missing collection.
    let r = b
        .run("d", agg("c", vec![doc! {"$vectorSearch": {"index": "nope", "path": "v", "queryVector": q.clone(), "limit": 3, "exact": true}}]))
        .await;
    assert!(first(&r).is_empty(), "{r}");
    let r = b
        .run("d", agg("missing", vec![stage("v", &q, 3, true, None)]))
        .await;
    assert!(first(&r).is_empty(), "{r}");
    // A zero query under dotProduct has no direction.
    create(
        &b,
        "dp",
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": DIMS as i32, "similarity": "dotProduct"}]},
    )
    .await;
    let r = b
        .run("d", agg("c", vec![doc! {"$vectorSearch": {"index": "dp", "path": "v", "queryVector": vec![0.0; DIMS], "limit": 3, "exact": true}}]))
        .await;
    assert_eq!(code(&r), 39737, "{r}");
}

#[tokio::test]
async fn index_commands_answer_as_atlas() {
    let b = Bed::mem();
    seed(&b).await;
    // A missing collection.
    let r = b
        .run(
            "d",
            doc! {"createSearchIndexes": "none", "indexes": [{"name": "vx", "type": "vectorSearch", "definition": std_def()}]},
        )
        .await;
    assert_eq!(code(&r), 26, "{r}");
    // Full-text search indexes aren't served on the engine yet.
    let r = b
        .run(
            "d",
            doc! {"createSearchIndexes": "c", "indexes": [{"name": "t", "definition": {"mappings": {"dynamic": true}}}]},
        )
        .await;
    assert_eq!(code(&r), 39662, "{r}");
    let r = create(&b, "vx", std_def()).await;
    let made = r.get_array("indexesCreated").unwrap()[0]
        .as_document()
        .unwrap()
        .clone();
    let id = made.get_str("id").unwrap().to_owned();
    assert_eq!(made.get_str("name").unwrap(), "vx");
    // The same definition again: the same index.
    let r = create(&b, "vx", std_def()).await;
    let again = r.get_array("indexesCreated").unwrap()[0]
        .as_document()
        .unwrap()
        .clone();
    assert_eq!(again.get_str("id").unwrap(), id);
    // Another definition under the name.
    let r = create(
        &b,
        "vx",
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 4, "similarity": "cosine"}]},
    )
    .await;
    assert_eq!(code(&r), 68, "{r}");
    // A bad definition.
    let r = create(
        &b,
        "bad",
        doc! {"fields": [{"type": "vector", "path": "v"}]},
    )
    .await;
    assert_eq!(code(&r), 2, "{r}");
    // The default name, and the cap of four.
    let r = b
        .run(
            "d",
            doc! {"createSearchIndexes": "c", "indexes": [{"type": "vectorSearch", "definition": std_def()}]},
        )
        .await;
    assert_eq!(
        r.get_array("indexesCreated").unwrap()[0]
            .as_document()
            .unwrap()
            .get_str("name")
            .unwrap(),
        "default"
    );
    create(&b, "x3", std_def()).await;
    create(&b, "x4", std_def()).await;
    let r = create(&b, "x5", std_def()).await;
    assert_eq!(code(&r), 39740, "{r}");
    // $listSearchIndexes: every index, by name, by id.
    let list = |p: Document| doc! {"aggregate": "c", "pipeline": [{"$listSearchIndexes": p}], "cursor": {}};
    let all = first(&b.run("d", list(doc! {})).await);
    assert_eq!(all.len(), 4);
    let one = first(&b.run("d", list(doc! {"name": "vx"})).await);
    assert_eq!(one.len(), 1);
    let one = &one[0];
    assert_eq!(one.get_str("id").unwrap(), id);
    assert_eq!(one.get_str("type").unwrap(), "vectorSearch");
    assert_eq!(one.get_str("status").unwrap(), "READY");
    assert!(one.get_bool("queryable").unwrap());
    assert_eq!(one.get_document("latestDefinition").unwrap(), &std_def());
    assert_eq!(first(&b.run("d", list(doc! {"id": &id})).await).len(), 1);
    // updateSearchIndex: a new definition, the same id.
    let narrow = doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": DIMS as i32, "similarity": "cosine"}]};
    let r = b
        .run(
            "d",
            doc! {"updateSearchIndex": "c", "name": "vx", "definition": narrow.clone()},
        )
        .await;
    assert_eq!(r.get_f64("ok"), Ok(1.0), "{r}");
    let one = first(&b.run("d", list(doc! {"name": "vx"})).await);
    assert_eq!(one[0].get_str("id").unwrap(), id);
    assert_eq!(one[0].get_document("latestDefinition").unwrap(), &narrow);
    let r = b
        .run(
            "d",
            doc! {"updateSearchIndex": "c", "name": "nope", "definition": narrow.clone()},
        )
        .await;
    assert_eq!(code(&r), 27, "{r}");
    // dropSearchIndex by name or id; a missing index is no error.
    let r = b.run("d", doc! {"dropSearchIndex": "c", "id": &id}).await;
    assert_eq!(r.get_f64("ok"), Ok(1.0), "{r}");
    let r = b
        .run("d", doc! {"dropSearchIndex": "c", "name": "nope"})
        .await;
    assert_eq!(r.get_f64("ok"), Ok(1.0), "{r}");
    assert_eq!(first(&b.run("d", list(doc! {})).await).len(), 3);
    // Not on views; not in transactions.
    b.run(
        "d",
        doc! {"create": "vw", "viewOn": "c", "pipeline": [{"$match": {}}]},
    )
    .await;
    let r = b
        .run(
            "d",
            doc! {"createSearchIndexes": "vw", "indexes": [{"name": "vx", "type": "vectorSearch", "definition": std_def()}]},
        )
        .await;
    assert_eq!(code(&r), 166, "{r}");
    // Dropping the collection drops its search indexes.
    b.run("d", doc! {"drop": "c"}).await;
    b.run("d", doc! {"insert": "c", "documents": [{"_id": 1}]})
        .await;
    assert!(first(&b.run("d", list(doc! {})).await).is_empty());
    // Renaming keeps them.
    create(&b, "vx", std_def()).await;
    let r = b
        .run("admin", doc! {"renameCollection": "d.c", "to": "d.c2"})
        .await;
    assert_eq!(r.get_f64("ok"), Ok(1.0), "{r}");
    let r = b
        .run(
            "d",
            doc! {"aggregate": "c2", "pipeline": [{"$listSearchIndexes": {}}], "cursor": {}},
        )
        .await;
    assert_eq!(first(&r).len(), 1, "{r}");
}

#[tokio::test]
async fn definitions_survive_a_restart() {
    let d = common::dir("vector-restart");
    {
        let b = Bed::on(common::rocks_store(&d));
        b.run("d", doc! {"insert": "c", "documents": [{"_id": 1, "v": [1.0, 0.0]}, {"_id": 2, "v": [0.0, 1.0]}]})
            .await;
        let r = b
            .run(
                "d",
                doc! {"createSearchIndexes": "c", "indexes": [{"name": "vx", "type": "vectorSearch", "definition":
                {"fields": [{"type": "vector", "path": "v", "numDimensions": 2, "similarity": "cosine"}]}}]},
            )
            .await;
        assert!(r.get_array("indexesCreated").is_ok(), "{r}");
    }
    let b = Bed::on(common::rocks_store(&d));
    let r = b
        .run(
            "d",
            doc! {"aggregate": "c", "pipeline": [{"$vectorSearch": {"index": "vx", "path": "v", "queryVector": [1.0, 0.1], "limit": 1, "exact": true}}], "cursor": {}},
        )
        .await;
    assert_eq!(ids(&first(&r)), [1], "{r}");
    drop(b);
    let _ = std::fs::remove_dir_all(&d);
}

/// A host whose "graph" is a list of vectors the test keeps in step: the
/// nearest `want` keys, optionally only every `stride`-th one (a graph
/// with poor recall), and the retain calls it saw.
#[derive(Debug, Default)]
struct FakeHost {
    vecs: Mutex<HashMap<Vec<u8>, Vec<f64>>>,
    stride: Mutex<usize>,
    building: Mutex<bool>,
    retained: Mutex<Vec<(u32, Vec<u32>)>>,
    asked: Mutex<Vec<usize>>,
}

impl VectorHost for FakeHost {
    fn candidates(
        &self,
        _tenant: u64,
        _object: u32,
        g: &GraphSpec,
        q: &[f32],
        want: usize,
        _ef: usize,
    ) -> Option<Vec<Vec<u8>>> {
        if *self.building.lock().unwrap() {
            return None;
        }
        self.asked.lock().unwrap().push(want);
        let q: Vec<f64> = q.iter().map(|x| f64::from(*x)).collect();
        let stride = (*self.stride.lock().unwrap()).max(1);
        let mut d: Vec<(f64, Vec<u8>)> = self
            .vecs
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| {
                (
                    if g.cosine {
                        cosine_d(v, &q)
                    } else {
                        euclid(v, &q)
                    },
                    k.clone(),
                )
            })
            .collect();
        d.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        Some(
            d.into_iter()
                .step_by(stride)
                .take(want)
                .map(|x| x.1)
                .collect(),
        )
    }

    fn state(&self, _tenant: u64, _object: u32, _g: &GraphSpec) -> GraphState {
        if *self.building.lock().unwrap() {
            GraphState::Building
        } else {
            GraphState::Ready
        }
    }

    fn retain(&self, _tenant: u64, object: u32, keep: &[GraphSpec]) {
        self.retained
            .lock()
            .unwrap()
            .push((object, keep.iter().map(|g| g.slot).collect()));
    }
}

fn host_for(rows: &[(i32, Vec<f64>, Vec<f64>, String)], cos: bool) -> Arc<FakeHost> {
    let h = Arc::new(FakeHost::default());
    let mut m = h.vecs.lock().unwrap();
    for r in rows {
        m.insert(
            sprig_doc::keyenc::key(&Bson::Int32(r.0)),
            if cos { r.2.clone() } else { r.1.clone() },
        );
    }
    drop(m);
    h
}

#[tokio::test]
async fn approximate_searches_rerank_grow_and_finish_exactly() {
    let b = Bed::mem();
    let rows = seed(&b).await;
    let h = host_for(&rows, false);
    b.store
        .set_vector_host(Arc::clone(&h) as Arc<dyn VectorHost>);
    create(&b, "vx", std_def()).await;
    // The host was told the index's two graphs.
    let r = h.retained.lock().unwrap().clone();
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].1, [16, 17]);
    let mut g = Rng(3);
    // A good graph: the same answer as exact, from the candidates.
    for _ in 0..10 {
        let q = g.vec(DIMS);
        let ap = search(&b, stage("v", &q, 10, false, None)).await;
        let note = last_search();
        assert!(note.approximate);
        assert_eq!(note.candidates, 100);
        let ex = search(&b, stage("v", &q, 10, true, None)).await;
        assert_eq!(ap, ex);
    }
    // A graph with poor recall: still exact distances and scores for what
    // it finds, never a wrong one.
    *h.stride.lock().unwrap() = 3;
    let q = g.vec(DIMS);
    let ap = search(&b, stage("v", &q, 10, false, None)).await;
    let all: HashMap<i32, f64> = brute(&rows, &q, 400, false, |_| true).into_iter().collect();
    for (id, s) in &ap {
        assert!((s - 1.0 / (1.0 + all[id])).abs() < 1e-9);
    }
    *h.stride.lock().unwrap() = 1;
    // A selective filter: the list grows x4 while too few pass.
    h.asked.lock().unwrap().clear();
    let f = doc! {"n": {"$lt": 40}, "cat": "b"};
    let ap = search(&b, stage("v", &q, 5, false, Some(f.clone()))).await;
    let want = brute(&rows, &q, 5, false, |r| r.0 < 40 && r.3 == "b");
    assert_eq!(
        ap.iter().map(|x| x.0).collect::<Vec<_>>(),
        want.iter().map(|x| x.0).collect::<Vec<_>>()
    );
    let asked = h.asked.lock().unwrap().clone();
    assert_eq!(asked[0], 50);
    assert!(asked.len() > 1, "{asked:?}");
    // A filter almost nothing passes, and a graph that finds none of it:
    // the search finishes exactly and returns every match.
    *h.stride.lock().unwrap() = 1000;
    let f = doc! {"n": {"$in": [7, 11, 13]}};
    let ap = search(&b, stage("v", &q, 3, false, Some(f))).await;
    let mut got: Vec<i32> = ap.iter().map(|x| x.0).collect();
    got.sort_unstable();
    assert_eq!(got, [7, 11, 13]);
    *h.stride.lock().unwrap() = 1;
    // Deleted and changed documents: the hits come from the documents.
    let near = search(&b, stage("v", &q, 1, false, None)).await[0].0;
    b.run(
        "d",
        doc! {"delete": "c", "deletes": [{"q": {"_id": near}, "limit": 1}]},
    )
    .await;
    let ap = search(&b, stage("v", &q, 1, false, None)).await;
    assert_ne!(ap[0].0, near);
    // While the graph builds: exact, and listed BUILDING, not queryable.
    *h.building.lock().unwrap() = true;
    let ap = search(&b, stage("v", &q, 4, false, None)).await;
    assert!(!last_search().approximate);
    assert_eq!(ap, search(&b, stage("v", &q, 4, true, None)).await);
    let l = first(
        &b.run(
            "d",
            doc! {"aggregate": "c", "pipeline": [{"$listSearchIndexes": {"name": "vx"}}], "cursor": {}},
        )
        .await,
    );
    assert_eq!(l[0].get_str("status").unwrap(), "BUILDING");
    assert!(!l[0].get_bool("queryable").unwrap());
    *h.building.lock().unwrap() = false;
    // Inside a transaction: exact (the transaction's own writes count).
    let lsid = bson::Binary {
        subtype: bson::spec::BinarySubtype::Uuid,
        bytes: vec![7; 16],
    };
    let far = vec![50.0; DIMS];
    let r = b
        .run(
            "d",
            doc! {"insert": "c", "documents": [{"_id": 5000, "v": far.clone(), "cat": "a", "n": 5000}],
            "lsid": {"id": lsid.clone()}, "txnNumber": 1i64, "autocommit": false, "startTransaction": true},
        )
        .await;
    assert_eq!(r.get_i32("n"), Ok(1), "{r}");
    let r = b
        .run(
            "d",
            doc! {"aggregate": "c", "pipeline": [stage("v", &far, 1, false, None)], "cursor": {},
            "lsid": {"id": lsid.clone()}, "txnNumber": 1i64, "autocommit": false},
        )
        .await;
    assert_eq!(ids(&first(&r)), [5000], "{r}");
    assert!(!last_search().approximate);
    b.run(
        "admin",
        doc! {"abortTransaction": 1, "lsid": {"id": lsid}, "txnNumber": 1i64, "autocommit": false},
    )
    .await;
    // Dropping the index and the collection tell the host.
    b.run("d", doc! {"dropSearchIndex": "c", "name": "vx"})
        .await;
    // A new definition under the name takes new slots (its graphs are
    // built again, never confused with the dropped ones).
    create(&b, "vx", std_def()).await;
    b.run("d", doc! {"drop": "c"}).await;
    let r = h.retained.lock().unwrap().clone();
    assert_eq!(r.len(), 4, "{r:?}");
    assert!(r[1].1.is_empty());
    assert_eq!(r[2].1, [32, 33]);
    assert!(r[3].1.is_empty());
}

fn f(permissive: &[Document]) -> Filter {
    Filter {
        permissive: permissive.iter().map(|d| parse(d).unwrap()).collect(),
        restrictive: Vec::new(),
        checked: None,
    }
}

#[tokio::test]
async fn row_level_security_applies_to_both_paths() {
    let b = Bed::mem();
    let rows = seed(&b).await;
    let h = host_for(&rows, false);
    b.store
        .set_vector_host(Arc::clone(&h) as Arc<dyn VectorHost>);
    create(&b, "vx", std_def()).await;
    let c = b.store.coll(TENANT, &Name::new("d", "c")).unwrap().unwrap();
    let own = doc! {"owner": "a"};
    let p = CollPolicies {
        select: f(std::slice::from_ref(&own)),
        update_using: f(std::slice::from_ref(&own)),
        update_check: f(std::slice::from_ref(&own)),
        delete_using: f(std::slice::from_ref(&own)),
        insert_check: f(&[own]),
    };
    let mut m = HashMap::new();
    m.insert(c.space.object, Arc::new(p));
    let g = Arc::new(RowGuard::new(m));
    let mut rng = Rng(17);
    for exact in [true, false] {
        let q = rng.vec(DIMS);
        let r = guard::scope(
            Some(Arc::clone(&g)),
            b.run(
                "d",
                doc! {"aggregate": "c", "pipeline": [stage("v", &q, 10, exact, None)], "cursor": {}},
            ),
        )
        .await;
        let got = ids(&first(&r));
        // Ten visible rows whenever ten exist (the list grows past the
        // hidden ones).
        let want: Vec<i32> = brute(&rows, &q, 10, false, |r| r.0 % 3 == 0)
            .into_iter()
            .map(|x| x.0)
            .collect();
        assert_eq!(got, want, "exact {exact}");
    }
}

fn listed(r: &Document) -> Vec<(String, String)> {
    first(r)
        .iter()
        .map(|d| {
            (
                d.get_str("name").unwrap().to_owned(),
                d.get_str("id").unwrap().to_owned(),
            )
        })
        .collect()
}

async fn list(b: &Bed) -> Vec<(String, String)> {
    listed(
        &b.run(
            "d",
            doc! {"aggregate": "c", "pipeline": [{"$listSearchIndexes": {}}], "cursor": {}},
        )
        .await,
    )
}

#[tokio::test]
async fn an_index_named_by_both_name_and_id_must_match_both() {
    let b = Bed::mem();
    seed(&b).await;
    create(&b, "a", std_def()).await;
    create(&b, "b", std_def()).await;
    let ids: HashMap<String, String> = list(&b).await.into_iter().collect();
    let (a, bb) = (ids["a"].clone(), ids["b"].clone());
    // The name of one and the id of the other name no index: nothing is
    // dropped (a missing index is no error), nothing is updated (27).
    let r = b
        .run("d", doc! {"dropSearchIndex": "c", "name": "a", "id": &bb})
        .await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    assert_eq!(list(&b).await.len(), 2);
    let mut other = std_def();
    other.insert("sprigDotProduct", "raw");
    let r = b
        .run(
            "d",
            doc! {"updateSearchIndex": "c", "name": "b", "id": &a, "definition": other.clone()},
        )
        .await;
    assert_eq!(code(&r), 27, "{r}");
    // Both naming the same index: it is the one changed.
    let r = b
        .run(
            "d",
            doc! {"updateSearchIndex": "c", "name": "b", "id": &bb, "definition": other.clone()},
        )
        .await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    let r = b
        .run("d", doc! {"dropSearchIndex": "c", "name": "a", "id": &a})
        .await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    assert_eq!(list(&b).await, [("b".to_owned(), bb.clone())]);
    // Either alone still works.
    let r = b.run("d", doc! {"dropSearchIndex": "c", "id": &bb}).await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    assert!(list(&b).await.is_empty());
}

/// One node's view of a commit path two "nodes" share: the test moves the
/// unit's leadership between them (`leader_epoch_of`, 0 while the other
/// leads).
struct Led {
    inner: Arc<sprig_engine::txn::testing::MemPath>,
    epoch: std::sync::atomic::AtomicU64,
}

impl Led {
    fn lead(&self, epoch: u64) {
        self.epoch
            .store(epoch, std::sync::atomic::Ordering::Relaxed);
    }
}

impl CommitPath for Led {
    fn store(&self) -> &dyn sprig_engine::store::SortedStore {
        self.inner.store()
    }
    fn shared(&self) -> &sprig_engine::txn::TxnShared {
        self.inner.shared()
    }
    fn propose(
        &self,
        payload: Vec<u8>,
        durability: Option<sprig_engine::Durability>,
    ) -> sprig_common::Result<sprig_engine::txn::DurableTicket> {
        self.inner.propose(payload, durability)
    }
    fn applied_index(&self) -> u64 {
        self.inner.applied_index()
    }
    fn recovered_max_ts(&self) -> Option<sprig_engine::txn::Ts> {
        self.inner.recovered_max_ts()
    }
    fn leader_epoch_of(&self, _unit: u64) -> u64 {
        self.epoch.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[tokio::test]
async fn a_node_that_leads_again_reads_the_records_another_leader_changed() {
    let mem = sprig_engine::txn::testing::MemPath::start(
        sprig_engine::txn::UnitConfig::default(),
        std::time::Duration::from_micros(200),
    );
    let node = |epoch: u64| {
        let p = Arc::new(Led {
            inner: Arc::clone(&mem),
            epoch: std::sync::atomic::AtomicU64::new(epoch),
        });
        let s = Arc::new(sprig_doc::docstore::DocStore::new(
            Arc::clone(&p) as Arc<dyn CommitPath>
        ));
        (p, Bed::on(s))
    };
    let (pa, a) = node(1);
    let (pb, b) = node(0);
    seed(&a).await;
    create(&a, "vx", std_def()).await;
    assert_eq!(list(&a).await.len(), 1);
    let object = a.store.namespaces(TENANT).unwrap()[0].object;
    let cat = a.store.graph_catalog(TENANT).unwrap();
    let slots: Vec<u32> = cat.colls[&object].graphs.iter().map(|g| g.slot).collect();
    assert_eq!(slots, [16, 17]);
    assert!(object < cat.next_object);
    // The unit moves to b, which redefines the index (a new slot) and then
    // drops it; a, a follower meanwhile, reads the records afresh.
    pa.lead(0);
    pb.lead(5);
    let mut other = std_def();
    other.insert("sprigDotProduct", "raw");
    let r = b
        .run(
            "d",
            doc! {"updateSearchIndex": "c", "name": "vx", "definition": other},
        )
        .await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    let cat = a.store.graph_catalog(TENANT).unwrap();
    assert!(cat.is_stale(object, 16) && cat.is_stale(object, 17));
    assert!(!cat.is_stale(object, 32));
    assert_eq!(list(&a).await.len(), 1);
    let r = b
        .run("d", doc! {"dropSearchIndex": "c", "name": "vx"})
        .await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    assert!(list(&a).await.is_empty(), "a follower read an old record");
    // a leads again under a new epoch: its cache from its first term is
    // gone, so it lists no index (it listed one before the fix).
    pb.lead(0);
    pa.lead(7);
    assert!(
        list(&a).await.is_empty(),
        "a regained leader used its old cache"
    );
    let r = a
        .run(
            "d",
            doc! {"aggregate": "c", "pipeline": [{"$vectorSearch": {"index": "vx", "path": "v",
            "queryVector": vec![0.5f64; DIMS], "numCandidates": 10, "limit": 3}}], "cursor": {}},
        )
        .await;
    assert!(first(&r).is_empty(), "{r}");
    let cat = a.store.graph_catalog(TENANT).unwrap();
    assert!(cat.colls[&object].graphs.is_empty());
    assert!(cat.is_stale(object, 32));
    // Under one epoch the cache serves (a change made here passes it).
    create(&a, "vy", std_def()).await;
    assert_eq!(list(&a).await.len(), 1);
    assert_eq!(pa.leader_epoch_of(0), 7);
}
