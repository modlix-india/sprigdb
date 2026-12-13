//! The document store's reads after an uncertainty conflict (SE2262): a
//! command whose second or later read meets a version inside the clocks'
//! uncertainty window reads again at the moved view and answers as it does
//! without the conflict. Before, such a conflict was a write conflict
//! (112) for the client. Each read of a command is made to fail in turn,
//! through the engine's test path that answers one chosen read uncertain.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::doc_markdown,
    clippy::unused_async,
    clippy::float_cmp
)]

#[path = "docstore_common/mod.rs"]
mod common;

use std::sync::Arc;
use std::time::Duration;

use bson::{Document, doc};
use common::Bed;
use sprig_doc::docstore::DocStore;
use sprig_engine::txn::CommitPath;
use sprig_engine::txn::testing::UncertainReads;
use sprig_engine::{Engine, EngineConfig, StoreKind};

fn bed(tag: &str) -> (Bed, Arc<UncertainReads>) {
    let mut c = EngineConfig::new(common::dir(tag));
    c.store = StoreKind::Mem;
    c.budget.engine_mb = 64;
    c.checkpoint_interval = Duration::ZERO;
    let e = Engine::open(c).unwrap();
    let path = UncertainReads::new(e);
    let store = DocStore::new(Arc::clone(&path) as Arc<dyn CommitPath>);
    (Bed::on(Arc::new(store)), path)
}

/// Runs `cmd` once clean, then once with each of its reads failing in
/// turn: every run answers what the clean one did, after one restart.
async fn each_read_fails_in_turn(
    path: &UncertainReads,
    what: &str,
    cmd: impl AsyncFn() -> Vec<Document>,
) {
    let before = path.reads();
    let clean = cmd().await;
    let reads = path.reads() - before;
    assert!(reads >= 2, "{what}: {reads} reads");
    for n in 1..=reads {
        path.fail_read(n);
        let restarts = path.restarts();
        let got = cmd().await;
        assert_eq!(got, clean, "{what}: read {n} of {reads}");
        assert_eq!(
            path.restarts(),
            restarts + 1,
            "{what}: read {n} of {reads} restarted once"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_restart_whole_after_an_uncertainty_conflict() {
    let (b, path) = bed("restart");
    let r = b
        .run(
            "d",
            doc! {"createIndexes": "c", "indexes": [{"key": {"a": 1}, "name": "a_1"}]},
        )
        .await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    for i in 0..40 {
        let w = if i % 2 == 0 {
            "red apple"
        } else {
            "green pear"
        };
        let r = b
            .run(
                "d",
                doc! {"insert": "c", "documents": [{"_id": i, "a": i % 5, "b": 40 - i, "t": w}]},
            )
            .await;
        assert_eq!(r.get_i32("n").unwrap(), 1, "{r}");
    }
    b.run("d", doc! {"insert": "e", "documents": [{"_id": 1}]})
        .await;
    each_read_fails_in_turn(&path, "find by index, sorted", async || {
        b.find_all(
            "d",
            doc! {"find": "c", "filter": {"a": {"$gte": 2}}, "sort": {"b": 1}},
        )
        .await
    })
    .await;
    each_read_fails_in_turn(&path, "find in batches", async || {
        b.find_all("d", doc! {"find": "c", "filter": {"a": 3}, "batchSize": 3})
            .await
    })
    .await;
    each_read_fails_in_turn(&path, "count", async || {
        vec![b.run("d", doc! {"count": "c", "query": {"a": 1}}).await]
    })
    .await;
    each_read_fails_in_turn(&path, "aggregate", async || {
        b.find_all_cmd(
            "d",
            doc! {"aggregate": "c", "pipeline": [
                {"$match": {"a": {"$gt": 1}}},
                {"$group": {"_id": "$a", "n": {"$sum": 1}}},
                {"$sort": {"_id": 1}},
            ], "cursor": {}},
        )
        .await
    })
    .await;
    each_read_fails_in_turn(&path, "listCollections", async || {
        b.find_all_cmd("d", doc! {"listCollections": 1, "nameOnly": true})
            .await
    })
    .await;
}
