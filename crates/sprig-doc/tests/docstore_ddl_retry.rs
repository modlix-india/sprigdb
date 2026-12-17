//! A collection drop through write conflicts and a unit's leadership
//! moving (SE2401): `dropDatabase` answers ok and leaves none of the
//! collections' entries behind, as a `mongos` answers it ok through a
//! migration or a shard's step-down. Each commit of a clean drop is made to
//! fail in turn, once, with a leader that moved (10107 before the fix) and
//! with a deadlock (112 before the fix).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::doc_markdown,
    clippy::float_cmp,
    clippy::print_stdout
)]

#[path = "docstore_common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use bson::doc;
use common::{Bed, TENANT};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_doc::docstore::{DocStore, Name, layout};
use sprig_engine::keys::KeyRange;
use sprig_engine::log::Durability;
use sprig_engine::store::SortedStore;
use sprig_engine::txn::{CommitPath, Dir, DurableTicket, Ts, TxnOptions, TxnShared};
use sprig_engine::{Engine, EngineConfig, StoreKind};

/// The engine's commit path, whose `fail_at`-th proposal (counted from 1)
/// is refused once with the error `kind` names (1: the unit's leader
/// moved; 2: a deadlock).
struct Flaky {
    engine: Engine,
    proposals: AtomicU64,
    fail_at: AtomicU64,
    kind: AtomicU8,
}

impl std::fmt::Debug for Flaky {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Flaky").finish_non_exhaustive()
    }
}

impl Flaky {
    fn check(&self) -> Result<()> {
        let n = self.proposals.fetch_add(1, Ordering::AcqRel) + 1;
        if n != self.fail_at.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(match self.kind.load(Ordering::Acquire) {
            1 => SprigError::new(
                SprigCode::NotLeader,
                "this node no longer leads the unit (test)",
            ),
            _ => SprigError::standard(
                1213,
                *b"40001",
                "Deadlock found when trying to get lock; try restarting transaction",
            ),
        })
    }

    /// The `n`-th proposal from now fails with `kind`'s error (0: none).
    fn fail(&self, n: u64, kind: u8) {
        let base = self.proposals.load(Ordering::Acquire);
        self.kind.store(kind, Ordering::Release);
        self.fail_at
            .store(if n == 0 { 0 } else { base + n }, Ordering::Release);
    }
}

impl CommitPath for Flaky {
    fn store(&self) -> &dyn SortedStore {
        CommitPath::store(&self.engine)
    }
    fn shared(&self) -> &TxnShared {
        self.engine.txn_shared()
    }
    fn propose(&self, payload: Vec<u8>, durability: Option<Durability>) -> Result<DurableTicket> {
        self.check()?;
        CommitPath::propose(&self.engine, payload, durability)
    }
    fn applied_index(&self) -> u64 {
        CommitPath::applied_index(&self.engine)
    }
    fn unit_id(&self) -> u64 {
        CommitPath::unit_id(&self.engine)
    }
    fn unit_of(&self, key: &[u8]) -> u64 {
        CommitPath::unit_of(&self.engine, key)
    }
    fn notes_unit(&self) -> u64 {
        CommitPath::notes_unit(&self.engine)
    }
    fn propose_many(
        &self,
        parts: Vec<(u64, Vec<u8>)>,
        durability: Option<Durability>,
    ) -> Result<Vec<DurableTicket>> {
        self.check()?;
        CommitPath::propose_many(&self.engine, parts, durability)
    }
    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<Durability>,
    ) -> Result<DurableTicket> {
        self.check()?;
        CommitPath::propose_led(&self.engine, unit, epoch, payload, durability)
    }
    fn applied_index_of(&self, unit: u64) -> u64 {
        CommitPath::applied_index_of(&self.engine, unit)
    }
    fn leader_epoch_of(&self, unit: u64) -> u64 {
        CommitPath::leader_epoch_of(&self.engine, unit)
    }
    fn durable_in_order(&self) -> bool {
        CommitPath::durable_in_order(&self.engine)
    }
    fn settle(&self, ticket: &DurableTicket) -> Result<()> {
        CommitPath::settle(&self.engine, ticket)
    }
    fn follower_read(&self, unit: u64) -> Result<Option<Ts>> {
        CommitPath::follower_read(&self.engine, unit)
    }
    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        CommitPath::place_key(&self.engine, key)
    }
    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        CommitPath::place_range(&self.engine, range)
    }
}

fn bed() -> (Bed, Arc<Flaky>, Engine) {
    let mut c = EngineConfig::new(common::dir("ddl-retry"));
    c.store = StoreKind::Mem;
    c.budget.engine_mb = 64;
    c.checkpoint_interval = Duration::ZERO;
    let engine = Engine::open(c).unwrap();
    let path = Arc::new(Flaky {
        engine: engine.clone(),
        proposals: AtomicU64::new(0),
        fail_at: AtomicU64::new(0),
        kind: AtomicU8::new(0),
    });
    let store = DocStore::new(Arc::clone(&path) as Arc<dyn CommitPath>);
    (Bed::on(Arc::new(store)), path, engine)
}

/// Two collections of `db` with 1,500 documents each (an index on `g`
/// too); their keyspaces.
async fn fill(b: &Bed, db: &str) -> Vec<Vec<u8>> {
    let mut spaces = Vec::new();
    for c in ["a", "b"] {
        let r = b
            .run(
                db,
                doc! {"createIndexes": c, "indexes": [{"key": {"g": 1}, "name": "g_1"}]},
            )
            .await;
        assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
        for k in 0..3 {
            let docs: Vec<_> = (0..500)
                .map(|i| doc! {"_id": k * 500 + i, "g": i % 7})
                .collect();
            let r = b.run(db, doc! {"insert": c, "documents": docs}).await;
            assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
        }
        let coll = b.store.coll(TENANT, &Name::new(db, c)).unwrap().unwrap();
        spaces.push(coll.space.all());
    }
    spaces
}

/// The live entries left in keyspace `p`.
fn left(engine: &Engine, p: &[u8]) -> usize {
    let mut t = engine.begin(TxnOptions::mariadb()).unwrap();
    let r = KeyRange::new(p, layout::after_prefix(p));
    let n = t.scan_current(&r, Dir::Forward, 100).unwrap().len();
    t.rollback();
    n
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_database_goes_through_a_moved_leader_and_a_deadlock() {
    let (b, path, engine) = bed();
    // A clean drop: how many commits it makes.
    fill(&b, "clean").await;
    let before = path.proposals.load(Ordering::Acquire);
    let r = b.run("clean", doc! {"dropDatabase": 1}).await;
    assert_eq!(r.get_f64("ok").unwrap(), 1.0, "{r}");
    let commits = path.proposals.load(Ordering::Acquire) - before;
    assert!(commits >= 5, "a drop of two collections: {commits} commits");
    println!("a clean dropDatabase made {commits} commits");
    for (kind, what) in [(1u8, "the leader moved"), (2, "a deadlock")] {
        for n in 1..=commits {
            let db = format!("d{kind}x{n}");
            let spaces = fill(&b, &db).await;
            path.fail(n, kind);
            let r = b.run(&db, doc! {"dropDatabase": 1}).await;
            path.fail(0, 0);
            assert_eq!(
                r.get_f64("ok").unwrap_or(0.0),
                1.0,
                "{what} at commit {n} of {commits}: {r}"
            );
            let l = b.run(&db, doc! {"listCollections": 1}).await;
            let first = l
                .get_document("cursor")
                .unwrap()
                .get_array("firstBatch")
                .unwrap();
            assert!(first.is_empty(), "{what} at commit {n}: {l}");
            for s in &spaces {
                assert_eq!(
                    left(&engine, s),
                    0,
                    "{what} at commit {n}: entries left behind"
                );
            }
        }
    }
}
