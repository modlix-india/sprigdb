//! `FLUSHDB` of a database whose unit is led on another node (SE2400):
//! the batch locks what it deletes a page at a time, one request to the
//! unit's leader per page, where it used to send one per entry (a
//! database split four ways with its shards' leaders spread then took
//! seconds per thousand keys, past the client's wait).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use sprig_common::Result;
use sprig_engine::Engine;
use sprig_engine::config::{EngineConfig, StoreKind};
use sprig_engine::keys::KeyRange;
use sprig_engine::log::Durability;
use sprig_engine::store::SortedStore;
use sprig_engine::txn::participant::Done;
use sprig_engine::txn::{
    CommitPath, DurableTicket, LockOp, LockReply, OutcomeReq, PartRef, PartResult, PrepareReq,
    RemoteOutcome, ResolveReq, Ts, TxnShared, UnitParticipant,
};
use sprig_proto_redis::Frame;

use super::*;
use crate::engine_unit::EngineUnit;

/// The unit's "leader elsewhere": the same engine, reached through the
/// participant calls a node makes to another, counted.
struct Leader {
    engine: Engine,
    locks: AtomicU64,
}

impl UnitParticipant for Leader {
    fn lock(
        &self,
        at: &PartRef,
        op: LockOp,
        _interrupted: &(dyn Fn() -> bool + Sync),
    ) -> PartResult<LockReply> {
        self.locks.fetch_add(1, Ordering::AcqRel);
        self.engine.part_lock(at, op)
    }
    fn prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<Ts> {
        self.engine.part_prepare(at, req)
    }
    fn release(&self, at: &PartRef, interrupt_only: bool) {
        self.engine.part_release(at, interrupt_only);
    }
    fn resolve(&self, req: ResolveReq, done: Done<bool>) {
        done(self.engine.part_resolve(&req).unwrap_or(false));
    }
    fn outcome(&self, req: OutcomeReq, done: Done<Option<RemoteOutcome>>) {
        done(self.engine.anchor_outcome(&req).ok());
    }
    fn serves(&self, _unit: u64) -> Option<bool> {
        Some(true)
    }
}

/// The engine's own commit path, except that sessions run on any node
/// and every unit's locks and writes go to [`Leader`].
struct Elsewhere {
    engine: Engine,
    leader: Arc<Leader>,
}

impl std::fmt::Debug for Elsewhere {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Elsewhere").finish_non_exhaustive()
    }
}

impl CommitPath for Elsewhere {
    fn store(&self) -> &dyn SortedStore {
        CommitPath::store(&self.engine)
    }
    fn shared(&self) -> &TxnShared {
        self.engine.txn_shared()
    }
    fn propose(&self, payload: Vec<u8>, durability: Option<Durability>) -> Result<DurableTicket> {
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
        CommitPath::propose_many(&self.engine, parts, durability)
    }
    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<Durability>,
    ) -> Result<DurableTicket> {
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
    fn max_offset_ms(&self) -> u64 {
        250
    }
    fn remote_participants(&self) -> bool {
        true
    }
    fn unit_participant(&self, _unit: u64) -> Option<Arc<dyn UnitParticipant>> {
        Some(Arc::clone(&self.leader) as Arc<dyn UnitParticipant>)
    }
    fn sessions_anywhere(&self) -> bool {
        true
    }
}

fn cmd(args: &[String]) -> Vec<Bytes> {
    args.iter()
        .map(|a| Bytes::copy_from_slice(a.as_bytes()))
        .collect()
}

async fn one(db: &EngineDb<EngineUnit>, engine: &Engine, args: &[String]) -> Frame {
    let c = cmd(args);
    let mut r = db.run_batch(&[c.as_slice()]).await;
    engine.resolve_cross_unit();
    r.pop().unwrap()
}

fn words(s: &str) -> Vec<String> {
    s.split(' ').map(str::to_owned).collect()
}

/// A tenant's databases on an engine, the unit's locks and writes sent
/// to [`Leader`] when `elsewhere`, else taken here.
struct Setup {
    dir: std::path::PathBuf,
    engine: Engine,
    leader: Arc<Leader>,
    db: Arc<EngineDb<EngineUnit>>,
}

impl Setup {
    fn new(name: &str, elsewhere: bool) -> Self {
        let dir = std::env::temp_dir().join(format!("redis-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut c = EngineConfig::new(&dir);
        c.store = StoreKind::Mem;
        let engine = Engine::open(c).unwrap();
        let leader = Arc::new(Leader {
            engine: engine.clone(),
            locks: AtomicU64::new(0),
        });
        let unit = Arc::new(if elsewhere {
            EngineUnit::new(Arc::new(Elsewhere {
                engine: engine.clone(),
                leader: Arc::clone(&leader),
            }) as Arc<dyn CommitPath>)
        } else {
            EngineUnit::on_engine(engine.clone())
        });
        let all: Arc<[Space]> = (0..16).map(|d| Space::redis(9, d)).collect();
        let db = EngineDb::new(
            Arc::clone(&unit),
            all[0],
            Arc::clone(&all),
            Uids::new(Arc::clone(&unit), 9),
            Versions::new(),
            Arc::new(Waiters::default()),
        );
        Self {
            dir,
            engine,
            leader,
            db,
        }
    }

    async fn run(&self, args: &[String]) -> Frame {
        one(&self.db, &self.engine, args).await
    }

    /// `args` until the answer isn't TRYAGAIN (30 s at most).
    async fn run_through(&self, args: &[String]) -> (Frame, u32) {
        let t0 = std::time::Instant::now();
        let mut tries = 0;
        loop {
            tries += 1;
            let r = self.run(args).await;
            match &r {
                Frame::Error(e)
                    if e.starts_with(b"TRYAGAIN") && t0.elapsed() < Duration::from_secs(30) =>
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                _ => return (r, tries),
            }
        }
    }

    /// `n` strings `<prefix><i>` and a hash `h` of 1,500 fields.
    async fn fill(&self, prefix: &str, n: usize) {
        for chunk in (0..n).collect::<Vec<_>>().chunks(500) {
            let mut m = vec!["MSET".to_owned()];
            for i in chunk {
                m.extend([format!("{prefix}{i}"), format!("v{i}")]);
            }
            assert_eq!(self.run(&m).await, Frame::ok());
        }
        let mut h = vec!["HSET".to_owned(), "h".to_owned()];
        for i in 0..1_500 {
            h.extend([format!("f{i}"), format!("x{i}")]);
        }
        self.run(&h).await;
    }
}

impl Drop for Setup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flushdb_locks_a_unit_led_elsewhere_a_page_at_a_time() {
    let s = Setup::new("flush", true);
    // 3,000 strings and a hash of 1,500 fields: some 9,000 entries.
    s.fill("k:", 3_000).await;
    assert_eq!(s.run(&words("DBSIZE")).await, Frame::Integer(3_001));
    assert!(
        s.leader.locks.load(Ordering::Acquire) > 0,
        "the writes went to the unit's leader"
    );
    let before = s.leader.locks.load(Ordering::Acquire);
    assert_eq!(s.run(&words("FLUSHDB")).await, Frame::ok());
    let locks = s.leader.locks.load(Ordering::Acquire) - before;
    println!("FLUSHDB: {locks} lock requests to the unit's leader");
    assert_eq!(s.run(&words("DBSIZE")).await, Frame::Integer(0));
    assert_eq!(s.run(&words("HLEN h")).await, Frame::Integer(0));
    assert_eq!(s.run(&words("GET k:7")).await, Frame::null());
    // Before SE2400: one request per entry (about 9,000).
    assert!(
        locks <= 32,
        "FLUSHDB sent {locks} lock requests to the unit's leader for some 9,000 entries"
    );
}

/// Writers running through a `FLUSHDB` (SE2400): its page locks take no
/// deadlock with theirs, every command finishes, and each write to a key
/// that existed is either deleted by the flush (it committed before) or
/// kept (it waited for the flush): the keys a sequential writer kept are
/// the last ones it wrote, with no gap. Here and with the unit's locks
/// taken on its leader elsewhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_during_a_flushdb_wait_for_it_or_go_before_it() {
    for elsewhere in [false, true] {
        let s = Arc::new(Setup::new(
            if elsewhere { "flushw-far" } else { "flushw" },
            elsewhere,
        ));
        s.fill("w:", 2_000).await;
        s.fill("f:", 3_000).await;
        let n = 2_000;
        let go = Arc::new(tokio::sync::Barrier::new(3));
        // A writer over the keys that exist, in order, and one adding
        // fields to the big hash.
        let strings = {
            let (s, go) = (Arc::clone(&s), Arc::clone(&go));
            tokio::spawn(async move {
                go.wait().await;
                let mut retried = 0;
                for i in 0..n {
                    let (r, tries) = s.run_through(&words(&format!("SET w:{i} new{i}"))).await;
                    assert_eq!(r, Frame::ok(), "SET w:{i}");
                    retried += tries - 1;
                }
                retried
            })
        };
        let fields = {
            let (s, go) = (Arc::clone(&s), Arc::clone(&go));
            tokio::spawn(async move {
                go.wait().await;
                for i in 0..300 {
                    let (r, _) = s.run_through(&words(&format!("HSET h g{i} y"))).await;
                    assert!(matches!(r, Frame::Integer(_)), "HSET h g{i}: {r:?}");
                }
            })
        };
        go.wait().await;
        tokio::time::sleep(Duration::from_millis(3)).await;
        let t0 = std::time::Instant::now();
        let (r, flush_tries) = s.run_through(&words("FLUSHDB")).await;
        assert_eq!(r, Frame::ok(), "FLUSHDB");
        let flush_took = t0.elapsed();
        let within = Duration::from_secs(60);
        let retried = tokio::time::timeout(within, strings)
            .await
            .expect("the writer finished: no deadlock")
            .unwrap();
        tokio::time::timeout(within, fields)
            .await
            .expect("the hash writer finished: no deadlock")
            .unwrap();
        let mut kept = Vec::new();
        for i in 0..n {
            match s.run(&words(&format!("GET w:{i}"))).await {
                Frame::Bulk(v) => {
                    assert_eq!(v.as_ref(), format!("new{i}").as_bytes(), "w:{i}");
                    kept.push(i);
                }
                Frame::Null(_) => {}
                other => panic!("GET w:{i}: {other:?}"),
            }
        }
        println!(
            "elsewhere={elsewhere}: FLUSHDB in {flush_took:?} ({flush_tries} tries); \
             writer retries {retried}; kept w:{:?}..",
            kept.first()
        );
        if let Some(&first) = kept.first() {
            assert_eq!(
                kept,
                (first..n).collect::<Vec<_>>(),
                "the writes kept are the last ones, with no gap"
            );
        }
        assert_eq!(s.run(&words("GET f:9")).await, Frame::null());
        // Nothing else is left: the scan index counts the keys kept.
        let h = match s.run(&words("EXISTS h")).await {
            Frame::Integer(n) => n,
            other => panic!("EXISTS h: {other:?}"),
        };
        assert_eq!(
            s.run(&words("DBSIZE")).await,
            Frame::Integer(i64::try_from(kept.len()).unwrap() + h),
            "elsewhere={elsewhere}: DBSIZE after the flush and the writers"
        );
    }
}
