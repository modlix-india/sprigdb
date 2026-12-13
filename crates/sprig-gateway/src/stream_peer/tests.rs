//! The routed append's model (SE2280): [`routed`] and the router producers
//! against partitions held in real [`PartState`]s (the log's own
//! idempotence rules), led by three nodes whose leaderships move, behind
//! faults that answer a step wrongly or not at all: a 39110 after the
//! batches were appended, a timeout or a dropped call after the append, a
//! 1213 or a 39110 before it, a refusal. Clients send a statement again
//! after a retryable error, as `backup_units_live`'s did. On every seed no
//! statement's batch is in a partition twice, each acknowledged
//! statement's batches are each there once, a retryable answer comes only
//! with none of the statement's batches in, and so does any failure but
//! 39442 (a refusal that won't change after some batches were in: the
//! recorded limit, counted as `partial`).
//!
//! `SPRIG_SIM_SEEDS=10000 cargo test -p sprig-gateway --lib stream_peer`
//! runs many seeds (default 200); `SPRIG_SIM_SEED=<n>` replays one.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::Mutex;

use sprig_proto_kafka::broker::data::ProduceRecord;
use sprig_streams::seg::part::{Outcome, PartState};
use sprig_streams::seg::testing::TempDir;
use sprig_testkit::sim::SimRng;

use super::*;

const NODES: u64 = 3;
const TENANT: u64 = 7;
const STREAM: u64 = 11;

/// What a step's answer does wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Appends and answers.
    None,
    /// 39110 before anything (a leader that just stepped down).
    MovedBefore,
    /// Appends, then answers 39110 (a refusal that says nothing was).
    MovedAfter,
    /// Appends, then the wait times out (39946, retryable).
    TimeoutAfter,
    /// The call is dropped before it is served (39946).
    LostBefore,
    /// The call is served and its answer lost (39946).
    LostAfter,
    /// A receiver's read met uncertainty first (1213, retryable).
    UncertainBefore,
    /// A refusal that ends the statement (1142).
    Refused,
}

struct Model {
    rng: SimRng,
    _dir: TempDir,
    /// Each partition's leader and log.
    parts: Mutex<BTreeMap<u32, (u64, PartState)>>,
    /// Each partition's appended batches, by statement.
    ledger: Mutex<BTreeMap<u32, Vec<u64>>>,
    faults: f64,
}

impl Model {
    fn new(seed: u64, partitions: u32, faults: f64) -> Self {
        let dir = TempDir::new("stream-routing");
        let rng = SimRng::new(seed);
        let mut parts = BTreeMap::new();
        for p in 0..partitions {
            let d = dir.path().join(format!("p{p}"));
            std::fs::create_dir_all(&d).unwrap();
            let seal = sprig_engine::crypt::sealer_for_tenant(None, TENANT);
            parts.insert(p, (1 + rng.below(NODES), PartState::new(d, seal)));
        }
        Self {
            rng,
            _dir: dir,
            parts: Mutex::new(parts),
            ledger: Mutex::new(BTreeMap::new()),
            faults,
        }
    }

    fn fault(&self) -> Fault {
        if !self.rng.chance(self.faults) {
            return Fault::None;
        }
        *self.rng.pick(&[
            Fault::MovedBefore,
            Fault::MovedAfter,
            Fault::TimeoutAfter,
            Fault::LostBefore,
            Fault::LostAfter,
            Fault::UncertainBefore,
            Fault::Refused,
        ])
    }

    /// Whether any batch of statement `stmt` is in.
    fn holds(&self, stmt: u64) -> bool {
        self.ledger
            .lock()
            .unwrap()
            .values()
            .any(|v| v.contains(&stmt))
    }

    /// Now and then a partition's leadership moves.
    fn churn(&self) {
        if self.rng.chance(0.3) {
            let mut parts = self.parts.lock().unwrap();
            let n = u32::try_from(parts.len()).unwrap();
            let p = u32::try_from(self.rng.below(u64::from(n))).unwrap();
            parts.get_mut(&p).unwrap().0 = 1 + self.rng.below(NODES);
        }
    }

    /// Node `node` appends `batches` as a leader does: every batch of a
    /// partition it leads, or 39110 for all when it leads one of them not.
    fn serve(&self, node: u64, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
        let fault = self.fault();
        let moved = || SprigError::new(SprigCode::ShardMoved, "ER_SPRIG_SHARD_MOVED: retry");
        let lost = || {
            SprigError::new(
                SprigCode::StreamSequencingTimeout,
                "ER_SPRIG_STREAM_SEQUENCING_TIMEOUT: it may still be appended",
            )
        };
        match fault {
            Fault::MovedBefore => return Err(moved()),
            Fault::LostBefore => return Err(lost()),
            Fault::UncertainBefore => return Err(sprig_engine::txn::errors::deadlock()),
            Fault::Refused => {
                return Err(SprigError::standard(1142, *b"42000", "INSERT denied"));
            }
            _ => {}
        }
        let mut bases = Vec::new();
        {
            let mut parts = self.parts.lock().unwrap();
            if batches
                .iter()
                .any(|(k, _)| parts.get(&k.partition).is_none_or(|(l, _)| *l != node))
            {
                return Err(moved());
            }
            for (k, b) in batches {
                let st = &mut parts.get_mut(&k.partition).unwrap().1;
                let stmt = statement_of(b);
                let mut bytes = b.clone();
                match st
                    .append(&mut bytes, 0, 1, false, 1 << 20, 4096, None)
                    .unwrap()
                {
                    Outcome::Appended { base, .. } => {
                        self.ledger
                            .lock()
                            .unwrap()
                            .entry(k.partition)
                            .or_default()
                            .push(stmt);
                        bases.push(base);
                    }
                    Outcome::Duplicate { base, .. } => bases.push(base),
                    Outcome::Refused { code, message } => {
                        return Err(SprigError::internal(format!(
                            "stream publish: {message} ({code})"
                        )));
                    }
                }
            }
        }
        match fault {
            Fault::MovedAfter => Err(moved()),
            Fault::TimeoutAfter | Fault::LostAfter => Err(lost()),
            _ => Ok(bases),
        }
    }
}

/// The statement a batch's first record names (`<statement>:<p>:<i>`).
fn statement_of(batch: &[u8]) -> u64 {
    let mut r = sprig_proto_kafka::wire::Reader::new(batch);
    let b = sprig_proto_kafka::records::RecordBatch::decode(&mut r, 64 << 20).unwrap();
    let v = b.records[0].value.clone().unwrap();
    String::from_utf8(v)
        .unwrap()
        .split(':')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[async_trait::async_trait]
impl Routes for Model {
    fn route(&self, key: Key) -> Route {
        self.churn();
        if self.rng.chance(0.05) {
            return Route::Unknown;
        }
        let parts = self.parts.lock().unwrap();
        match parts.get(&key.partition).map(|(l, _)| *l) {
            Some(1) => Route::Here,
            Some(n) => Route::Node(n),
            None => Route::Unknown,
        }
    }
    async fn here(&self, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
        self.serve(1, batches)
    }
    async fn call(&self, node: u64, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
        self.serve(node, batches)
    }
}

/// What one seed's run saw.
#[derive(Debug, Default)]
struct Seen {
    acked: u64,
    failed: u64,
    partial: u64,
    resent: u64,
}

/// Statement `stmt`'s records for partitions `parts` (`<stmt>:<p>:<i>`).
fn records(rng: &SimRng, stmt: u64, parts: &[u32]) -> Vec<(i32, Vec<ProduceRecord>)> {
    parts
        .iter()
        .map(|p| {
            let n = 1 + rng.below(4);
            (
                i32::try_from(*p).unwrap(),
                (0..n)
                    .map(|i| ProduceRecord {
                        key: None,
                        value: Some(format!("{stmt}:{p}:{i}").into_bytes()),
                        headers: Vec::new(),
                        timestamp_ms: 1,
                    })
                    .collect(),
            )
        })
        .collect()
}

/// One try of a publish of `batches` through `m`: as `run` sends it, or
/// (`legacy`) as the code before SE2280 did (plain batches, no 39442).
async fn publish(
    m: &Model,
    pool: &Pool,
    batches: &[(i32, Vec<ProduceRecord>)],
    legacy: bool,
) -> Result<()> {
    if legacy {
        let mut enc = Vec::new();
        for (p, recs) in batches {
            let key = Key {
                tenant: TENANT,
                stream: STREAM,
                partition: u32::try_from(*p).unwrap(),
            };
            enc.push((key, encode_records(recs, None).unwrap()));
        }
        return routed_with(m, &enc, false).await.map(drop);
    }
    let (producer, enc, _) = stamp(pool, TENANT, STREAM, batches).unwrap();
    send(m, pool, producer, enc).await
}

/// No statement's batch twice in a partition, and each acknowledged
/// statement's batches once.
fn check_ledger(
    m: &Model,
    seed: u64,
    acked: &[(u64, Vec<u32>)],
) -> std::result::Result<(), String> {
    let ledger = m.ledger.lock().unwrap();
    for (p, stmts) in ledger.iter() {
        let mut sorted = stmts.clone();
        sorted.sort_unstable();
        for w in sorted.windows(2) {
            if w[0] == w[1] {
                return Err(format!(
                    "seed {seed}: statement {}'s batch is in partition {p} twice",
                    w[0]
                ));
            }
        }
    }
    for (stmt, parts) in acked {
        for p in parts {
            let n = ledger
                .get(p)
                .map_or(0, |v| v.iter().filter(|s| *s == stmt).count());
            if n != 1 {
                return Err(format!(
                    "seed {seed}: acknowledged statement {stmt} is in partition {p} {n} times"
                ));
            }
        }
    }
    Ok(())
}

/// One seed: `statements` publishes from node 1, each to some of the
/// partitions, sent again by the client up to 3 times while it answers a
/// retryable error. `legacy`: the code before SE2280 (plain batches, no
/// 39442), to show the checks find what it did.
async fn one_seed(seed: u64, legacy: bool) -> std::result::Result<Seen, String> {
    let rng = SimRng::new(seed ^ 0x5eed);
    let partitions = 2 + u32::try_from(rng.below(5)).unwrap();
    let m = Model::new(
        seed,
        partitions,
        0.05 + 0.3 * f64::from(u32::try_from(rng.below(10)).unwrap()) / 10.0,
    );
    let pool = Pool::new(1);
    let mut stats = Seen::default();
    let mut acked: Vec<(u64, Vec<u32>)> = Vec::new();
    for stmt in 0..(5 + rng.below(25)) {
        let parts: Vec<u32> = (0..partitions).filter(|_| rng.chance(0.6)).collect();
        if parts.is_empty() {
            continue;
        }
        let batches = records(&rng, stmt, &parts);
        let mut tries = 0;
        let r = loop {
            tries += 1;
            let r = publish(&m, &pool, &batches, legacy).await;
            // A retryable answer says nothing of the statement is in: a
            // client may send it again.
            if let Err(e) = &r
                && e.retryable
                && m.holds(stmt)
            {
                return Err(format!(
                    "seed {seed}: statement {stmt} answered retryable {} with batches in",
                    e.message
                ));
            }
            match r {
                Err(e) if e.retryable && tries < 4 => stats.resent += 1,
                r => break r,
            }
        };
        match r {
            Ok(()) => {
                stats.acked += 1;
                acked.push((stmt, parts));
            }
            Err(e) if e.code() == Some(SprigCode::PartialCommit) => {
                assert!(!e.retryable, "39442 isn't retryable");
                stats.partial += 1;
            }
            Err(e) => {
                if m.holds(stmt) {
                    return Err(format!(
                        "seed {seed}: statement {stmt} failed ({}) with batches in",
                        e.message
                    ));
                }
                stats.failed += 1;
            }
        }
    }
    check_ledger(&m, seed, &acked)?;
    Ok(stats)
}

fn seeds() -> Vec<u64> {
    if let Some(s) = std::env::var("SPRIG_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        return vec![s];
    }
    let n = std::env::var("SPRIG_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200u64);
    let base = std::env::var("SPRIG_SIM_SEED_BASE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1u64);
    (base..base + n).collect()
}

#[tokio::test(start_paused = true)]
async fn a_routed_publish_lands_once_whatever_its_steps_answer() {
    let mut totals = Seen::default();
    let mut failures = Vec::new();
    for seed in seeds() {
        match one_seed(seed, false).await {
            Ok(s) => {
                totals.acked += s.acked;
                totals.failed += s.failed;
                totals.partial += s.partial;
                totals.resent += s.resent;
            }
            Err(e) => failures.push(e),
        }
    }
    eprintln!("stream routing sim: totals {totals:?}");
    assert!(totals.acked > 0 && totals.partial > 0, "{totals:?}");
    assert!(
        failures.is_empty(),
        "{} seeds failed: {:?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
}

/// The checks above find what the code before SE2280 did: on these
/// seeds a batch landed twice (sent again after a 39110 that followed its
/// append, or by the client after a retryable error once other batches
/// were in).
#[tokio::test(start_paused = true)]
async fn the_code_before_router_producers_appended_batches_twice() {
    let mut twice = 0;
    for seed in 1..=200 {
        if one_seed(seed, true).await.is_err() {
            twice += 1;
        }
    }
    eprintln!("stream routing sim, old code: {twice} of 200 seeds appended a batch twice");
    assert!(twice > 20, "{twice}");
}

#[test]
fn router_producers_are_their_own_and_go_back_only_whole() {
    let pool = Pool::new(3);
    let a = pool.take();
    let b = pool.take();
    assert_ne!(a.id, b.id);
    for p in [&a, &b] {
        assert_eq!(p.id & ROUTER_BIT, ROUTER_BIT);
        assert_eq!(p.id & (1 << 62), 0, "not an outbox's or a broadcast's");
        assert_eq!((p.id >> 44) & 0xffff, 3, "the node");
    }
    let k = Key {
        tenant: 1,
        stream: 2,
        partition: 0,
    };
    let mut a = a;
    assert_eq!(a.batch(k, 3).base_sequence, 0);
    a.appended(k, 3);
    assert_eq!(a.batch(k, 1).base_sequence, 3);
    let id = a.id;
    pool.give(a);
    let again = pool.take();
    assert_eq!(again.id, id, "an idle producer is taken again");
    assert_eq!(again.batch(k, 1).base_sequence, 3);
    drop(b);
}

#[test]
fn the_error_after_a_partial_append_is_not_retryable() {
    let k = |p| Key {
        tenant: 1,
        stream: 2,
        partition: p,
    };
    let batches = vec![(k(0), Vec::new()), (k(1), Vec::new())];
    let e = || SprigError::new(SprigCode::ShardMoved, "moved; retry");
    let none = stopped(e(), &[None, None], &[false, false], &batches);
    assert_eq!(
        none.code(),
        Some(SprigCode::ShardMoved),
        "nothing appended: as it was"
    );
    let part = stopped(e(), &[Some(5), None], &[false, false], &batches);
    assert_eq!(part.code(), Some(SprigCode::PartialCommit));
    assert!(!part.retryable);
    assert!(
        part.message.contains("[0]") && part.message.contains("[1]"),
        "{}",
        part.message
    );
    let unsure = stopped(e(), &[None, None], &[true, false], &batches);
    assert_eq!(
        unsure.code(),
        Some(SprigCode::PartialCommit),
        "one may be in: not retryable"
    );
    assert!(!unsure.retryable);
}
