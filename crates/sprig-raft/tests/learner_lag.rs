//! A standby learner in another DC (SE2103): three voters and a learner
//! whose frames to and from the others wait 30 ms one way, over an
//! in-process network, with real threads and clocks.
//!
//! - The learner's own lag measure (`Node::lead_lag`) stays small while
//!   it hears its leader, and rises with time once it is cut off, read
//!   from the learner alone.
//! - Bounded reads on it (`nearest`, as M8's reader sessions) are never
//!   older than the bound; cut off, it serves them until the bound passes
//!   and then answers 39110, never an older answer; healed, it serves them
//!   again.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::missing_panics_doc,
    clippy::many_single_char_names
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::time::SystemClock;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::SyncMode;
use sprig_engine::reads::{self, ReadMode, ReadPolicy};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{Engine, EngineConfig, StoreKind, UnitId};
use sprig_raft::transport::delay::DelayTransport;
use sprig_raft::{
    EngineLogStore, EngineNode, EngineNodeOptions, MemNetwork, RaftConfig, Transport,
};

const TENANT: u64 = 6161;
const VOTERS: [u64; 3] = [1, 2, 3];
const LEARNER: u64 = 4;
const ONE_WAY: Duration = Duration::from_millis(30);
const WAIT: Duration = Duration::from_secs(20);
const BOUND: Duration = Duration::from_millis(500);

fn cfg() -> RaftConfig {
    RaftConfig {
        tick: Duration::from_millis(10),
        lease: Duration::from_millis(90),
        lease_margin: Duration::from_millis(10),
        liveness_interval: Duration::from_millis(30),
        liveness_timeout: Duration::from_secs(2),
        election_ticks: 150,
        static_voters: VOTERS.to_vec(),
        ..RaftConfig::default()
    }
}

fn key(i: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard: 0,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&i.to_be_bytes());
    k
}

struct Replica {
    engine: Engine,
    node: EngineNode,
    thread: Option<std::thread::JoinHandle<()>>,
}

struct Cluster {
    dir: PathBuf,
    net: Arc<MemNetwork>,
    replicas: BTreeMap<u64, Replica>,
    rt: tokio::runtime::Runtime,
}

fn until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

impl Cluster {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("sprig-lag-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mut c = Cluster {
            dir,
            net: MemNetwork::new(),
            replicas: BTreeMap::new(),
            rt,
        };
        for id in VOTERS.into_iter().chain([LEARNER]) {
            c.start(id);
        }
        c
    }

    /// Node `from`'s transport, its frames to or from the learner delayed.
    fn transport(&self, from: u64) -> Arc<dyn Transport> {
        DelayTransport::new(
            self.net.transport(from),
            self.rt.handle().clone(),
            move |to| {
                if from == LEARNER || to == LEARNER {
                    ONE_WAY
                } else {
                    Duration::ZERO
                }
            },
        )
    }

    fn start(&mut self, id: u64) {
        let d = self.dir.join(format!("n{id}"));
        let mut ec = EngineConfig::new(d.join("engine"));
        ec.store = StoreKind::Rocks;
        ec.checkpoint_interval = Duration::ZERO;
        ec.log.sync = SyncMode::Off;
        ec.replicated = true;
        let engine = Engine::open(ec).unwrap();
        let store = EngineLogStore::open(d.join("raft"), SyncMode::Off, None).unwrap();
        let node = EngineNode::open(
            &engine,
            EngineNodeOptions {
                id,
                config: cfg(),
                store,
                transport: self.transport(id),
                clock: Arc::new(SystemClock),
                seed: id,
                observer: None,
                inline_roles: false,
            },
        )
        .unwrap();
        self.net.register(node.node());
        let thread = Some(node.spawn().unwrap());
        self.replicas.insert(
            id,
            Replica {
                engine,
                node,
                thread,
            },
        );
    }

    fn leader(&self, unit: UnitId) -> u64 {
        until("a leader", || {
            self.replicas
                .iter()
                .find(|(_, r)| r.engine.leader_epoch(unit) > 0)
                .map(|(id, _)| *id)
        })
    }

    fn add_learner(&self, unit: UnitId) {
        use sprig_raft::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
        until("the learner added", || {
            let l = self.leader(unit);
            let mut s = ConfChangeSingle::default();
            s.set_change_type(ConfChangeType::AddLearnerNode);
            s.node_id = LEARNER;
            let mut cc = ConfChangeV2::default();
            cc.mut_changes().push(s);
            let slot = self.replicas[&l]
                .node
                .node()
                .change_membership(unit.0, cc)
                .ok()?;
            slot.wait_timeout(WAIT)?.ok()
        });
    }

    /// Commits `k -> v` on the leader, retrying.
    fn put(&self, unit: UnitId, k: &[u8], v: &[u8]) {
        until("an acknowledged commit", || {
            let l = self.leader(unit);
            let e = &self.replicas[&l].engine;
            let mut t = e.begin(TxnOptions::default()).ok()?;
            t.put(k.to_vec(), Bytes::copy_from_slice(v)).ok()?;
            t.commit().ok()?.wait().ok()
        });
    }

    fn lag(&self, unit: UnitId) -> Option<Duration> {
        self.replicas[&LEARNER].node.node().lead_lag(unit.0)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let ids: Vec<u64> = self.replicas.keys().copied().collect();
        for id in ids {
            let mut r = self.replicas.remove(&id).unwrap();
            self.net.unregister(id);
            r.node.close();
            if let Some(t) = r.thread.take() {
                t.join().unwrap();
            }
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn nearest() -> ReadPolicy {
    ReadPolicy::new(
        ReadMode::Bounded { max_lag: BOUND },
        Duration::from_millis(20),
        0,
    )
}

/// The counter's value read on the learner under `nearest`.
fn read(e: &Engine) -> sprig_common::Result<u64> {
    reads::sync_scope(nearest(), || {
        let mut t = e.begin(TxnOptions::default())?;
        Ok(t.get_snapshot(&key(1))?.map_or(0, |v| {
            u64::from_be_bytes(v.as_ref().try_into().unwrap_or([0; 8]))
        }))
    })
}

/// Writes of the counter: (acknowledged at, value).
type Acks = Arc<Mutex<Vec<(Instant, u64)>>>;

/// The newest value acknowledged at or before `at`.
fn newest_by(acks: &Acks, at: Instant) -> u64 {
    acks.lock()
        .unwrap()
        .iter()
        .filter(|(t, _)| *t <= at)
        .map(|(_, v)| *v)
        .max()
        .unwrap_or(0)
}

/// (i) Healthy: bounded reads on the learner never older than the bound;
/// its lag small.
fn healthy_phase(c: &Cluster, e: &Engine, acks: &Acks, unit: UnitId) {
    let (mut served, mut older, mut max_lag) = (0u64, 0u64, Duration::ZERO);
    let healthy_until = Instant::now() + Duration::from_secs(4);
    while Instant::now() < healthy_until {
        let start = Instant::now();
        if let Ok(v) = read(e) {
            served += 1;
            let floor = start.checked_sub(BOUND).map_or(0, |t| newest_by(acks, t));
            if v < floor {
                older += 1;
                eprintln!("healthy read {v} older than {floor}");
            }
        }
        if let Some(l) = c.lag(unit) {
            max_lag = max_lag.max(l);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    eprintln!("healthy: {served} bounded reads served, {older} older; max learner lag {max_lag:?}");
    assert!(served >= 300, "{served} bounded reads served");
    assert_eq!(older, 0, "bounded reads older than the bound");
    assert!(
        max_lag < Duration::from_millis(400),
        "learner lag {max_lag:?} while healthy"
    );
}

/// (ii) Cut off: served only within the bound, then 39110, never older;
/// the learner's lag rises with time, read from the learner alone.
fn cut_phase(c: &Cluster, e: &Engine, acks: &Acks, unit: UnitId) {
    c.net.isolate(LEARNER, true);
    let cut = Instant::now();
    let reader = {
        let (e, acks) = (e.clone(), Arc::clone(acks));
        std::thread::spawn(move || {
            // Until three reads that started past the bound have answered
            // (each may wait for an exact barrier first), 20 s at most.
            let late = cut + BOUND + Duration::from_millis(50);
            let mut out = Vec::new();
            while cut.elapsed() < Duration::from_secs(20)
                && out.iter().filter(|(s, _, _)| *s > late).count() < 3
            {
                let start = Instant::now();
                let r = read(&e);
                let took = start.elapsed();
                eprintln!(
                    "cut read at +{:?} took {took:?}: {:?}",
                    start - cut,
                    r.as_ref().map_err(sprig_common::SprigError::code)
                );
                out.push((start, took, r.map_err(|x| x.code())));
                std::thread::sleep(Duration::from_millis(10));
            }
            let out: Vec<_> = out.into_iter().map(|(s, _, r)| (s, r)).collect();
            let older = out
                .iter()
                .filter(|(start, r)| {
                    r.as_ref().is_ok_and(|v| {
                        *v < start.checked_sub(BOUND).map_or(0, |t| newest_by(&acks, t))
                    })
                })
                .count();
            (out, older)
        })
    };
    std::thread::sleep(Duration::from_millis(200));
    let (t1, l1) = (Instant::now(), c.lag(unit).expect("lag after the cut"));
    std::thread::sleep(Duration::from_millis(1_200));
    let (t2, l2) = (Instant::now(), c.lag(unit).expect("lag after the cut"));
    let slope = (l2.as_secs_f64() - l1.as_secs_f64()) / (t2 - t1).as_secs_f64();
    eprintln!(
        "cut: lag {l1:?} -> {l2:?} over {:?}, slope {slope:.3}",
        t2 - t1
    );
    assert!(
        (0.95..=1.05).contains(&slope),
        "lag slope {slope} while cut off"
    );
    assert!(
        l2 >= (t2 - cut).saturating_sub(ONE_WAY + Duration::from_millis(50)),
        "lag {l2:?}"
    );
    let (out, older) = reader.join().unwrap();
    let late = cut + BOUND + Duration::from_millis(50);
    let late_served = out
        .iter()
        .filter(|(start, r)| *start > late && r.is_ok())
        .count();
    let late_refused = out
        .iter()
        .filter(|(start, r)| *start > late && *r == Err(Some(sprig_common::SprigCode::ShardMoved)))
        .count();
    let early_served = out
        .iter()
        .filter(|(start, r)| *start <= late && r.is_ok())
        .count();
    eprintln!(
        "cut: {} reads, {early_served} served within the bound, {late_served} served after it, {late_refused} refused with 39110 after it, {older} older",
        out.len()
    );
    assert_eq!(older, 0, "reads older than the bound while cut off");
    assert_eq!(late_served, 0, "reads served past the bound while cut off");
    assert!(late_refused > 0, "no 39110 past the bound");
    assert!(
        out.iter()
            .filter(|(start, _)| *start > late)
            .all(|(_, r)| *r == Err(Some(sprig_common::SprigCode::ShardMoved))),
        "an answer past the bound other than 39110: {:?}",
        out.iter()
            .filter(|(start, _)| *start > late)
            .map(|(_, r)| *r)
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_far_learner_measures_its_lag_and_serves_bounded_reads_within_the_bound() {
    let c = Arc::new(Cluster::new("far-learner"));
    let unit = Engine::unit_of_tenant(TENANT);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    c.put(unit, &key(1), &0u64.to_be_bytes());
    c.add_learner(unit);
    until("the learner's first lag", || c.lag(unit));

    // A writer: the counter every 5 ms.
    let acks: Acks = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (c, acks, stop) = (Arc::clone(&c), Arc::clone(&acks), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut i = 1u64;
            while !stop.load(Ordering::Relaxed) {
                let l = c.leader(unit);
                let e = &c.replicas[&l].engine;
                let ok = e.begin(TxnOptions::default()).ok().and_then(|mut t| {
                    t.put(key(1), Bytes::copy_from_slice(&i.to_be_bytes()))
                        .ok()?;
                    t.commit().ok()?.wait().ok()
                });
                if ok.is_some() {
                    acks.lock().unwrap().push((Instant::now(), i));
                    i += 1;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        })
    };

    let e = c.replicas[&LEARNER].engine.clone();
    healthy_phase(&c, &e, &acks, unit);
    cut_phase(&c, &e, &acks, unit);
    // (iii) Healed: served again within 5 s, and the lag comes back down.
    c.net.isolate(LEARNER, false);
    let healed = Instant::now();
    until("bounded reads again", || read(&e).ok());
    assert!(
        healed.elapsed() < Duration::from_secs(5),
        "{:?}",
        healed.elapsed()
    );
    until("the lag back under 400 ms", || {
        c.lag(unit).filter(|l| *l < Duration::from_millis(400))
    });
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
}

/// The lead's cases (17 Dec, SE2103): the unit quiesces; then its
/// leader's frames stop reaching the other voters (one way, or both ways),
/// and the learner hears only the old leader's node. The voters elect a
/// new leader, which writes. The learner, cut off from it, must read its
/// lag rising at the pace of time from the new leader's first acknowledged
/// write, never near 0 because the old leader's node still talks to it.
#[test]
fn a_learner_left_with_a_deposed_quiesced_leader_reads_its_lag_rising() {
    deposed_case("deposed-quiesced", false);
}

/// The same, the old leader cut from the voters both ways: it never hears
/// of the new term, so only the quorum it no longer hears stops its
/// repeated quiesce notices.
#[test]
fn a_learner_left_with_a_cut_off_quiesced_leader_reads_its_lag_rising() {
    deposed_case("cutoff-quiesced", true);
}

fn deposed_case(name: &str, two_way: bool) {
    let c = Cluster::new(name);
    let unit = Engine::unit_of_tenant(TENANT);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    c.put(unit, &key(1), &0u64.to_be_bytes());
    c.add_learner(unit);
    c.put(unit, &key(1), &1u64.to_be_bytes());
    until("the learner's first lag", || c.lag(unit));
    let st = |id: u64| c.replicas[&id].node.node().status(unit.0);
    let old = c.leader(unit);
    until("the unit quiesced on its leader and the learner", || {
        (st(old)?.quiesced && st(LEARNER)?.quiesced).then_some(())
    });
    let old_term = st(old).unwrap().term;
    std::thread::sleep(Duration::from_secs(1));
    let idle = c.lag(unit).expect("an idle learner's lag");
    println!("idle: lag {idle:?}");
    assert!(idle < Duration::from_secs(1), "idle lag {idle:?}");

    let others: Vec<u64> = VOTERS.into_iter().filter(|v| *v != old).collect();
    for v in &others {
        c.net.set_cut(old, *v, true);
        c.net.set_cut(*v, old, two_way);
        c.net.set_cut(LEARNER, *v, true);
        c.net.set_cut(*v, LEARNER, true);
    }
    let new = until("a new leader", || {
        others
            .iter()
            .copied()
            .find(|v| st(*v).is_some_and(|s| s.is_leader && s.term > old_term))
    });
    let e = &c.replicas[&new].engine;
    let first = until("a write acknowledged by the new leader", || {
        let mut t = e.begin(TxnOptions::default()).ok()?;
        t.put(key(1), Bytes::copy_from_slice(&2u64.to_be_bytes()))
            .ok()?;
        t.commit().ok()?.wait().ok()?;
        Some(Instant::now())
    });
    let mut samples = Vec::new();
    while first.elapsed() < Duration::from_secs(3) {
        let since = first.elapsed();
        samples.push((since, c.lag(unit)));
        std::thread::sleep(Duration::from_millis(100));
    }
    let worst = samples
        .iter()
        .map(|(since, l)| since.saturating_sub(l.unwrap_or(Duration::MAX)))
        .max()
        .unwrap();
    let (s0, l0) = (samples[0].0, samples[0].1.unwrap_or(Duration::MAX));
    let (s1, l1) = samples
        .last()
        .map(|(s, l)| (*s, l.unwrap_or(Duration::MAX)))
        .unwrap();
    let slope = (l1.as_secs_f64() - l0.as_secs_f64()) / s1.saturating_sub(s0).as_secs_f64();
    println!(
        "deposed (two way {two_way}): n{old} -> n{new}, {} samples, worst under-read {worst:?}, lag {l0:?} -> {l1:?}, slope {slope:.3}",
        samples.len()
    );
    // Under-read: at most a turn and a one-way trip of the old leader's
    // last notice after the new leader took over.
    assert!(
        worst <= Duration::from_millis(100),
        "the learner's lag read low by {worst:?} after a new leader's first write: {samples:?}"
    );
    assert!(
        (0.95..=1.05).contains(&slope),
        "lag slope {slope} while left with a deposed leader"
    );
    for v in &others {
        c.net.set_cut(old, *v, false);
        c.net.set_cut(*v, old, false);
        c.net.set_cut(LEARNER, *v, false);
        c.net.set_cut(*v, LEARNER, false);
    }
    until("the lag back under 1 s", || {
        c.lag(unit).filter(|l| *l < Duration::from_secs(1))
    });
}
