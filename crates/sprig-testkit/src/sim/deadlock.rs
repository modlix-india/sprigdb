//! Deadlocks across nodes under deterministic simulation (N2 M14, SE43).
//!
//! Three simulated nodes, each with a real lock table on its own simulated
//! clock. Transactions are coordinated on a random node and lock random
//! keys of every node in random order; a lock on another node is a proxy in
//! that node's table carrying the transaction's `GlobalTxn`, as the remote
//! participant (S2) places it. A detector task does what the gateway's
//! `DeadlockPeer` does, on the tenant's home node: every period each node
//! reports its full set of edges, cycles are confirmed edge by edge, and
//! the youngest member's abort goes to its coordinator and to where it
//! waits. With faults on, messages are lost, links are cut one way, nodes
//! pause (they report nothing and answer nothing), and the tenant's home
//! moves (the new home's detector starts empty).
//!
//! Invariants, checked on every seed against the ground truth (every lock
//! table's waits at that moment):
//!
//! 1. No victim outside a real cycle: whenever an abort ends a wait or
//!    dooms a transaction, the victim is in a cycle of the true graph.
//! 2. Every real cycle is broken: with healthy links, no cycle of the true
//!    graph lives longer than 200 ms of simulated time (plus one sampling
//!    period); with faults, every transaction still finishes.
//! 3. Every abort answers 1213 (a deadlock), never a timeout, while the
//!    links are healthy.
//! 4. No transaction waits past the backstop (10 s).
//! 5. No lock is left once every transaction finished.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_engine::locks::detector::{Detector, DetectorConfig};
use sprig_engine::locks::{
    Acquire, Bytes, CrossAbort, Doom, GlobalTxn, LockConfig, LockMode, LockTable, TxnId,
    WaitOutcome,
};
use sprig_engine::txn::hlc::{Clock, CommonClock};

use super::{SimResult, World};
use crate::faults::Node;

/// Proxy ids live far above any id a node gives its own transactions.
const PROXY_BASE: TxnId = 1 << 48;
/// The backstop: a multi-unit transaction's longest lock wait.
const BACKSTOP: Duration = Duration::from_secs(10);
/// The detector's period.
const PERIOD: Duration = Duration::from_millis(50);

/// The workload and the faults.
#[derive(Debug, Clone)]
pub struct DeadlockSimConfig {
    /// Simulated nodes (each leads a unit of the tenant's data).
    pub nodes: usize,
    /// Transactions in the run.
    pub txns: usize,
    /// Keys per node.
    pub keys: usize,
    /// Most locks one transaction takes.
    pub max_locks: usize,
    /// Faults: message loss, one-way cuts, pauses, a home move.
    pub faults: bool,
    /// Chance a message is lost while faults are on.
    pub loss: f64,
}

/// What a run did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DeadlockRunStats {
    /// Transactions committed.
    pub commits: u64,
    /// Transactions that got 1213 (either detector).
    pub deadlocks: u64,
    /// Aborts the detector across nodes landed (a wait ended or a
    /// coordinator doomed).
    pub cross_deadlocks: u64,
    /// Waits that reached the backstop.
    pub timeouts: u64,
    /// The longest life of a cycle in the true graph, in milliseconds.
    pub longest_cycle_ms: u64,
}

struct Shared {
    tables: Vec<Arc<LockTable>>,
    clocks: Vec<CommonClock>,
    next_id: Vec<AtomicU64>,
    next_proxy: AtomicU64,
    /// Links from node i towards the home are cut (one way).
    cut: Vec<AtomicBool>,
    /// Node i is paused: it reports nothing and answers nothing.
    paused: Vec<AtomicBool>,
    home: AtomicUsize,
    /// While true, faults are on (messages lost, cuts, pauses).
    faulty: AtomicBool,
    stats: Mutex<DeadlockRunStats>,
}

impl Shared {
    /// Whether a message between node `a` and the home is delivered.
    fn delivered(&self, world: &World, cfg: &DeadlockSimConfig, a: usize) -> bool {
        if self.paused[a].load(Ordering::Relaxed) {
            return false;
        }
        if !self.faulty.load(Ordering::Relaxed) {
            return true;
        }
        let home = self.home.load(Ordering::Relaxed);
        if a != home && self.cut[a].load(Ordering::Relaxed) {
            return false;
        }
        !world.rng().chance(cfg.loss)
    }

    /// The true wait-for graph over every table, by cluster-wide identity.
    fn truth(&self) -> HashMap<GlobalTxn, Vec<GlobalTxn>> {
        let mut g: HashMap<GlobalTxn, Vec<GlobalTxn>> = HashMap::new();
        for t in &self.tables {
            for (w, h) in t.waits_for() {
                g.entry(t.global(w)).or_default().push(t.global(h));
            }
        }
        g
    }
}

/// Whether `x` is on a cycle of `g`.
fn on_cycle(g: &HashMap<GlobalTxn, Vec<GlobalTxn>>, x: GlobalTxn) -> bool {
    let mut seen = HashSet::new();
    let mut stack = vec![x];
    while let Some(t) = stack.pop() {
        for h in g.get(&t).map_or(&[][..], Vec::as_slice) {
            if *h == x {
                return true;
            }
            if seen.insert(*h) {
                stack.push(*h);
            }
        }
    }
    false
}

/// The members of `g` that are on some cycle.
fn cycle_members(g: &HashMap<GlobalTxn, Vec<GlobalTxn>>) -> HashSet<GlobalTxn> {
    g.keys().copied().filter(|t| on_cycle(g, *t)).collect()
}

fn key(node: usize, k: usize) -> Bytes {
    Bytes::from(format!("n{node}/k{k:03}"))
}

enum End {
    Committed,
    Deadlock,
    TimedOut(Duration),
}

/// One transaction coordinated on `home`.
async fn transaction(world: World, sh: Arc<Shared>, cfg: DeadlockSimConfig, n: usize) {
    let rng = world.rng().fork();
    let home = rng.index(cfg.nodes);
    let id = sh.next_id[home].fetch_add(1, Ordering::Relaxed);
    let home_t = sh.tables[home].clone();
    let count = 2 + rng.index(cfg.max_locks.saturating_sub(1).max(1));
    let mut steps: Vec<(usize, usize)> = Vec::new();
    while steps.len() < count {
        let s = (rng.index(cfg.nodes), rng.index(cfg.keys));
        if !steps.contains(&s) {
            steps.push(s);
        }
    }
    // One proxy per node the transaction locks on (as S2 must: two proxies
    // of one transaction in one table would hide a cycle from both
    // detectors).
    let mut proxies: Vec<(usize, TxnId)> = Vec::new();
    let mut end = End::Committed;
    let writes = Arc::new(AtomicUsize::new(0));
    for (node, k) in steps {
        world
            .sleep(rng.duration(Duration::ZERO, Duration::from_millis(20)))
            .await;
        if home_t.doom_of(id) == Some(Doom::Deadlock) {
            end = End::Deadlock;
            break;
        }
        let (table, lid) = if node == home {
            (home_t.clone(), id)
        } else if let Some((_, p)) = proxies.iter().find(|(n, _)| *n == node) {
            (sh.tables[node].clone(), *p)
        } else {
            home_t.mark_distributed(id, None);
            let p = sh.next_proxy.fetch_add(1, Ordering::Relaxed);
            let t = sh.tables[node].clone();
            t.mark_distributed(p, Some(home_t.global(id)));
            proxies.push((node, p));
            (t, p)
        };
        let mode = if rng.chance(0.2) {
            LockMode::Shared
        } else {
            LockMode::Exclusive
        };
        match table.acquire(lid, &writes, &key(node, k), mode, true, true) {
            Acquire::Granted { .. } => {}
            Acquire::Deadlock => {
                end = End::Deadlock;
                break;
            }
            Acquire::Wait(w) => {
                let started = world.elapsed();
                match w.wait(Some(BACKSTOP)).await {
                    WaitOutcome::Granted => {}
                    WaitOutcome::Deadlock => {
                        // Ended by the local detector or by an abort across
                        // nodes: either way, 1213.
                        end = End::Deadlock;
                        break;
                    }
                    WaitOutcome::TimedOut => {
                        end = End::TimedOut(world.elapsed().saturating_sub(started));
                        break;
                    }
                    WaitOutcome::Interrupted(_) => {
                        world.fail(format!("txn {n}: interrupted"));
                        break;
                    }
                }
            }
            other => {
                world.fail(format!("txn {n}: unexpected {other:?}"));
                break;
            }
        }
    }
    if matches!(end, End::Committed) && home_t.doom_of(id) == Some(Doom::Deadlock) {
        end = End::Deadlock;
    }
    // Commit or roll back: every lock goes, here and through the proxies.
    home_t.release_all(id);
    for (node, p) in proxies {
        sh.tables[node].release_all(p);
    }
    let mut st = sh
        .stats
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match end {
        End::Committed => st.commits += 1,
        End::Deadlock => st.deadlocks += 1,
        End::TimedOut(waited) => {
            st.timeouts += 1;
            if waited > BACKSTOP + PERIOD {
                world.fail(format!("txn {n}: waited {waited:?}, past the backstop"));
            }
            if !sh.faulty.load(Ordering::Relaxed) && !cfg.faults {
                world.fail(format!("txn {n}: timed out with healthy links"));
            }
        }
    }
    world.record(format!("txn {n} on n{home} done"));
}

/// The detector loop (the home's `DeadlockPeer`), with the ground truth
/// checks. Stops when `done` is set.
async fn detector(world: World, sh: Arc<Shared>, cfg: DeadlockSimConfig, done: Arc<AtomicBool>) {
    let dcfg = DetectorConfig::default();
    let mut det = Detector::new(dcfg);
    let mut epoch = 0u64;
    let mut cycle_since: HashMap<GlobalTxn, Duration> = HashMap::new();
    let mut home = sh.home.load(Ordering::Relaxed);
    while !done.load(Ordering::Relaxed) {
        world.sleep(PERIOD).await;
        epoch += 1;
        // A home move: the new home's detector starts empty.
        let h = sh.home.load(Ordering::Relaxed);
        if h != home {
            home = h;
            det = Detector::new(dcfg);
            world.record(format!("detector moved to n{home}"));
        }
        let now = sh.clocks[home].now_ms();
        for (i, t) in sh.tables.iter().enumerate() {
            let edges = t.remote_edges(PERIOD);
            if sh.delivered(&world, &cfg, i) {
                det.report(i as u64 + 1, epoch, edges, now);
            }
        }
        let tables = sh.tables.clone();
        let world2 = world.clone();
        let sh2 = sh.clone();
        let cfg2 = cfg.clone();
        let aborts = det.resolve(now, |e| {
            let i = usize::try_from(e.node - 1).unwrap_or(0);
            sh2.delivered(&world2, &cfg2, i) && tables[i].confirm_wait(&e.waiter, &e.holder)
        });
        for a in aborts {
            for n in a.abort_nodes() {
                let i = usize::try_from(n - 1).unwrap_or(0);
                if !sh.delivered(&world, &cfg, i) {
                    continue;
                }
                // The ground truth just before the abort lands.
                let truth = sh.truth();
                let r = sh.tables[i].abort_cross_node(&a.victim);
                if matches!(r, CrossAbort::WaitEnded | CrossAbort::Doomed) {
                    if !on_cycle(&truth, a.victim) {
                        world.fail(format!(
                            "victim {:?} aborted on n{n} outside a real cycle",
                            a.victim
                        ));
                    }
                    let mut st = sh
                        .stats
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    st.cross_deadlocks += 1;
                }
            }
        }
        // How long each true cycle has lived.
        let members = cycle_members(&sh.truth());
        let at = world.elapsed();
        cycle_since.retain(|t, _| members.contains(t));
        let mut members: Vec<GlobalTxn> = members.into_iter().collect();
        members.sort_by_key(GlobalTxn::age_key);
        for m in &members {
            let since = *cycle_since.entry(*m).or_insert(at);
            let lived = at.saturating_sub(since);
            let mut st = sh
                .stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let ms = u64::try_from(lived.as_millis()).unwrap_or(u64::MAX);
            st.longest_cycle_ms = st.longest_cycle_ms.max(ms);
            if !cfg.faults && lived > Duration::from_millis(200) + PERIOD {
                world.fail(format!(
                    "a cycle through {m:?} lived {lived:?} with healthy links"
                ));
            }
        }
    }
}

/// The fault schedule: cuts, pauses and a home move at random times, then
/// healed.
async fn faults(world: World, sh: Arc<Shared>, cfg: DeadlockSimConfig, done: Arc<AtomicBool>) {
    let rng = world.rng().fork();
    sh.faulty.store(true, Ordering::Relaxed);
    let mut moved = false;
    while !done.load(Ordering::Relaxed) {
        world
            .sleep(rng.duration(Duration::from_millis(50), Duration::from_millis(400)))
            .await;
        let i = rng.index(cfg.nodes);
        match rng.below(4) {
            0 => {
                sh.cut[i].store(true, Ordering::Relaxed);
                world.record(format!("cut n{i} -> home"));
            }
            1 => {
                sh.paused[i].store(true, Ordering::Relaxed);
                world.record(format!("pause n{i}"));
            }
            2 if !moved => {
                moved = true;
                let to = (sh.home.load(Ordering::Relaxed) + 1) % cfg.nodes;
                sh.home.store(to, Ordering::Relaxed);
                world.record(format!("home -> n{to}"));
            }
            _ => {
                for j in 0..cfg.nodes {
                    sh.cut[j].store(false, Ordering::Relaxed);
                    sh.paused[j].store(false, Ordering::Relaxed);
                }
                world.record("heal");
            }
        }
    }
}

/// Runs one seed.
///
/// # Errors
/// The first invariant broken.
pub async fn run(world: &World, cfg: &DeadlockSimConfig) -> Result<DeadlockRunStats, String> {
    let node_clock = |i: usize| world.clock(&Node::from(format!("n{i}").as_str()));
    let tables: Vec<Arc<LockTable>> = (0..cfg.nodes)
        .map(|i| {
            let t = Arc::new(LockTable::with_clock(
                LockConfig::default(),
                Arc::new(CommonClock(node_clock(i))),
            ));
            t.set_node(i as u64 + 1);
            t
        })
        .collect();
    let sh = Arc::new(Shared {
        tables,
        clocks: (0..cfg.nodes).map(|i| CommonClock(node_clock(i))).collect(),
        next_id: (0..cfg.nodes).map(|_| AtomicU64::new(1)).collect(),
        next_proxy: AtomicU64::new(PROXY_BASE),
        cut: (0..cfg.nodes).map(|_| AtomicBool::new(false)).collect(),
        paused: (0..cfg.nodes).map(|_| AtomicBool::new(false)).collect(),
        home: AtomicUsize::new(0),
        faulty: AtomicBool::new(false),
        stats: Mutex::new(DeadlockRunStats::default()),
    });
    let done = Arc::new(AtomicBool::new(false));
    let det = world.spawn(
        "detector",
        detector(world.clone(), sh.clone(), cfg.clone(), done.clone()),
    );
    let fl = cfg.faults.then(|| {
        world.spawn(
            "faults",
            faults(world.clone(), sh.clone(), cfg.clone(), done.clone()),
        )
    });
    let mut txns = Vec::new();
    for n in 0..cfg.txns {
        world
            .sleep(
                world
                    .rng()
                    .duration(Duration::ZERO, Duration::from_millis(30)),
            )
            .await;
        txns.push(world.spawn(
            &format!("txn{n}"),
            transaction(world.clone(), sh.clone(), cfg.clone(), n),
        ));
    }
    for t in txns {
        let _ = t.await;
    }
    done.store(true, Ordering::Relaxed);
    let _ = det.await;
    if let Some(f) = fl {
        let _ = f.await;
    }
    for (i, t) in sh.tables.iter().enumerate() {
        if t.key_count() != 0 || t.gap_count() != 0 {
            return Err(format!("n{i} leaked locks"));
        }
        if t.has_distributed() {
            return Err(format!("n{i} still lists a distributed transaction"));
        }
    }
    let failures = world.failures();
    if let Some(f) = failures.first() {
        return Err(f.clone());
    }
    let st = sh
        .stats
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    Ok(st)
}

/// [`run`] as a simulator body.
///
/// # Errors
/// As [`run`].
pub async fn body(world: World, cfg: DeadlockSimConfig) -> SimResult {
    run(&world, &cfg).await.map(drop).map_err(Into::into)
}
