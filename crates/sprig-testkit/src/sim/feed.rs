//! A tenant's change feed under deterministic simulation (N2 M17 step 7,
//! SE1945): the merged feed of [`sprig_streams::changes::feed`] read while
//! [`super::shards`] splits the tenant's table, splits a shard again and
//! merges the halves back, on three replicated nodes under kills,
//! partitions, slow links, pauses, clock skew and leadership transfers.
//!
//! Every node incarnation opens a change log on its engine before its Raft
//! node starts (as a gateway does), so each replica writes its own log at
//! apply, and a replica rebuilt from a unit snapshot gets the unit's log
//! files with it. A tailer reads the feed while the run goes: on one node
//! at a time, from its last place, switching nodes when its node dies or
//! at random (a resume on another replica). Once the shard checks pass and
//! every replica converged, a fence write on each serving unit moves every
//! unit's resolved timestamp past the history, and the checks run:
//!
//! 1. **The feed equals the history.** Read from the oldest change on a
//!    node, every committed version of the tenant's rows with a commit
//!    timestamp below the first fence (the union over every unit's store:
//!    a split's copies carry the same versions) comes exactly once, under
//!    its logical key (shard 0), with its value; nothing else comes.
//! 2. **In order, transactions whole.** Merge keys `(cts, unit, txn, seq)`
//!    strictly increase, so each transaction's changes are together.
//! 3. **Any place resumes the rest.** Opened after a random change's place
//!    (on a random running node, its token round-tripped), the feed gives
//!    exactly the changes after it.
//! 4. **The tail saw the same feed.** What the tailer read across node
//!    switches and splits equals the full read, change for change.
//!
//! **SE1950, fixed by SE2006:** a merge on a node that led a unit used to
//! raise that unit's frontier to the node's visible timestamp; once the
//! unit's leadership moved to a node whose clock hadn't seen that
//! timestamp, the new leader could commit below it, after readers passed
//! it (about one seed in 3,000 failed check 4 so). Frontiers now come only
//! from each unit's log: its commits and the closed timestamps its leaders
//! write there when a reader asks. The `feed-m12` suite
//! ([`FeedSimConfig::leader_moves`]) adds clock offsets to the plan and,
//! after the workload, a probe: one node, its clock 1.5 s ahead, leads
//! every unit but one and reads the feed while another unit's leadership
//! moves to a node whose clock is right, which then writes it in turns
//! with the unit led elsewhere. 5. **The probe read the same feed**: from
//! its start, change for change, as the full read.
//!
//! **SE2161, the `feed-reopen` suite** ([`FeedSimConfig::reopened`]): each
//! node keeps one change log across its restarts, opened where a gateway
//! opens it (its Raft node open, not yet running), flushed as it runs. The
//! store comes back empty (an in-memory store), so every restart cuts the
//! log back and the Raft log gives the records again. Half of the
//! restarts' first opens fail part-way and are tried again while the node
//! runs, as a gateway does: a failed open once left its files cut behind
//! a manifest that still named the cut records, and the retry never got
//! them again (a transfer came half in a stream after a restart).
//!
//! Commits across units aren't in the workload: a commit across replicated
//! units waits on the calling thread, which the simulator's single thread
//! can't afford ([`super::shards::ShardSimConfig::two_rows`]); the merge's
//! frontier rule for them has unit tests in `sprig-streams`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_engine::keys::{self, KeyPrefix, kind};
use sprig_engine::shards;
use sprig_engine::store::{Cf, IterOpts};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{Engine, UnitId};
use sprig_raft::NodeId;
use sprig_streams::changes::feed::{FeedChange, FeedPos, FeedStart, TenantFeed};
use sprig_streams::changes::merge::{MergeConfig, MergeKey};
use sprig_streams::changes::{ChangeConfig, ChangeLog};

use super::raft::name;
use super::shards::{OnOpen, ShardCluster, ShardSimConfig, TENANT};
use super::{FaultKind, FaultPlan, NodeState, PlannedFault, SimError, SimRng, World};

/// The object the fence writes go to (the shard suite uses 1 and 2).
const FENCE: u32 = 3;
/// The object SE1950's probe writes to.
const PROBE: u32 = 4;
/// How far ahead the probe sets its reading node's clock.
const PROBE_AHEAD_MS: i64 = 1500;

/// The suite's shape: the shard suite's, and how many resumes to check.
#[derive(Debug, Clone)]
pub struct FeedSimConfig {
    /// The cluster, workload and faults.
    pub shards: ShardSimConfig,
    /// Places resumed from at the end.
    pub resumes: usize,
    /// Clock offsets added to the shard suite's plan: a node's wall clock
    /// set 50 to 400 ms ahead or behind for 2 to 8 s each (0: the shard
    /// suite's plan as it is). Leaderships then move between clocks that
    /// disagree, as in SE1950.
    pub offsets: usize,
    /// After the workload, SE1950's probe (see the module docs).
    pub probe: bool,
    /// Each node keeps one change log across its restarts, opened where a
    /// gateway opens it (once its Raft node is open, before it runs) and
    /// flushed every 20 to 100 ms while it runs (SE2161). Off: every
    /// incarnation opens a new one before its Raft node opens.
    pub reopen: bool,
    /// With `reopen`, the chance that a restart's first open of the change
    /// log fails part-way (the highest unit's first segment file can't be
    /// opened); it is opened again 50 to 1,500 ms later, while the node
    /// runs and its store replays, as a gateway tries again (SE2161).
    pub open_faults: f64,
}

impl Default for FeedSimConfig {
    fn default() -> Self {
        Self {
            shards: ShardSimConfig::default(),
            resumes: 8,
            offsets: 0,
            probe: false,
            reopen: false,
            open_faults: 0.0,
        }
    }
}

impl FeedSimConfig {
    /// SE1950's suite (`feed-m12`): the default run with six clock offsets
    /// in its plan, and the probe after the workload.
    #[must_use]
    pub fn leader_moves() -> Self {
        Self {
            offsets: 6,
            probe: true,
            ..Self::default()
        }
    }

    /// SE2161's suite (`feed-reopen`): the default run with every node's
    /// change log kept across its restarts, and half of the restarts'
    /// first opens failing part-way and tried again later.
    #[must_use]
    pub fn reopened() -> Self {
        Self {
            shards: ShardSimConfig {
                plain: true,
                ..ShardSimConfig::default()
            },
            reopen: true,
            open_faults: 0.5,
            ..Self::default()
        }
    }
}

/// What a run did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FeedRunStats {
    /// Runs whose probe ran (SE1950).
    pub probes: u64,
    /// Changes the probes read.
    pub probe_changes: u64,
    /// Changes the full read gave.
    pub changes: u64,
    /// Runs whose feed was merged (the tenant split).
    pub merged: u64,
    /// Units the full read's changes came from.
    pub units: u64,
    /// Resumes checked.
    pub resumes: u64,
    /// Changes the tailer read while the run went.
    pub tail_changes: u64,
    /// Times the tailer opened the feed (its first open and every resume).
    pub tail_opens: u64,
    /// Change logs opened again on a node's restart (`reopen`).
    pub reopens: u64,
    /// First opens that failed part-way (`open_faults`).
    pub failed_opens: u64,
    /// Opens tried again after a failed one, and opened.
    pub retried_opens: u64,
}

impl FeedRunStats {
    /// Adds another run's numbers.
    pub fn add(&mut self, s: &FeedRunStats) {
        self.probes += s.probes;
        self.probe_changes += s.probe_changes;
        self.changes += s.changes;
        self.merged += s.merged;
        self.units += s.units;
        self.resumes += s.resumes;
        self.tail_changes += s.tail_changes;
        self.tail_opens += s.tail_opens;
        self.reopens += s.reopens;
        self.failed_opens += s.failed_opens;
        self.retried_opens += s.retried_opens;
    }
}

/// A change as the checks compare it: merge key, logical key, value.
type Seen = (MergeKey, Vec<u8>, Option<Vec<u8>>);

/// Versions by logical key and commit timestamp: the value, `None` for a
/// delete.
type Versions = BTreeMap<(Vec<u8>, u64), Option<Vec<u8>>>;

fn seen(c: &FeedChange) -> Seen {
    (c.key, c.change.key.clone(), c.change.value.clone())
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The hook that opens each node's kept change log (`reopen`) once its
/// Raft node is open: on a restart, with chance `faults`, the first open
/// fails part-way and is tried again 50 to 1,500 ms later while the node
/// runs (if it still runs the same incarnation).
fn reopen_hook(world: &World, logs: Logs, opens: Opens, faults: f64) -> OnOpen {
    let w = world.clone();
    OnOpen(Arc::new(
        move |id: NodeId, inc: u64, e: &Engine, dir: &Path| {
            let cdir = dir.parent().unwrap_or(dir).join("changes");
            let away = dir.parent().unwrap_or(dir).join("changes.away");
            // A fault an earlier incarnation left (it died before its retry).
            unblock(&cdir, &away);
            let rng = SimRng::new(w.seed() ^ (id << 40) ^ inc.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let fault = inc > 0 && rng.chance(faults) && block(&cdir, &away);
            if inc > 0 {
                lock(&opens).0 += 1;
            }
            let opened = ChangeLog::open(e, &cdir, ChangeConfig::default());
            if fault {
                unblock(&cdir, &away);
            }
            match opened {
                Ok(log) => {
                    lock(&logs).insert(id, (inc, log));
                }
                Err(err) if fault => {
                    lock(&logs).remove(&id);
                    lock(&opens).1 += 1;
                    w.record(format!(
                        "feed: n{id}#{inc}'s change log failed to open (a fault): {:?}",
                        err.code()
                    ));
                    let (e, logs, opens, w2) =
                        (e.clone(), Arc::clone(&logs), Arc::clone(&opens), w.clone());
                    let wait = Duration::from_millis(rng.range(50..1500));
                    w.spawn("feed: change log opened again", async move {
                        tokio::time::sleep(wait).await;
                        let node = name(id);
                        if w2.net().state(&node) == NodeState::Crashed
                            || w2.net().incarnation(&node) != inc
                        {
                            return;
                        }
                        match ChangeLog::open(&e, &cdir, ChangeConfig::default()) {
                            Ok(log) => {
                                lock(&logs).insert(id, (inc, log));
                                lock(&opens).2 += 1;
                                w2.record(format!("feed: n{id}#{inc}'s change log opened again"));
                            }
                            Err(err) => {
                                w2.fail(format!(
                                    "feed: n{id}'s change log didn't open again: {err}"
                                ));
                            }
                        }
                    });
                }
                Err(err) => {
                    lock(&logs).remove(&id);
                    w.fail(format!("feed: n{id}'s change log didn't open: {err}"));
                }
            }
        },
    ))
}

/// Makes the first segment file of the highest unit holding one in change
/// log `dir` a directory (its file kept in `away`): an open reads every
/// lower unit first, then fails there. Whether there was one.
fn block(dir: &Path, away: &Path) -> bool {
    let mut units: Vec<std::path::PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|d| d.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with('u'))
        })
        .collect();
    units.sort();
    for u in units.iter().rev() {
        let seg = std::fs::read_dir(u)
            .into_iter()
            .flatten()
            .flatten()
            .map(|d| d.path())
            .filter(|p| p.extension().is_some_and(|x| x == "chg") && p.is_file())
            .min();
        let (Some(seg), Some(unit), Some(file)) = (
            seg.clone(),
            u.file_name(),
            seg.as_deref().and_then(Path::file_name),
        ) else {
            continue;
        };
        let keep = away.join(unit);
        return std::fs::create_dir_all(&keep).is_ok()
            && std::fs::rename(&seg, keep.join(file)).is_ok()
            && std::fs::create_dir(&seg).is_ok();
    }
    false
}

/// Puts back what [`block`] moved away.
fn unblock(dir: &Path, away: &Path) {
    for u in std::fs::read_dir(away).into_iter().flatten().flatten() {
        for f in std::fs::read_dir(u.path()).into_iter().flatten().flatten() {
            let seg = dir.join(u.file_name()).join(f.file_name());
            let _ = std::fs::remove_dir(&seg);
            let _ = std::fs::rename(f.path(), &seg);
        }
    }
    let _ = std::fs::remove_dir_all(away);
}

/// Each node's change log: of its current incarnation.
type Logs = Arc<Mutex<BTreeMap<NodeId, (u64, ChangeLog)>>>;

/// Counts of `reopen` runs: reopens, failed first opens, retried opens.
type Opens = Arc<Mutex<(u64, u64, u64)>>;

/// The tailer's state.
#[derive(Default)]
struct Tail {
    got: Vec<Seen>,
    pos: Option<FeedPos>,
    opens: u64,
    /// Per page read: where in `got` it started, and what it was (for a
    /// failure's report).
    pages: Vec<(usize, String)>,
}

/// The shard cluster with a change log on every replica, and a tailer.
pub struct FeedCluster {
    cluster: Arc<ShardCluster>,
    cfg: FeedSimConfig,
    logs: Logs,
    opens: Opens,
    tail: Mutex<Tail>,
}

/// What SE1950's probe read: from which commit timestamp, the changes, and
/// how many of its own writes committed.
type Probe = (u64, Vec<Seen>, usize);

impl std::fmt::Debug for FeedCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeedCluster").finish_non_exhaustive()
    }
}

impl FeedCluster {
    /// A fault plan (the shard suite's).
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &FeedSimConfig) -> FaultPlan {
        let mut plan = ShardCluster::plan(rng, &cfg.shards);
        if cfg.offsets == 0 {
            return plan;
        }
        let horizon = u64::try_from(cfg.shards.workload.as_millis())
            .unwrap_or(u64::MAX)
            .saturating_sub(1000)
            .max(1);
        for _ in 0..cfg.offsets {
            let node = name(1 + rng.below(cfg.shards.nodes));
            let ms = i64::try_from(rng.range(50..400)).unwrap_or(0);
            plan.faults.push(PlannedFault {
                at_ms: rng.below(horizon),
                fault: FaultKind::Skew {
                    node,
                    offset_ms: if rng.chance(0.5) { ms } else { -ms },
                    rate_ppm: 0,
                    for_ms: rng.range(2000..8000),
                },
            });
        }
        plan.faults.sort_by_key(|f| f.at_ms);
        plan
    }

    /// Starts the nodes, each incarnation with its change log.
    #[must_use]
    pub fn start(world: &World, cfg: FeedSimConfig) -> Arc<Self> {
        let logs: Logs = Arc::new(Mutex::new(BTreeMap::new()));
        let opens: Opens = Arc::new(Mutex::new((0, 0, 0)));
        let mut sc = cfg.shards.clone();
        let (l, w) = (Arc::clone(&logs), world.clone());
        if cfg.reopen {
            sc.after_open = Some(reopen_hook(
                world,
                Arc::clone(&logs),
                Arc::clone(&opens),
                cfg.open_faults,
            ));
        } else {
            sc.on_open = Some(OnOpen(Arc::new(
                move |id: NodeId, inc: u64, e: &Engine, dir: &Path| match ChangeLog::open(
                    e,
                    dir.join("changes"),
                    ChangeConfig::default(),
                ) {
                    Ok(log) => {
                        lock(&l).insert(id, (inc, log));
                    }
                    Err(err) => {
                        lock(&l).remove(&id);
                        w.fail(format!("feed: n{id}'s change log didn't open: {err}"));
                    }
                },
            )));
        }
        let cluster = ShardCluster::start(world, sc);
        Arc::new(Self {
            cluster,
            cfg,
            logs,
            opens,
            tail: Mutex::new(Tail::default()),
        })
    }

    /// Node `id`'s change log, while the node runs.
    fn log(&self, id: NodeId) -> Option<ChangeLog> {
        self.cluster.engine_of(id)?;
        lock(&self.logs).get(&id).map(|(_, l)| l.clone())
    }

    /// Running nodes with a change log.
    fn running(&self) -> Vec<NodeId> {
        (1..=self.cfg.shards.nodes)
            .filter(|id| self.log(*id).is_some())
            .collect()
    }

    /// Runs the shard workload with the tailer beside it.
    pub async fn run_workload(self: &Arc<Self>) {
        let deadline =
            tokio::time::Instant::now() + self.cfg.shards.workload + Duration::from_secs(5);
        let me = Arc::clone(self);
        let tail = self.cluster.world().spawn("feed tailer", async move {
            me.tailer(deadline).await;
        });
        // A kept change log is flushed as it runs (a gateway's flusher), so
        // its manifest is ahead of the store when its node restarts.
        let flusher = self.cfg.reopen.then(|| {
            let me = Arc::clone(self);
            self.cluster.world().spawn("feed flusher", async move {
                let rng = me.cluster.world().rng().fork();
                while tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(
                        rng.duration(Duration::from_millis(20), Duration::from_millis(100)),
                    )
                    .await;
                    for id in me.running() {
                        if let Some(log) = me.log(id)
                            && let Err(e) = log.flush()
                        {
                            me.cluster
                                .world()
                                .record(format!("feed flusher: n{id}: {:?}", e.code()));
                        }
                    }
                }
            })
        });
        self.cluster.run_workload().await;
        let _ = tail.await;
        if let Some(f) = flusher {
            let _ = f.await;
        }
    }

    /// Reads the feed while the run goes, one node at a time.
    async fn tailer(&self, deadline: tokio::time::Instant) {
        let world = self.cluster.world().clone();
        let rng = world.rng().fork();
        let mut open: Option<(NodeId, u64, TenantFeed)> = None;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(20), Duration::from_millis(200)))
                .await;
            // Its node died or restarted: resume elsewhere; sometimes move
            // on anyway (a resume on another replica).
            if let Some((id, inc, _)) = &open {
                let current = lock(&self.logs).get(id).map(|(i, _)| *i);
                if self.cluster.engine_of(*id).is_none()
                    || current != Some(*inc)
                    || rng.chance(0.05)
                {
                    open = None;
                }
            }
            if open.is_none() {
                let nodes = self.running();
                if nodes.is_empty() {
                    continue;
                }
                let id = *rng.pick(&nodes);
                let Some((inc, log)) = lock(&self.logs).get(&id).cloned() else {
                    continue;
                };
                let start = lock(&self.tail)
                    .pos
                    .map_or(FeedStart::Oldest, FeedStart::After);
                match TenantFeed::open(&log, TENANT, start, None, MergeConfig::default()) {
                    Ok(f) => {
                        lock(&self.tail).opens += 1;
                        open = Some((id, inc, f));
                    }
                    Err(e) => {
                        world.record(format!("feed tailer: open on n{id}: {:?}", e.code()));
                        continue;
                    }
                }
            }
            let Some((id, _, f)) = open.as_mut() else {
                continue;
            };
            for _ in 0..4 {
                match f.read(4096) {
                    Ok(p) => {
                        let mut t = lock(&self.tail);
                        if !p.changes.is_empty() {
                            let log = lock(&self.logs)
                                .get(id)
                                .map(|(_, l)| units_of(l, &f.units()))
                                .unwrap_or_default();
                            let at = t.got.len();
                            let opens = t.opens;
                            t.pages.push((
                                at,
                                format!(
                                    "n{id} open {opens}: {} changes {:?}..{:?}, page cts {}, units {log}",
                                    p.changes.len(),
                                    p.changes.first().map(|c| c.key),
                                    p.changes.last().map(|c| c.key),
                                    p.cts
                                ),
                            ));
                        }
                        t.got.extend(p.changes.iter().map(seen));
                        t.pos = Some(p.pos);
                        if p.at_end {
                            break;
                        }
                    }
                    Err(e) => {
                        world.record(format!("feed tailer: read on n{id}: {:?}", e.code()));
                        open = None;
                        break;
                    }
                }
            }
        }
    }

    /// The units that run and take writes: every unit a node holds,
    /// except a shard unit whose whole span retired.
    fn serving(&self) -> Vec<UnitId> {
        ShardCluster::units()
            .into_iter()
            .filter(|u| {
                let runs = (1..=self.cfg.shards.nodes).any(|id| {
                    self.cluster
                        .engine_of(id)
                        .is_some_and(|e| e.consensus().applied_index(*u) > 0)
                });
                let retired = shards::shard_of_unit(*u).is_some()
                    && (1..=self.cfg.shards.nodes).any(|id| {
                        self.cluster.engine_of(id).is_some_and(|e| {
                            e.split_state(*u)
                                .is_some_and(|st| st.phase == shards::Phase::Retired)
                        })
                    });
                runs && !retired
            })
            .collect()
    }

    /// Moves `unit`'s leadership to node `to` (asked from there); whether
    /// it got there within 10 s of sim time.
    async fn lead_on(&self, unit: UnitId, to: NodeId) -> bool {
        for _ in 0..200 {
            if self.cluster.leader_of(unit).is_some_and(|(id, _)| id == to) {
                return true;
            }
            if let Some(r) = self
                .cluster
                .engine_of(to)
                .and_then(|e| e.replicated_log().cloned())
            {
                r.request_lead(unit);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    /// A write to `unit` on node `on`, which must lead it, under the probe
    /// object; whether it committed.
    async fn probe_write(&self, unit: UnitId, on: NodeId, n: u64) -> bool {
        let Some(e) = self.cluster.engine_of(on) else {
            return false;
        };
        let shard = shards::shard_of_unit(unit).map_or(0, |(_, s)| s);
        let mut key = KeyPrefix {
            tenant: TENANT,
            shard,
            object: PROBE,
            kind: kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        key.extend_from_slice(&n.to_be_bytes());
        let r = async {
            let mut t = e.begin(TxnOptions::default()).ok()?;
            t.put(key, b"probe".to_vec()).ok()?;
            t.commit().ok()?.wait_async().await.ok()
        }
        .await;
        r.is_some()
    }

    /// SE1950's probe, once the workload is over and the faults healed:
    /// node A leads every serving unit of the tenant but one shard unit
    /// (`uc`, led by C), with its clock 1.5 s ahead (every leadership it
    /// takes moves its clock, and so its visible timestamp, there); a feed
    /// read on A while C writes `uc`; then another shard unit (`ua`) moves
    /// to B, whose clock is right, and B and C write in turns while the
    /// feed on A goes on. Before SE2006 A's merge kept `ua` at the
    /// frontier it had raised it to (A's clock), so C's changes passed
    /// B's below it and the feed missed or reordered them. `None` when the
    /// shape couldn't be set up (fewer than three nodes or two shard
    /// units, a move that didn't happen).
    async fn probe(&self) -> Option<Probe> {
        let world = self.cluster.world().clone();
        let nodes = self.running();
        if nodes.len() < 3 {
            world.record("feed probe: fewer than three nodes run");
            return None;
        }
        let (na, nb, nc) = (nodes[0], nodes[1], nodes[2]);
        let serving = self.serving();
        let shard_units: Vec<UnitId> = serving
            .iter()
            .copied()
            .filter(|u| shards::shard_of_unit(*u).is_some())
            .collect();
        if shard_units.len() < 2 {
            world.record("feed probe: fewer than two shard units serve");
            return None;
        }
        let (ua, uc) = (shard_units[0], shard_units[1]);
        world.clock(&name(na)).set_wall_offset_ms(PROBE_AHEAD_MS);
        let got = self.probe_with(ua, uc, (na, nb, nc)).await;
        world.clock(&name(na)).set_wall_offset_ms(0);
        world.record(format!(
            "feed probe: A n{na}, B n{nb}, C n{nc}, ua u{:#x}, uc u{:#x}: {}",
            ua.0,
            uc.0,
            got.as_ref().map_or_else(
                || "not set up".to_owned(),
                |(_, g, w)| format!("{} changes, {w} writes", g.len())
            )
        ));
        got
    }

    async fn probe_with(
        &self,
        ua: UnitId,
        uc: UnitId,
        (na, nb, nc): (NodeId, NodeId, NodeId),
    ) -> Option<Probe> {
        // Every unit of the tenant A's merge reads (idle and retired ones
        // too) is led by A, but `uc`.
        let units: Vec<UnitId> = self
            .cluster
            .engine_of(na)?
            .units()
            .into_iter()
            .map(|(u, _)| u)
            .filter(|u| {
                u.0 == Engine::unit_of_tenant(TENANT).0
                    || shards::shard_of_unit(*u).is_some_and(|(t, _)| t == TENANT)
            })
            .collect();
        for u in units.iter().chain([&uc]) {
            let to = if *u == uc { nc } else { na };
            if !self.lead_on(*u, to).await && (*u == ua || *u == uc) {
                return None;
            }
        }
        let start = self.cluster.engine_of(nc)?.txn_shared().visible_ts().0;
        let log = self.log(na)?;
        let mut f = TenantFeed::open(
            &log,
            TENANT,
            FeedStart::At(start),
            None,
            MergeConfig::default(),
        )
        .ok()?;
        let mut got = Vec::new();
        let (mut n, mut wrote) = (0u64, 0usize);
        let read = |f: &mut TenantFeed, got: &mut Vec<Seen>| -> Option<()> {
            loop {
                let p = f.read(1 << 16).ok()?;
                got.extend(p.changes.iter().map(seen));
                if p.at_end {
                    return Some(());
                }
            }
        };
        for _ in 0..10 {
            n += 1;
            wrote += usize::from(self.probe_write(uc, nc, n).await);
            tokio::time::sleep(Duration::from_millis(30)).await;
            read(&mut f, &mut got)?;
        }
        if !self.lead_on(ua, nb).await {
            return None;
        }
        for _ in 0..20 {
            n += 1;
            wrote += usize::from(self.probe_write(ua, nb, n).await);
            n += 1;
            wrote += usize::from(self.probe_write(uc, nc, n).await);
            tokio::time::sleep(Duration::from_millis(20)).await;
            read(&mut f, &mut got)?;
        }
        // Then until it has read every write of its own (a feed that waits
        // on an idle unit it doesn't lead stalls here: SE1950's other side).
        for _ in 0..100 {
            if probe_writes(&got) >= wrote {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            read(&mut f, &mut got)?;
        }
        Some((start, got, wrote))
    }

    /// A write on `unit`'s leader under the fence object; its commit
    /// timestamp, once applied.
    async fn fence(&self, unit: UnitId, n: u64) -> Option<u64> {
        let shard = shards::shard_of_unit(unit).map_or(0, |(_, s)| s);
        let key = {
            let mut k = KeyPrefix {
                tenant: TENANT,
                shard,
                object: FENCE,
                kind: kind::PRIMARY,
                index: 0,
            }
            .to_vec();
            k.extend_from_slice(&n.to_be_bytes());
            k
        };
        for _ in 0..200 {
            if let Some((_, e)) = self.cluster.leader_of(unit) {
                let r = async {
                    let mut t = e.begin(TxnOptions::default()).ok()?;
                    t.put(key.clone(), b"fence".to_vec()).ok()?;
                    let c = t.commit().ok()?;
                    let cts = c.cts().0;
                    c.wait_async().await.ok()?;
                    Some(cts)
                }
                .await;
                if r.is_some() {
                    return r;
                }
            } else {
                self.cluster.nudge_unit(unit).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    /// Reads `log`'s feed from `start` until its place passes `until`
    /// (sim time bounded), keeping the changes below it.
    async fn read_to(
        &self,
        log: &ChangeLog,
        start: FeedStart,
        until: u64,
    ) -> Result<(Vec<FeedChange>, bool), SimError> {
        let mut f = TenantFeed::open(log, TENANT, start, None, MergeConfig::default())
            .map_err(|e| format!("feed: open from {start:?}: {e}"))?;
        let merged = f.is_merged();
        let mut out = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let p = f
                .read(1 << 16)
                .map_err(|e| format!("feed: read from {start:?}: {e}"))?;
            out.extend(p.changes.into_iter().filter(|c| c.key.cts < until));
            if p.cts >= until {
                return Ok((out, merged || f.is_merged()));
            }
            if tokio::time::Instant::now() > deadline {
                return Err(format!(
                    "feed: from {start:?}, the place stayed at cts {} below {until} (stalled {:?}, units {:?})",
                    p.cts,
                    p.stalled,
                    f.units()
                        .iter()
                        .map(|u| format!(
                            "u{u:#x} resolved {} led {} split {:?}",
                            log.resolved(*u),
                            log.engine().leader_epoch(UnitId(*u)) > 0,
                            log.engine()
                                .split_state(UnitId(*u))
                                .map(|st| (st.phase, st.cut_ts))
                        ))
                        .collect::<Vec<_>>()
                )
                .into());
            }
            if p.at_end {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    /// Removes the run's files (see `ShardCluster::cleanup`): once its
    /// checks pass.
    pub fn cleanup(&self) {
        self.cluster.cleanup();
    }

    /// The shard checks, then the feed's (see the module docs).
    ///
    /// # Errors
    /// An invariant broke.
    #[allow(clippy::too_many_lines)] // the four checks, in order
    pub async fn check(self: &Arc<Self>) -> Result<FeedRunStats, SimError> {
        self.cluster.check().await?;
        let world = self.cluster.world().clone();
        let probe = if self.cfg.probe {
            self.probe().await
        } else {
            None
        };
        let rng = world.rng().fork();
        // Fences: every unit that runs gets a write after the history.
        let mut fences = Vec::new();
        for (n, u) in ShardCluster::units().into_iter().enumerate() {
            let runs = (1..=self.cfg.shards.nodes).any(|id| {
                self.cluster
                    .engine_of(id)
                    .is_some_and(|e| e.consensus().applied_index(u) > 0)
            });
            // A shard unit whose whole span retired takes no writes.
            let retired = shards::shard_of_unit(u).is_some()
                && (1..=self.cfg.shards.nodes).any(|id| {
                    self.cluster.engine_of(id).is_some_and(|e| {
                        e.split_state(u)
                            .is_some_and(|st| st.phase == shards::Phase::Retired)
                    })
                });
            if !runs || retired {
                continue;
            }
            if let Some(cts) = self.fence(u, n as u64).await {
                fences.push(cts);
            }
        }
        let Some(&first) = fences.iter().min() else {
            return Err("feed: no fence write committed".to_owned().into());
        };
        let nodes = self.running();
        if nodes.is_empty() {
            return Err("feed: no node runs at the end".into());
        }
        let id = *rng.pick(&nodes);
        let log = self.log(id).ok_or("feed: the reading node stopped")?;
        let e = log.engine().clone();
        let history = history(&e, first)?;
        // (1, 2) the full read.
        let (full, merged) = self.read_to(&log, FeedStart::Oldest, first).await?;
        let full: Vec<FeedChange> = full.into_iter().filter(|c| c.key.cts < first).collect();
        for w in full.windows(2) {
            if w[0].key >= w[1].key {
                return Err(format!(
                    "feed: out of order on n{id}: {:?} then {:?}",
                    w[0].key, w[1].key
                )
                .into());
            }
        }
        let mut got = Versions::new();
        for c in &full {
            if got
                .insert((c.change.key.clone(), c.key.cts), c.change.value.clone())
                .is_some()
            {
                return Err(format!(
                    "feed: {} at {} came twice on n{id}",
                    hex(&c.change.key),
                    c.key.cts
                )
                .into());
            }
        }
        if got != history {
            let missing: Vec<String> = history
                .iter()
                .filter(|(k, v)| got.get(*k) != Some(*v))
                .take(6)
                .map(|((k, ts), v)| format!("{}@{ts}={v:?}", hex(k)))
                .collect();
            let extra: Vec<String> = got
                .iter()
                .filter(|(k, v)| history.get(*k) != Some(*v))
                .take(6)
                .map(|((k, ts), v)| format!("{}@{ts}={v:?}", hex(k)))
                .collect();
            return Err(format!(
                "feed: on n{id} the feed ({} changes) isn't the history ({} versions): missing or different {missing:?}; not in the history {extra:?}",
                got.len(),
                history.len()
            )
            .into());
        }
        let mut stats = FeedRunStats {
            changes: full.len() as u64,
            merged: u64::from(merged),
            units: full
                .iter()
                .map(|c| c.key.unit)
                .collect::<std::collections::BTreeSet<_>>()
                .len() as u64,
            ..FeedRunStats::default()
        };
        (stats.reopens, stats.failed_opens, stats.retried_opens) = *lock(&self.opens);
        // (3) resumes from random places, on random nodes.
        for _ in 0..self.cfg.resumes.min(full.len()) {
            let i = rng.index(full.len());
            let place = full[i].place;
            let token = place.token(TENANT, false);
            let back = FeedPos::of_token(&token);
            if back != place {
                return Err(
                    format!("feed: place {place:?} came back from its token as {back:?}").into(),
                );
            }
            let on = *rng.pick(&nodes);
            let l = self.log(on).ok_or("feed: a resuming node stopped")?;
            let (rest, _) = self.read_to(&l, FeedStart::After(back), first).await?;
            let rest: Vec<Seen> = rest
                .iter()
                .filter(|c| c.key.cts < first)
                .map(seen)
                .collect();
            let want: Vec<Seen> = full[i + 1..].iter().map(seen).collect();
            if rest != want {
                let at = rest.iter().zip(&want).position(|(a, b)| a != b);
                return Err(format!(
                    "feed: a resume on n{on} after change {i} of {} ({:?}) gave {} changes, wanted {}; first difference at {at:?}: {:?} vs {:?}",
                    full.len(),
                    full[i].key,
                    rest.len(),
                    want.len(),
                    at.and_then(|a| rest.get(a)).map(|s| s.0),
                    at.and_then(|a| want.get(a)).map(|s| s.0),
                )
                .into());
            }
            stats.resumes += 1;
        }
        // (4) the tail: carried on to the fences, it read the same feed.
        let (pos, opens, mut tail, pages) = {
            let t = lock(&self.tail);
            (t.pos, t.opens, t.got.clone(), t.pages.clone())
        };
        stats.tail_changes = tail.len() as u64;
        stats.tail_opens = opens;
        let start = pos.map_or(FeedStart::Oldest, FeedStart::After);
        let (more, _) = self.read_to(&log, start, first).await?;
        tail.extend(more.iter().map(seen));
        tail.retain(|s| s.0.cts < first);
        let want: Vec<Seen> = full.iter().map(seen).collect();
        if tail != want {
            let at = tail.iter().zip(&want).position(|(a, b)| a != b);
            let around: Vec<&String> = at.map_or_else(Vec::new, |a| {
                let i = pages.partition_point(|(s, _)| *s <= a);
                pages[i.saturating_sub(3)..(i + 1).min(pages.len())]
                    .iter()
                    .map(|(_, d)| d)
                    .collect()
            });
            return Err(format!(
                "feed: the tailer ({opens} opens) read {} changes, the full read {}; first difference at {at:?}: {:?} vs {:?}; tail pages around it {around:#?}",
                tail.len(),
                want.len(),
                at.and_then(|a| tail.get(a)).map(|s| s.0),
                at.and_then(|a| want.get(a)).map(|s| s.0),
            )
            .into());
        }
        // (5) SE1950's probe read on A what the full read holds from its
        // start, change for change.
        if let Some((start, got, wrote)) = probe {
            if probe_writes(&got) < wrote {
                return Err(format!(
                    "feed: the probe's feed stalled: it read {} of its {wrote} writes in 5 s after the last",
                    probe_writes(&got)
                )
                .into());
            }
            let want: Vec<Seen> = full
                .iter()
                .filter(|c| c.key.cts >= start)
                .map(seen)
                .take(got.len())
                .collect();
            if got != want {
                let at = got.iter().zip(&want).position(|(x, y)| x != y);
                return Err(format!(
                    "feed: the probe read {} changes from cts {start}, not the full read's; first difference at {at:?}: {:?} vs {:?}",
                    got.len(),
                    at.and_then(|i| got.get(i)).map(|s| s.0),
                    at.and_then(|i| want.get(i)).map(|s| s.0),
                )
                .into());
            }
            stats.probes = 1;
            stats.probe_changes = got.len() as u64;
        }
        world.record(format!(
            "feed: {} changes, merged {merged}, {} resumes",
            stats.changes, stats.resumes
        ));
        Ok(stats)
    }
}

/// How many of `got` are the probe's writes.
fn probe_writes(got: &[Seen]) -> usize {
    got.iter()
        .filter(|(_, k, _)| KeyPrefix::decode(k).is_some_and(|(p, _)| p.object == PROBE))
        .count()
}

/// Each of `units` on `log`'s node: its resolved timestamp, whether the
/// node leads it, its retired split's cut (for a failure's report).
fn units_of(log: &ChangeLog, units: &[u64]) -> String {
    units
        .iter()
        .map(|u| {
            let e = log.engine();
            format!(
                "u{u:#x} r{} {} cut {:?} jobs {:?}",
                log.resolved(*u),
                if e.leader_epoch(UnitId(*u)) > 0 {
                    "led"
                } else {
                    "follows"
                },
                e.split_state(UnitId(*u))
                    .filter(|st| st.phase == shards::Phase::Retired)
                    .map(|st| st.cut_ts),
                e.split_states(UnitId(*u))
                    .iter()
                    .map(|st| (
                        st.spec.job,
                        st.phase,
                        st.cut_ts,
                        st.spec
                            .target_units()
                            .iter()
                            .map(|t| t.0 & 0xff)
                            .collect::<Vec<_>>()
                    ))
                    .collect::<Vec<_>>()
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Every version of the tenant's keys in any unit's store on `e` below
/// `first`, by logical key and commit timestamp (a split's copies carry
/// the same versions: they must agree).
fn history(e: &Engine, first: u64) -> Result<Versions, String> {
    let mut out = Versions::new();
    let r = keys::tenant_range(TENANT);
    let mut it = e.store().iter(Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    while it.valid() {
        if let Some((stored, ts)) = keys::split_version(it.key())
            && !keys::is_unversioned(it.key())
            && ts.0 < first
            // What a change log records: rows and catalog records, not
            // index entries.
            && KeyPrefix::decode(stored)
                .is_some_and(|(p, _)| p.kind == kind::PRIMARY || p.kind == kind::META)
        {
            let logical = shards::with_shard(stored, 0);
            let v =
                (it.value().first() == Some(&keys::value::PUT)).then(|| it.value()[1..].to_vec());
            if let Some(prev) = out.insert((logical.clone(), ts.0), v.clone())
                && prev != v
            {
                return Err(format!(
                    "feed: two units hold different versions of {} at {}",
                    hex(&logical),
                    ts.0
                ));
            }
        }
        it.next();
    }
    Ok(out)
}

fn hex(k: &[u8]) -> String {
    use std::fmt::Write as _;
    k.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}
