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
//! **Known gap (SE1948, M12):** a merge on a node that leads a unit raises
//! that unit's frontier to the node's visible timestamp. When the unit's
//! leadership then moves to a node whose clock hasn't seen that timestamp,
//! the new leader can commit below it, after readers passed it: about one
//! seed in 3,000 fails check 4 so (seeds 672350086335, 672350486069,
//! 672351686409). The fix is M12's closed timestamps per unit.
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

use super::shards::{OnOpen, ShardCluster, ShardSimConfig, TENANT};
use super::{FaultPlan, SimError, SimRng, World};

/// The object the fence writes go to (the shard suite uses 1 and 2).
const FENCE: u32 = 3;

/// The suite's shape: the shard suite's, and how many resumes to check.
#[derive(Debug, Clone)]
pub struct FeedSimConfig {
    /// The cluster, workload and faults.
    pub shards: ShardSimConfig,
    /// Places resumed from at the end.
    pub resumes: usize,
}

impl Default for FeedSimConfig {
    fn default() -> Self {
        Self {
            shards: ShardSimConfig::default(),
            resumes: 8,
        }
    }
}

/// What a run did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FeedRunStats {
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
}

impl FeedRunStats {
    /// Adds another run's numbers.
    pub fn add(&mut self, s: &FeedRunStats) {
        self.changes += s.changes;
        self.merged += s.merged;
        self.units += s.units;
        self.resumes += s.resumes;
        self.tail_changes += s.tail_changes;
        self.tail_opens += s.tail_opens;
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

/// Each node's change log: of its current incarnation.
type Logs = Arc<Mutex<BTreeMap<NodeId, (u64, ChangeLog)>>>;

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
    tail: Mutex<Tail>,
}

impl std::fmt::Debug for FeedCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeedCluster").finish_non_exhaustive()
    }
}

impl FeedCluster {
    /// A fault plan (the shard suite's).
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &FeedSimConfig) -> FaultPlan {
        ShardCluster::plan(rng, &cfg.shards)
    }

    /// Starts the nodes, each incarnation with its change log.
    #[must_use]
    pub fn start(world: &World, cfg: FeedSimConfig) -> Arc<Self> {
        let logs: Logs = Arc::new(Mutex::new(BTreeMap::new()));
        let mut sc = cfg.shards.clone();
        let (l, w) = (Arc::clone(&logs), world.clone());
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
        let cluster = ShardCluster::start(world, sc);
        Arc::new(Self {
            cluster,
            cfg,
            logs,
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
        self.cluster.run_workload().await;
        let _ = tail.await;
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

    /// The shard checks, then the feed's (see the module docs).
    ///
    /// # Errors
    /// An invariant broke.
    #[allow(clippy::too_many_lines)] // the four checks, in order
    pub async fn check(self: &Arc<Self>) -> Result<FeedRunStats, SimError> {
        self.cluster.check().await?;
        let world = self.cluster.world().clone();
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
        world.record(format!(
            "feed: {} changes, merged {merged}, {} resumes",
            stats.changes, stats.resumes
        ));
        Ok(stats)
    }
}

/// Each of `units` on `log`'s node: its resolved timestamp, whether the
/// node leads it, its retired split's cut (for a failure's report).
fn units_of(log: &ChangeLog, units: &[u64]) -> String {
    units
        .iter()
        .map(|u| {
            let e = log.engine();
            format!(
                "u{u:#x} r{} {} cut {:?}",
                log.resolved(*u),
                if e.leader_epoch(UnitId(*u)) > 0 {
                    "led"
                } else {
                    "follows"
                },
                e.split_state(UnitId(*u))
                    .filter(|st| st.phase == shards::Phase::Retired)
                    .map(|st| st.cut_ts)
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
