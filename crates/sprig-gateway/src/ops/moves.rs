//! Planned replica moves, run by each unit's leader.
//!
//! Whoever moves a unit (the controller's balancer, `sprigctl unit move`)
//! only writes the move into the unit's descriptor
//! (`sprig_catalog::units::start_move`: `moving {from, to}`, `to` listed as
//! a learner, `to` home if `from` was). The unit's leader does the work, so
//! a crash anywhere resumes from the descriptor:
//!
//! ```text
//! every second, for each unit led here (a unit with a descriptor of its
//! own: the tenant's, or a shard unit placed on its own (S1b); or one that
//! follows one: a partition group, a shard placed with its tenant) whose
//! descriptor has moving {from, to}:
//!   a joint configuration still open      → wait
//!   a member on a lost node               → own unit: give the move up
//!                                           (re-replication goes first)
//!   to a voter, from not                  → done: the own unit's leader
//!                                           writes the descriptor once every
//!                                           unit following it held here has
//!                                           dropped `from` too
//!   to and from both voters (four)    → on `from`: the archive uploaded up
//!                                           to what it applied (bounded,
//!                                           SE2426 (c)), then leadership to
//!                                           `to` (one transfer, writes pause
//!                                           briefly);
//!                                           on any other leader: `from` leaves
//!   to a voter beside from (three),
//!   or from no longer a voter             → own unit: give the move up
//!   older than MOVE_TIMEOUT               → own unit: give the move up
//!   this node is `from`                   → `to` joins as a learner, gets a
//!                                           snapshot and the log, and becomes
//!                                           a fourth voter
//!   else                                  → `to` joins as a learner, gets a
//!                                           snapshot and the log, then one
//!                                           joint change puts it in `from`'s
//!                                           place
//! before `to` gets a copy: the tenant's residency must allow `to`'s DC
//! (`ops::dcs::allows`, SE2101), else the move is given up
//! giving up: learner `to` leaves the group, the descriptor drops the move
//! and `to` (and gets its old home back); `to` is avoided for that unit
//! for a while
//! ```
//!
//! `from` drops its replica once the descriptor no longer lists it (the
//! stale-replica sweep of re-replication). A unit with no descriptor of its
//! own and no move pending follows the one it is placed by
//! (`node_engine::placed_by`): a learner the descriptor doesn't list leaves
//! it, a voter the descriptor doesn't list is replaced by the one it
//! lacks, and a learner the descriptor lists (a read copy) that the unit
//! lacks joins it (SE2186), so a read copy holds the tenant's partition
//! groups and shards too; not while the descriptor has a voter on a lost
//! node, or this node replaces one of the unit's (re-replication owns the
//! learners then), nor a learner on a lost node.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_catalog::units::{self, MoveEnd, UnitDescriptor, UnitMove};
use sprig_meta::MetaStore;

use super::nodes;
use crate::node_engine;

/// Moves one node runs at once (copies to new replicas).
pub const MOVES_AT_ONCE: usize = 2;
/// A move older than this is given up (its leader removes the learner).
pub const MOVE_TIMEOUT: Duration = Duration::from_secs(4 * 3600);
/// How long one copy step may run before the next pass tries again (the
/// learner keeps what it received).
const REPLACE_STEP: Duration = Duration::from_secs(600);
/// A target a move failed to is avoided for its unit this long.
const AVOID_FOR: Duration = Duration::from_secs(600);

static BUSY: Mutex<Option<HashSet<u64>>> = Mutex::new(None);
static AVOID: Mutex<Option<HashMap<(u64, u64), Instant>>> = Mutex::new(None);
static HANDED: Mutex<Option<HashMap<u64, Instant>>> = Mutex::new(None);
/// When each unit's target became a voter beside the source (on the
/// leaving leader): the hand-off waits [`WARM_FOR`] after it, so the target
/// has loaded the tenant's catalog before sessions arrive.
static PROMOTED: Mutex<Option<HashMap<u64, Instant>>> = Mutex::new(None);
/// Moves whose target loaded its tenant's catalog here: (unit, `since_ms`).
static WARMED: Mutex<Option<HashSet<(u64, u64)>>> = Mutex::new(None);
/// How long the target gets to warm up before the leadership comes.
const WARM_FOR: Duration = Duration::from_secs(2);
/// How often the target tries its catalog load again while it fails (its
/// first read barriers after the catch-up may, and a failed one backs off
/// for a second), and for how long at most (SE1876).
const WARM_RETRY: Duration = Duration::from_millis(200);
const WARM_TRIES_FOR: Duration = Duration::from_secs(30);
/// How long a hand-off waits at most for the writes in flight to be applied
/// before the leadership moves.
const HAND_OFF_DRAIN: Duration = Duration::from_millis(200);
/// How long a hand-off may wait for the target to take the leader's entries
/// quickly before it hands over anyway, in ms (SE2125, SE2128): a target
/// that just restored a large unit writes that restore and its compactions
/// at its volume's cap for seconds, and as the leader its log syncs waited
/// behind them (OCI 12 Dec: 212 ms writer gaps right after the hand-off).
/// Unset or 0: no wait (as before); at most [`HAND_OFF_SETTLE_MAX`]. Off by
/// default until an OCI window shows it helps.
const HAND_OFF_SETTLE_VAR: &str = "SPRIGDB_MOVE_HANDOFF_SETTLE_MS";
/// The cap on [`HAND_OFF_SETTLE_VAR`].
const HAND_OFF_SETTLE_MAX: Duration = Duration::from_secs(5);
/// The target is ready when, for this long, it acked every entry of the
/// leader within [`TARGET_ACK_LAG`].
const TARGET_ACK_WINDOW: Duration = Duration::from_millis(500);
/// An ack slower than this means the target's log syncs still wait on its
/// volume (a quiet one acks in a few milliseconds).
const TARGET_ACK_LAG: Duration = Duration::from_millis(30);

fn busy() -> std::sync::MutexGuard<'static, Option<HashSet<u64>>> {
    BUSY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether a move of `unit` to `node` failed recently.
#[must_use]
pub fn avoided(unit: u64, node: u64) -> bool {
    AVOID
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|m| m.get(&(unit, node)))
        .is_some_and(|t| t.elapsed() < AVOID_FOR)
}

fn avoid(unit: u64, node: u64) {
    let mut g = AVOID.lock().unwrap_or_else(PoisonError::into_inner);
    let m = g.get_or_insert_with(HashMap::new);
    m.retain(|_, t| t.elapsed() < AVOID_FOR);
    m.insert((unit, node), Instant::now());
}

/// Whether `node` is the source or the target of a pending move of `unit`
/// (or its tenant's): it is then nobody's preferred leader for the unit or
/// its partition groups, so the move's leader alone decides when the
/// leadership goes to the target (once it has caught up and warmed up), and
/// leadership handed away from the source isn't pulled back.
#[must_use]
pub fn leaving(unit: u64, node: u64) -> bool {
    node_engine::unit_directory()
        .and_then(|d| node_engine::descriptor_of(&d, unit))
        .and_then(|d| d.moving)
        .is_some_and(|m| m.from == node || m.to == node)
}

pub(super) fn start(dc: &Arc<dyn MetaStore>, stop: sprig_common::CancellationToken) {
    let store = Arc::clone(dc);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            pass(&store).await;
        }
    });
}

/// What the leader of a unit does next about its tenant's pending move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Nothing (yet).
    Wait,
    /// The move is done here: the descriptor takes these voters.
    Finish(Vec<u64>),
    /// Give the move up, for this reason.
    Abandon(&'static str),
    /// Hand this unit's leadership to `to`.
    HandOff(u64),
    /// Copy the unit to the target and swap it in for the source.
    Replace,
    /// Copy the unit to the target and make it a voter beside the source
    /// (on the leaving node, which then hands the leadership to it).
    Promote,
    /// Take the source out of a group the target already votes in.
    Remove,
}

/// What a unit's leader sees of one unit.
#[derive(Debug, Clone)]
pub struct Seen<'a> {
    /// This node.
    pub me: u64,
    /// The tenant's own unit (else a partition group).
    pub own: bool,
    /// Raft's voters (incoming half).
    pub voters: &'a [u64],
    /// Raft's outgoing voters (a joint configuration).
    pub outgoing: &'a [u64],
    /// How far each voter's log matches the leader's.
    pub matched: &'a HashMap<u64, u64>,
    /// The group's commit index.
    pub committed: u64,
    /// Every partition group held here has dropped the source.
    pub groups_done: bool,
    /// How long ago the move was asked for.
    pub age: Duration,
}

/// The next step for a unit's leader (module docs); `lost` says whether a
/// node is dead or removed, `leads` whether it may take leaderships.
pub fn decide(
    m: &UnitMove,
    s: &Seen<'_>,
    lost: impl Fn(u64) -> bool,
    leads: impl Fn(u64) -> bool,
) -> Step {
    if !s.outgoing.is_empty() {
        return Step::Wait;
    }
    let give_up = |why| {
        if s.own {
            Step::Abandon(why)
        } else {
            Step::Wait
        }
    };
    if s.voters.iter().any(|v| lost(*v)) || lost(m.to) {
        return give_up("a copy is on a lost node: re-replication goes first");
    }
    let to_in = s.voters.contains(&m.to);
    let from_in = s.voters.contains(&m.from);
    match (to_in, from_in) {
        (true, false) => {
            if s.own && s.groups_done {
                Step::Finish(s.voters.to_vec())
            } else {
                Step::Wait
            }
        }
        // The target was added beside the source (four voters): the
        // leaving node hands its leadership over, preferably to the
        // target; then the source leaves.
        (true, true) if s.voters.len() > 3 => {
            if s.me != m.from {
                return Step::Remove;
            }
            if leads(m.to) {
                // Only to a target that has the whole log: a transfer to a
                // lagging node holds proposals until it catches up.
                let caught_up = s.matched.get(&m.to).is_some_and(|x| *x >= s.committed);
                return if caught_up {
                    Step::HandOff(m.to)
                } else {
                    Step::Wait
                };
            }
            s.voters
                .iter()
                .copied()
                .filter(|v| *v != m.from && leads(*v))
                .max_by_key(|v| {
                    (
                        s.matched.get(v).copied().unwrap_or(0),
                        std::cmp::Reverse(*v),
                    )
                })
                .map_or(Step::Wait, Step::HandOff)
        }
        (true, true) => give_up("the target became a voter beside the source"),
        (false, false) => give_up("the source no longer holds a copy"),
        (false, true) if s.age > MOVE_TIMEOUT => give_up("the move took too long"),
        // On the leaving node: the target becomes a fourth voter first, so
        // the leadership goes to it in one transfer.
        (false, true) if s.me == m.from => Step::Promote,
        (false, true) => Step::Replace,
    }
}

/// A unit led here and what to do about it.
struct Work {
    unit: u64,
    tenant: u64,
    own: bool,
    desc: UnitDescriptor,
    step: Step,
    /// For a partition group without a move: (leaves, joins).
    follow: Option<(Option<u64>, Option<u64>)>,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The units led here with a step to take.
/// The descriptor of `desc`'s tenant's own unit, when `desc` is a unit's
/// own descriptor marked `with_tenant` (a queue shard, SE2390).
fn tenant_copy(
    dir: &sprig_catalog::units::UnitDirectory,
    desc: &UnitDescriptor,
    own: bool,
) -> Option<UnitDescriptor> {
    let t = sprig_engine::Engine::unit_of_tenant(desc.tenant).0;
    (own && desc.with_tenant)
        .then(|| dir.get(t).filter(|d| d.unit == t))
        .flatten()
}

/// Whether node `n` may take `desc`'s leadership in a move from `from`: it
/// takes leadership, and a queue shard's goes only where a copy of its
/// tenant's unit (`tenant`) is while one of its voters holds one (SE2390).
fn may_lead(desc: &UnitDescriptor, tenant: Option<&UnitDescriptor>, from: u64, n: u64) -> bool {
    nodes::takes_leadership(n)
        && node_engine::shard_leaders::may_lead_with_tenant(desc, tenant, from, n)
}

fn work() -> Vec<Work> {
    let (Some(raft), Some(dir)) = (node_engine::engine_raft(), node_engine::unit_directory())
    else {
        return Vec::new();
    };
    if !node_engine::raft_placed() {
        return Vec::new();
    }
    let node = raft.node();
    let me = node.id();
    let groups = node.groups();
    let mut out = Vec::new();
    for &g in &groups {
        if g >= sprig_engine::NODE_UNIT.0 {
            continue;
        }
        let tenant = node_engine::tenant_of_unit(g);
        if tenant == 0 {
            continue;
        }
        // The descriptor this unit follows: its own (the tenant's unit, or
        // a shard unit placed on its own) or its tenant's.
        let owner = node_engine::placed_by(&dir, g);
        let Some(desc) = dir.get(owner) else {
            continue;
        };
        let own = g == owner;
        let Some(st) = node.status(g) else { continue };
        if !st.is_leader {
            // The target of a move loads the tenant's catalog ahead of the
            // sessions the leadership will bring.
            // (Once it votes, so the catalog it loads is the latest.)
            if own
                && owner == tenant
                && let Some(m) = &desc.moving
                && m.to == me
                && st.voters.contains(&me)
            {
                warm(tenant, m.since_ms);
            }
            continue;
        }
        let Some(m) = desc.moving.clone() else {
            if !own && st.voters_outgoing.is_empty() {
                let f = follow_descriptor(&desc, &st.voters, &st.learners);
                // A read copy joining: not while re-replication owns the
                // unit's learners (SE1132), nor onto a lost node.
                let joins_held = matches!(f, (None, Some(l))
                    if crate::ops::replicate::short_of_copies(g)
                        || crate::ops::replicate::replacing(g)
                        || nodes::is_lost(l));
                if f != (None, None) && !joins_held {
                    out.push(Work {
                        unit: g,
                        tenant,
                        own,
                        desc,
                        step: Step::Wait,
                        follow: Some(f),
                    });
                }
            }
            continue;
        };
        let matched: HashMap<u64, u64> = st
            .voters
            .iter()
            .map(|v| (*v, node.matched(g, *v).unwrap_or(0)))
            .collect();
        let groups_done = !own
            || groups.iter().all(|x| {
                *x == g
                    || *x >= sprig_engine::NODE_UNIT.0
                    || node_engine::placed_by(&dir, *x) != owner
                    || node.status(*x).is_some_and(|s| {
                        !s.voters.contains(&m.from) && s.voters_outgoing.is_empty()
                    })
            });
        let age = Duration::from_millis(now_ms().saturating_sub(m.since_ms));
        // A queue shard's leadership goes only where its tenant is (SE2390).
        let td = tenant_copy(&dir, &desc, own);
        let leads = |n: u64| may_lead(&desc, td.as_ref(), m.from, n);
        let step = decide(
            &m,
            &Seen {
                me,
                own,
                voters: &st.voters,
                outgoing: &st.voters_outgoing,
                matched: &matched,
                committed: st.committed,
                groups_done,
                age,
            },
            nodes::is_lost,
            leads,
        );
        if step != Step::Wait {
            out.push(Work {
                unit: g,
                tenant,
                own,
                desc,
                step,
                follow: None,
            });
        }
    }
    out
}

/// For a unit following its tenant's descriptor (a partition group, a
/// shard placed with the tenant) with no move pending: `(Some(l), None)`,
/// a learner the descriptor doesn't list (to remove); `(Some(v), Some(n))`,
/// a voter the descriptor doesn't list paired with one it lacks (to
/// replace); `(None, Some(l))`, a learner the descriptor lists that the
/// unit lacks (a read copy, to add: SE2186), once its voters are the
/// descriptor's; else `(None, None)`.
#[must_use]
pub fn follow_descriptor(
    d: &UnitDescriptor,
    voters: &[u64],
    learners: &[u64],
) -> (Option<u64>, Option<u64>) {
    // A standby (another DC's copy, SE2101) is the standby loop's, not a
    // learner to remove.
    if let Some(l) = learners.iter().find(|l| !d.holds(**l)) {
        return (Some(*l), None);
    }
    let extra: Vec<u64> = voters
        .iter()
        .copied()
        .filter(|v| !d.voters.contains(v))
        .collect();
    let lacking: Vec<u64> = d
        .voters
        .iter()
        .copied()
        .filter(|v| !voters.contains(v))
        .collect();
    if let ([e], [l]) = (extra.as_slice(), lacking.as_slice()) {
        return (Some(*e), Some(*l));
    }
    // Read copies, then standbys (another DC's copies, SE2102), join once
    // the voters are the descriptor's.
    if extra.is_empty()
        && lacking.is_empty()
        && let Some(l) = d
            .learners
            .iter()
            .copied()
            .chain(d.standby.iter().map(|s| s.node))
            .find(|l| !learners.contains(l) && !voters.contains(l))
    {
        return (None, Some(l));
    }
    (None, None)
}

#[allow(clippy::too_many_lines)] // one arm per step
async fn pass(dc: &Arc<dyn MetaStore>) {
    let work = tokio::task::spawn_blocking(work).await.unwrap_or_default();
    for w in work {
        let step = w.step.clone();
        match (step, w.follow) {
            (_, Some((Some(leave), join))) => {
                if !claim(w.unit) {
                    continue;
                }
                tokio::spawn(async move {
                    let unit = w.unit;
                    let r = tokio::task::spawn_blocking(move || match join {
                        None => remove_learner(unit, leave),
                        Some(j) => replace(unit, leave, j),
                    })
                    .await;
                    release(unit);
                    if let Ok(Err(e)) = r {
                        tracing::debug!(unit, error = %e, "a partition group didn't follow its tenant's descriptor now");
                    }
                });
            }
            (_, Some((None, Some(join)))) => {
                if !claim(w.unit) {
                    continue;
                }
                tokio::spawn(async move {
                    let unit = w.unit;
                    let r = tokio::task::spawn_blocking(move || add_learner(unit, join)).await;
                    release(unit);
                    if let Ok(Err(e)) = r {
                        tracing::debug!(unit, error = %e, "a following unit didn't gain its tenant's read copy now");
                    }
                });
            }
            (Step::Finish(voters), _) => {
                let Some(m) = w.desc.moving.clone() else {
                    continue;
                };
                let how = MoveEnd::Done(voters);
                match units::end_move_unit(dc.as_ref(), w.tenant, w.desc.unit, m.from, m.to, &how)
                    .await
                {
                    Ok(Some(d)) => {
                        if let Some(dir) = node_engine::unit_directory() {
                            dir.put(d.clone());
                        }
                        let secs = Duration::from_millis(now_ms().saturating_sub(m.since_ms))
                            .as_secs_f64();
                        metrics::counter!("sprig_unit_moves_total", "result" => "done")
                            .increment(1);
                        metrics::histogram!("sprig_unit_move_seconds").record(secs);
                        tracing::info!(
                            event = "decision",
                            kind = "unit.moved",
                            unit = w.unit,
                            tenant = w.tenant,
                            from = m.from,
                            to = m.to,
                            voters = ?d.voters,
                            home = d.home,
                            secs,
                            "a unit's replica moved"
                        );
                    }
                    Ok(None) => {}
                    Err(e) => {
                        tracing::debug!(tenant = w.tenant, error = %e, "a finished move's descriptor wasn't written now");
                    }
                }
            }
            (Step::Abandon(why), _) => {
                let Some(m) = w.desc.moving.clone() else {
                    continue;
                };
                abandon(dc, &w, &m, why).await;
            }
            (Step::HandOff(to), _) => {
                let unit = w.unit;
                // The target first gets WARM_FOR to load the tenant's catalog.
                let warm_since = PROMOTED
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get_or_insert_with(HashMap::new)
                    .entry(unit)
                    .or_insert_with(Instant::now)
                    .elapsed();
                if warm_since < WARM_FOR {
                    continue;
                }
                // Claimed and run beside the other steps, as a copy is: its
                // archive pass may wait up to its bound on a slow location,
                // and no other unit's step waits behind it (review20 L1).
                if !claim(unit) {
                    continue;
                }
                let recent = {
                    let mut g = HANDED.lock().unwrap_or_else(PoisonError::into_inner);
                    let h = g.get_or_insert_with(HashMap::new);
                    h.retain(|_, t| t.elapsed() < Duration::from_secs(3));
                    match h.entry(unit) {
                        std::collections::hash_map::Entry::Occupied(_) => true,
                        std::collections::hash_map::Entry::Vacant(v) => {
                            v.insert(Instant::now());
                            false
                        }
                    }
                };
                if recent {
                    release(unit);
                } else {
                    tokio::spawn(async move {
                        let _ = tokio::task::spawn_blocking(move || hand_off(unit, to)).await;
                        PROMOTED
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .get_or_insert_with(HashMap::new)
                            .remove(&unit);
                        release(unit);
                    });
                }
            }
            (s @ (Step::Replace | Step::Promote | Step::Remove), _) => {
                let Some(m) = w.desc.moving.clone() else {
                    continue;
                };
                // The per-unit residency check (SE2101) before `to` gets a
                // copy.
                if !matches!(s, Step::Remove) {
                    let to_dc = super::dcs::dc_of_node(m.to)
                        .unwrap_or_else(|| super::dcs::dc_of(dc.as_ref()));
                    if !super::dcs::allows(w.tenant, &to_dc).await {
                        if w.own {
                            abandon(
                                dc,
                                &w,
                                &m,
                                "the tenant's residency doesn't allow the target's DC",
                            )
                            .await;
                        }
                        continue;
                    }
                }
                if !claim(w.unit) {
                    continue;
                }
                let dc = Arc::clone(dc);
                tokio::spawn(async move {
                    let unit = w.unit;
                    let (from, to) = (m.from, m.to);
                    let started = Instant::now();
                    let r = tokio::task::spawn_blocking(move || match s {
                        Step::Promote => promote(unit, to),
                        Step::Remove => remove_voter(unit, from),
                        _ => replace(unit, from, to),
                    })
                    .await
                    .map_err(|e| sprig_common::SprigError::internal(e.to_string()))
                    .and_then(|r| r);
                    release(unit);
                    match r {
                        Ok(()) => tracing::info!(
                            unit,
                            from,
                            to,
                            ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                            "move: the target holds the unit and replaced the source in its group"
                        ),
                        Err(e) if e.message.contains("busy") || e.message.contains("timed out") => {
                            // Another change is running, or the copy goes on:
                            // the next pass tries again (the learner keeps
                            // what it received).
                            tracing::debug!(unit, error = %e, "move: not finished in this step");
                        }
                        Err(e) => {
                            // Give up only while this node still leads the unit
                            // and the target isn't a voter yet; otherwise the
                            // move went on elsewhere and the next pass sees it.
                            let still = tokio::task::spawn_blocking(move || {
                                node_engine::engine_raft()
                                    .and_then(|r| r.node().status(unit))
                                    .is_some_and(|st| st.is_leader && !st.voters.contains(&to))
                            })
                            .await
                            .unwrap_or(false);
                            if w.own && still {
                                tracing::warn!(unit, from, to, error = %e, "move: the copy failed; giving the move up");
                                abandon(&dc, &w, &m, "the copy failed").await;
                            } else {
                                tracing::info!(unit, from, to, error = %e, "move: a step ended early; the move goes on from the group's state");
                            }
                        }
                    }
                });
            }
            _ => {}
        }
    }
}

fn claim(unit: u64) -> bool {
    let mut b = busy();
    let set = b.get_or_insert_with(HashSet::new);
    if set.len() >= MOVES_AT_ONCE || set.contains(&unit) {
        return false;
    }
    set.insert(unit);
    true
}

fn release(unit: u64) {
    busy().get_or_insert_with(HashSet::new).remove(&unit);
}

async fn abandon(dc: &Arc<dyn MetaStore>, w: &Work, m: &UnitMove, why: &str) {
    let (unit, to) = (w.unit, m.to);
    let still_learner = tokio::task::spawn_blocking(move || {
        node_engine::engine_raft()
            .and_then(|r| r.node().status(unit))
            .is_some_and(|s| s.learners.contains(&to))
    })
    .await
    .unwrap_or(false);
    if still_learner {
        let _ = tokio::task::spawn_blocking(move || remove_learner(unit, to)).await;
    }
    avoid(w.unit, m.to);
    match units::end_move_unit(
        dc.as_ref(),
        w.tenant,
        w.desc.unit,
        m.from,
        m.to,
        &MoveEnd::Abandoned,
    )
    .await
    {
        Ok(Some(d)) => {
            if let Some(dir) = node_engine::unit_directory() {
                dir.put(d);
            }
            metrics::counter!("sprig_unit_moves_total", "result" => "abandoned").increment(1);
            tracing::warn!(
                event = "decision",
                kind = "unit.move_abandoned",
                unit = w.unit,
                tenant = w.tenant,
                from = m.from,
                to = m.to,
                why,
                "a unit's replica move was given up"
            );
        }
        Ok(None) => {}
        Err(e) => tracing::debug!(tenant = w.tenant, error = %e, "a move wasn't given up now"),
    }
}

/// Loads `tenant`'s catalog into this node's cache once per move (keyed by
/// when the move was asked for), in the background.
fn warm(tenant: u64, since_ms: u64) {
    let fresh = {
        let mut g = WARMED.lock().unwrap_or_else(PoisonError::into_inner);
        let set = g.get_or_insert_with(HashSet::new);
        if set.len() > 10_000 {
            set.clear();
        }
        set.insert((tenant, since_ms))
    };
    if !fresh {
        return;
    }
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return;
    };
    rt.spawn(async move {
        let started = Instant::now();
        let mut tries = 0u32;
        // Until it loads: one failed try (a read barrier the leader didn't
        // answer in time, or one backing off) would leave the new leader's
        // first sessions waiting for the load (SE1876).
        let r = loop {
            tries += 1;
            match crate::reader::tenant_value_latest(&crate::read_copies::READ_COPIES, tenant).await
            {
                Ok(_) => break Ok(()),
                Err(_) if started.elapsed() < WARM_TRIES_FOR => {
                    tokio::time::sleep(WARM_RETRY).await;
                }
                Err(e) => break Err(e),
            }
        };
        let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match r {
            Ok(()) => tracing::info!(
                tenant,
                ms,
                tries,
                "move: the target loaded the tenant's catalog ahead of its leadership"
            ),
            Err(e) => tracing::info!(
                tenant,
                ms,
                tries,
                error = %e,
                "move: the target couldn't load the tenant's catalog ahead of its leadership"
            ),
        }
    });
}

/// How quickly a target takes the leader's entries, seen from the leader
/// (SE2125): when each new last index appeared here, and when the target's
/// match passed it.
#[derive(Debug)]
struct AckWatch {
    began: Instant,
    /// Indexes not yet acked, with when they were first seen here.
    pending: VecDeque<(Instant, u64)>,
    /// When an entry was last seen slower than [`TARGET_ACK_LAG`].
    slow_at: Option<Instant>,
    /// The slowest ack seen (or the oldest still waiting).
    worst: Duration,
}

impl AckWatch {
    fn new(now: Instant) -> Self {
        Self {
            began: now,
            pending: VecDeque::new(),
            slow_at: None,
            worst: Duration::ZERO,
        }
    }

    /// At `now` the leader's log ends at `last` and the target matches it
    /// up to `matched`.
    fn observe(&mut self, now: Instant, last: u64, matched: u64) {
        if self.pending.back().is_none_or(|&(_, i)| last > i) && last > matched {
            self.pending.push_back((now, last));
        }
        while let Some(&(t, i)) = self.pending.front() {
            if i > matched {
                break;
            }
            self.saw(now, now.saturating_duration_since(t));
            self.pending.pop_front();
        }
        if let Some(&(t, _)) = self.pending.front() {
            let waiting = now.saturating_duration_since(t);
            if waiting > TARGET_ACK_LAG {
                self.saw(now, waiting);
            }
        }
    }

    fn saw(&mut self, now: Instant, lag: Duration) {
        self.worst = self.worst.max(lag);
        if lag > TARGET_ACK_LAG {
            self.slow_at = Some(now);
        }
    }

    /// Watched for a whole window, and no ack in its last window was slow.
    fn ready(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.began) >= TARGET_ACK_WINDOW
            && self
                .slow_at
                .is_none_or(|t| now.saturating_duration_since(t) >= TARGET_ACK_WINDOW)
    }
}

/// The hand-off's wait for its target from [`HAND_OFF_SETTLE_VAR`]'s value:
/// `None` (no wait) when unset, 0 or not a number; else at most
/// [`HAND_OFF_SETTLE_MAX`].
fn settle_max(v: Option<&str>) -> Option<Duration> {
    let ms = v?.trim().parse::<u64>().ok().filter(|&ms| ms > 0)?;
    Some(Duration::from_millis(ms).min(HAND_OFF_SETTLE_MAX))
}

/// Waits, at most `max`, until `to` takes `unit`'s entries quickly
/// ([`AckWatch`]): writes go on as usual meanwhile. Past `max` the hand-off
/// goes ahead anyway, so a move never hangs on a slow disk. Counted in
/// `sprig_move_handoff_waits_total` by `outcome`.
fn wait_for_target(node: &sprig_raft::Node, unit: u64, to: u64, max: Duration) -> Duration {
    let began = Instant::now();
    let mut watch = AckWatch::new(began);
    let outcome = loop {
        let now = Instant::now();
        let (Some(st), Some(m)) = (node.status(unit), node.matched(unit, to)) else {
            break "unknown";
        };
        watch.observe(now, st.last_index, m);
        if watch.ready(now) {
            break "ready";
        }
        if now.saturating_duration_since(began) >= max {
            break "timeout";
        }
        std::thread::sleep(Duration::from_millis(2));
    };
    let waited = began.elapsed();
    metrics::counter!("sprig_move_handoff_waits_total", "outcome" => outcome).increment(1);
    let waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX);
    let worst_ack_ms = u64::try_from(watch.worst.as_millis()).unwrap_or(u64::MAX);
    if outcome == "timeout" {
        tracing::warn!(
            unit,
            to,
            waited_ms,
            worst_ack_ms,
            "move: the target still acked slowly after the hand-off's wait; handing over anyway"
        );
    } else {
        tracing::info!(
            unit,
            to,
            waited_ms,
            worst_ack_ms,
            outcome,
            "move: the hand-off waited for the target to take entries quickly"
        );
    }
    waited
}

/// Hands `unit`'s leadership to `to` and waits briefly for it to land,
/// after the unit's archive is uploaded up to what this node applied
/// (SE2426 (c)).
fn hand_off(unit: u64, to: u64) {
    let Some(raft) = node_engine::engine_raft() else {
        return;
    };
    let node = raft.node();
    // The target may have joined by a snapshot past entries this node's
    // archive hasn't uploaded yet: they go up first (promote uploaded up to
    // its own change; this covers what came since). Past the bound the
    // move goes on, and the new leader's archive notes the gap and asks for
    // a new backup (SE2426 (c)).
    let (found, archived_ms) = archive_pass(&RaftGroup(raft), unit, node.id(), to, "hand-off");
    if found == sprig_backup::LeaveArchive::NotLeader {
        return;
    }
    // First, if set, the target must keep up without waiting on its volume
    // (SE2125).
    let settled = settle_max(std::env::var(HAND_OFF_SETTLE_VAR).ok().as_deref())
        .map_or(Duration::ZERO, |max| wait_for_target(node, unit, to, max));
    let started = Instant::now();
    // Until the new leader is known here, a write refused here goes back to
    // its client at once (TRYAGAIN) instead of being retried in place,
    // where it can't commit before the hand-off ends (SE1878).
    let _handing = node_engine::HandingOff::start(unit);
    // The writes already proposed here are answered here first (new ones
    // are refused as retryable meanwhile): left in flight, they would learn
    // their outcome only from the new leader (SE830).
    let drained = match node.transfer_leader_drained(unit, to, HAND_OFF_DRAIN) {
        Ok(d) => d,
        Err(e) => {
            tracing::debug!(unit, to, error = %e, "move: leadership transfer refused");
            return;
        }
    };
    while started.elapsed() < Duration::from_secs(2) {
        if node.status(unit).is_some_and(|s| s.leader == Some(to)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    // The tenant's sessions here close now, not at the watcher's next look.
    crate::forward::watch::nudge();
    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    metrics::counter!("sprig_node_leader_transfers_total", "reason" => "move").increment(1);
    tracing::info!(
        unit,
        to,
        ms,
        drain_ms = u64::try_from(drained.as_millis()).unwrap_or(u64::MAX),
        settle_ms = u64::try_from(settled.as_millis()).unwrap_or(u64::MAX),
        archive_ms = archived_ms,
        "move: the leaving node handed the unit's leadership over"
    );
}

/// `unit`'s archive uploaded up to what this leader applied, before a
/// step takes a voter out or adds one that joined by a snapshot (SE2426
/// (c)), at most [`crate::backup::archive_before_hand_off`]'s bound: what it
/// found, and how long it took. Logged; a timeout is a warning (the next
/// leader's take-over flags the gap and asks for a new backup).
fn archive_pass(
    g: &dyn Group,
    unit: u64,
    from: u64,
    to: u64,
    step: &'static str,
) -> (sprig_backup::LeaveArchive, u64) {
    let started = Instant::now();
    let found = g.archive(unit);
    let archive_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    tracing::info!(
        unit,
        from,
        to,
        step,
        archive_ms,
        archived = found.complete(),
        found = ?found,
        "move: the archive pass before the voter change ended"
    );
    if found == sprig_backup::LeaveArchive::TimedOut {
        tracing::warn!(
            unit,
            from,
            to,
            step,
            waited_ms = archive_ms,
            "move: the unit's archive didn't reach what this leader applied in time; the move goes on, \
             and a later leader's archive notes the gap and asks for a new backup"
        );
    }
    (found, archive_ms)
}

/// A change of `unit`'s membership a move step makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    /// The target joins as a learner.
    AddLearner,
    /// The learner becomes a voter.
    AddVoter,
}

/// What a move step does to a unit's group, on its leader: the raft node
/// and the archive here, or a test's script (the steps' order, review20
/// M1, L4).
trait Group {
    /// The group as this node sees it, and how far `to` holds its log.
    fn look(&self, unit: u64, to: u64) -> Option<Caught>;
    /// One membership change, waited for.
    fn change(&self, unit: u64, change: Change, node: u64) -> sprig_common::Result<()>;
    /// The archive pass ([`crate::backup::archive_before_hand_off`]).
    fn archive(&self, unit: u64) -> sprig_backup::LeaveArchive;
    /// The joint change putting `to` in `from`'s place
    /// ([`sprig_raft::EngineNode::replace_replica`]).
    fn replace_replica(
        &self,
        unit: u64,
        from: u64,
        to: u64,
        left: Duration,
    ) -> sprig_common::Result<()>;
}

/// [`Group`] on this node's raft node and backup service.
struct RaftGroup(&'static sprig_raft::EngineNode);

impl Group for RaftGroup {
    fn look(&self, unit: u64, to: u64) -> Option<Caught> {
        let node = self.0.node();
        node.status(unit).map(|st| Caught {
            leads: st.is_leader,
            leader: st.leader,
            committed: st.committed,
            matched: node.matched(unit, to),
            member: st.learners.contains(&to) || st.voters.contains(&to),
        })
    }

    fn change(&self, unit: u64, change: Change, node: u64) -> sprig_common::Result<()> {
        use sprig_raft::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
        let err = |m: String| sprig_common::SprigError::internal(m);
        let mut c = ConfChangeSingle::default();
        c.set_change_type(match change {
            Change::AddLearner => ConfChangeType::AddLearnerNode,
            Change::AddVoter => ConfChangeType::AddNode,
        });
        c.node_id = node;
        let mut cc = ConfChangeV2::default();
        cc.mut_changes().push(c);
        let slot = self
            .0
            .node()
            .change_membership(unit, cc)
            .map_err(|e| err(e.to_string()))?;
        slot.wait_timeout(Duration::from_secs(30))
            .ok_or_else(|| {
                err(match change {
                    Change::AddLearner => "adding the target as a learner: no answer".into(),
                    Change::AddVoter => "promoting the target: no answer".into(),
                })
            })?
            .map(|_| ())
            .map_err(|e| err(e.to_string()))
    }

    fn archive(&self, unit: u64) -> sprig_backup::LeaveArchive {
        crate::backup::archive_before_hand_off(unit)
    }

    fn replace_replica(
        &self,
        unit: u64,
        from: u64,
        to: u64,
        left: Duration,
    ) -> sprig_common::Result<()> {
        self.0
            .replace_replica(sprig_engine::UnitId(unit), from, to, left)
            .map_err(|e| sprig_common::SprigError::internal(e.to_string()))
    }
}

fn raft_group() -> sprig_common::Result<RaftGroup> {
    node_engine::engine_raft()
        .map(RaftGroup)
        .ok_or_else(|| sprig_common::SprigError::internal("the node doesn't replicate"))
}

/// `to` joins `unit`'s group and takes `from`'s place (on its leader).
///
/// Before the change that takes `from` out, once `to` holds the log, the
/// unit's archive is uploaded up to what this leader applied (SE2426 (c)):
/// `to` joined by a snapshot, and any voter may lead next (this move, the
/// spread leaders' preference, an election); a voter whose log starts past
/// the archive's head would leave the entries between them in no archive
/// once the last voter holding them is gone.
fn replace(unit: u64, from: u64, to: u64) -> sprig_common::Result<()> {
    replace_on(
        &raft_group()?,
        unit,
        from,
        to,
        Instant::now() + REPLACE_STEP,
    )
}

fn replace_on(
    g: &dyn Group,
    unit: u64,
    from: u64,
    to: u64,
    deadline: Instant,
) -> sprig_common::Result<()> {
    catch_up(g, unit, to, deadline, true)?;
    archive_pass(g, unit, from, to, "replace");
    // Given up meanwhile (`Step::Abandon` removes the learner): the joint
    // change would add it back and make it a voter against the descriptor
    // (review20 L4).
    if g.look(unit, to).is_some_and(|c| !c.member) {
        return Err(sprig_common::SprigError::internal(format!(
            "the target {to} left unit {unit}'s group during the archive pass (the move was given up); \
             no voter change"
        )));
    }
    let left = deadline
        .checked_duration_since(Instant::now())
        .unwrap_or(Duration::from_secs(1));
    g.replace_replica(unit, from, to, left)
}

/// `to` joins `unit`'s group as a learner (unless it is in it already) and
/// takes everything committed, by `deadline` (on the unit's leader). With
/// `leading`, a leadership lost meanwhile ends the wait.
fn catch_up(
    g: &dyn Group,
    unit: u64,
    to: u64,
    deadline: Instant,
    leading: bool,
) -> sprig_common::Result<()> {
    let c = g.look(unit, to).ok_or_else(|| {
        sprig_common::SprigError::internal(format!("unit {unit} isn't held here"))
    })?;
    if !c.member {
        g.change(unit, Change::AddLearner, to)?;
    }
    wait_caught_up(unit, deadline, leading, &mut || g.look(unit, to))
}

/// What [`wait_caught_up`] reads of a unit's group on each turn.
#[derive(Debug, Clone, Copy)]
struct Caught {
    /// This node leads the group.
    leads: bool,
    /// The leader this node knows.
    leader: Option<u64>,
    /// The group's commit index.
    committed: u64,
    /// How far the target's log matches the leader's.
    matched: Option<u64>,
    /// The target is a learner or a voter of the group.
    member: bool,
}

/// Waits until the target holds everything committed (`look` reads the
/// group; `None`: the unit isn't held here), by `deadline`. Past it, an
/// error saying "timed out": the move's next pass tries again, the learner
/// keeping what it received, as before (a move older than
/// [`MOVE_TIMEOUT`] is given up). With `leading`, a leadership lost
/// meanwhile ends the wait.
fn wait_caught_up(
    unit: u64,
    deadline: Instant,
    leading: bool,
    look: &mut dyn FnMut() -> Option<Caught>,
) -> sprig_common::Result<()> {
    let err = |m: String| sprig_common::SprigError::internal(m);
    loop {
        let c = look().ok_or_else(|| err(format!("unit {unit} isn't held here")))?;
        if leading && !c.leads {
            return Err(err(format!(
                "this node no longer leads unit {unit} (leader {:?})",
                c.leader
            )));
        }
        if c.matched.is_some_and(|m| m >= c.committed) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(err(
                "the target: timed out waiting for it to catch up".into()
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// `to` joins `unit`'s group as a learner, catches up and becomes a voter
/// beside the others (on its leader, the move's leaving node). Before it
/// votes, the unit's archive is uploaded up to what this leader applied, as
/// before `replace`'s joint change (review20 M1): `to` joined by a
/// snapshot, and an election while it votes beside the others (before the
/// hand-off) may make it the leader.
fn promote(unit: u64, to: u64) -> sprig_common::Result<()> {
    promote_on(&raft_group()?, unit, to, Instant::now() + REPLACE_STEP)
}

fn promote_on(g: &dyn Group, unit: u64, to: u64, deadline: Instant) -> sprig_common::Result<()> {
    catch_up(g, unit, to, deadline, false)?;
    archive_pass(g, unit, 0, to, "promote");
    g.change(unit, Change::AddVoter, to)?;
    tracing::info!(
        unit,
        to,
        "move: the target caught up and votes beside the source"
    );
    Ok(())
}

/// Takes voter `from` out of `unit`'s group (on its leader, `from` not
/// leading).
fn remove_voter(unit: u64, from: u64) -> sprig_common::Result<()> {
    remove_learner(unit, from)
}

/// Adds learner `l` (a read copy its descriptor lists) to `unit`'s group,
/// on its leader: `l` creates its replica when the leader's first message
/// arrives and catches up from a snapshot and the log, as a tenant's read
/// copy does.
fn add_learner(unit: u64, l: u64) -> sprig_common::Result<()> {
    use sprig_raft::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
    let raft = node_engine::engine_raft()
        .ok_or_else(|| sprig_common::SprigError::internal("the node doesn't replicate"))?;
    let mut c = ConfChangeSingle::default();
    c.set_change_type(ConfChangeType::AddLearnerNode);
    c.node_id = l;
    let mut cc = ConfChangeV2::default();
    cc.mut_changes().push(c);
    let slot = raft
        .node()
        .change_membership(unit, cc)
        .map_err(|e| sprig_common::SprigError::internal(e.to_string()))?;
    slot.wait_timeout(Duration::from_secs(10))
        .ok_or_else(|| sprig_common::SprigError::internal("adding a learner: no answer"))?
        .map_err(|e| sprig_common::SprigError::internal(e.to_string()))?;
    tracing::info!(
        unit,
        learner = l,
        "read copies: a unit following its tenant gained the tenant's read copy"
    );
    Ok(())
}

/// Removes learner `l` from `unit`'s group (on its leader).
fn remove_learner(unit: u64, l: u64) -> sprig_common::Result<()> {
    use sprig_raft::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
    let raft = node_engine::engine_raft()
        .ok_or_else(|| sprig_common::SprigError::internal("the node doesn't replicate"))?;
    let mut c = ConfChangeSingle::default();
    c.set_change_type(ConfChangeType::RemoveNode);
    c.node_id = l;
    let mut cc = ConfChangeV2::default();
    cc.mut_changes().push(c);
    let slot = raft
        .node()
        .change_membership(unit, cc)
        .map_err(|e| sprig_common::SprigError::internal(e.to_string()))?;
    slot.wait_timeout(Duration::from_secs(10))
        .ok_or_else(|| sprig_common::SprigError::internal("removing a learner: no answer"))?
        .map_err(|e| sprig_common::SprigError::internal(e.to_string()))?;
    tracing::info!(
        unit,
        learner = l,
        "move: took a node out of the unit's group"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A unit's group as a test scripts it: every call recorded.
    struct Script {
        calls: std::cell::RefCell<Vec<String>>,
        /// `to` is a learner or voter (until the archive pass, with
        /// `leaves_at_archive`).
        member: std::cell::Cell<bool>,
        leaves_at_archive: bool,
        archive: sprig_backup::LeaveArchive,
    }

    impl Script {
        fn new(member: bool, archive: sprig_backup::LeaveArchive) -> Self {
            Self {
                calls: std::cell::RefCell::new(Vec::new()),
                member: std::cell::Cell::new(member),
                leaves_at_archive: false,
                archive,
            }
        }

        fn calls(&self) -> Vec<String> {
            self.calls.borrow().clone()
        }
    }

    impl Group for Script {
        fn look(&self, _unit: u64, _to: u64) -> Option<Caught> {
            Some(Caught {
                leads: true,
                leader: Some(1),
                committed: 100,
                matched: self.member.get().then_some(100),
                member: self.member.get(),
            })
        }

        fn change(&self, _unit: u64, change: Change, _node: u64) -> sprig_common::Result<()> {
            if change == Change::AddLearner {
                self.member.set(true);
            }
            self.calls.borrow_mut().push(format!("{change:?}"));
            Ok(())
        }

        fn archive(&self, _unit: u64) -> sprig_backup::LeaveArchive {
            self.calls.borrow_mut().push("archive".into());
            if self.leaves_at_archive {
                self.member.set(false);
            }
            self.archive
        }

        fn replace_replica(
            &self,
            _unit: u64,
            _from: u64,
            _to: u64,
            _left: Duration,
        ) -> sprig_common::Result<()> {
            self.calls.borrow_mut().push("replace_replica".into());
            Ok(())
        }
    }

    /// review20 M1: on the leaving leader, the target joined by a snapshot
    /// votes only after the unit's archive reached what this leader
    /// applied, as before `replace`'s joint change, so an election before
    /// the hand-off can't leave entries in no archive. Past the bound the
    /// target still becomes a voter (a move never waits on backups).
    #[test]
    fn a_promoted_target_votes_only_after_the_archive_pass() {
        use sprig_backup::LeaveArchive;
        let later = Instant::now() + Duration::from_secs(5);
        let g = Script::new(false, LeaveArchive::Done);
        promote_on(&g, 7, 4, later).unwrap();
        assert_eq!(g.calls(), ["AddLearner", "archive", "AddVoter"]);
        let g = Script::new(true, LeaveArchive::TimedOut);
        promote_on(&g, 7, 4, later).unwrap();
        assert_eq!(g.calls(), ["archive", "AddVoter"]);
        // The same order before a joint change.
        let g = Script::new(false, LeaveArchive::Done);
        replace_on(&g, 7, 2, 4, later).unwrap();
        assert_eq!(g.calls(), ["AddLearner", "archive", "replace_replica"]);
    }

    /// review20 L4: a move given up while its archive pass ran (its learner
    /// removed) isn't made by the joint change after it, which would add
    /// the target back as a voter against the descriptor.
    #[test]
    fn a_move_given_up_during_the_archive_pass_makes_no_voter_change() {
        let mut g = Script::new(true, sprig_backup::LeaveArchive::Done);
        g.leaves_at_archive = true;
        let e = replace_on(&g, 7, 2, 4, Instant::now() + Duration::from_secs(5)).unwrap_err();
        assert!(e.message.contains("left unit 7's group"), "{e}");
        assert_eq!(g.calls(), ["archive"]);
    }

    /// SE2426 (c): a learner that never catches up ends the wait at its
    /// bound with "timed out" (the move's next pass tries again, as before:
    /// the move doesn't hang, and no archive pass or voter change comes
    /// first); a leadership lost meanwhile ends it at once; one that
    /// catches up returns.
    #[test]
    fn a_learner_that_doesnt_catch_up_ends_the_wait_at_its_bound() {
        let bound = Duration::from_millis(200);
        let stuck = |leads: bool| {
            move || {
                Some(Caught {
                    leads,
                    leader: Some(1),
                    committed: 100,
                    matched: Some(50),
                    member: true,
                })
            }
        };
        let t0 = Instant::now();
        let e = wait_caught_up(7, t0 + bound, true, &mut stuck(true)).unwrap_err();
        let took = t0.elapsed();
        assert!(e.message.contains("timed out"), "{e}");
        assert!(
            took >= bound && took < bound + Duration::from_millis(500),
            "{took:?}"
        );
        let t0 = Instant::now();
        let e = wait_caught_up(7, t0 + bound, true, &mut stuck(false)).unwrap_err();
        assert!(e.message.contains("no longer leads"), "{e}");
        assert!(t0.elapsed() < Duration::from_millis(100));
        // Not leading isn't asked of a promotion on the leaving node.
        let e = wait_caught_up(7, Instant::now() + bound, false, &mut stuck(false)).unwrap_err();
        assert!(e.message.contains("timed out"), "{e}");
        let mut turns = 0;
        let mut slow = || {
            turns += 1;
            Some(Caught {
                leads: true,
                leader: Some(1),
                committed: 100,
                matched: Some(if turns > 5 { 100 } else { 90 }),
                member: true,
            })
        };
        wait_caught_up(7, Instant::now() + Duration::from_secs(5), true, &mut slow).unwrap();
        assert!(wait_caught_up(7, Instant::now(), true, &mut || None).is_err());
    }

    /// SE2125: a target that acks within 30 ms for half a second is ready;
    /// one slow ack (its volume still busy) restarts the window; an entry
    /// not yet acked past 30 ms counts as slow; an idle unit is ready.
    #[test]
    fn a_target_is_ready_once_it_acks_quickly_for_a_window() {
        let t0 = Instant::now();
        let ms = |n: u64| t0 + Duration::from_millis(n);
        let mut w = AckWatch::new(t0);
        // Entries every 5 ms, acked 5 ms later: ready after the window.
        for k in 0..200u64 {
            w.observe(ms(k * 5), k + 1, k);
        }
        assert!(w.ready(ms(995)));
        assert!(w.worst <= Duration::from_millis(10), "{:?}", w.worst);
        // A busy target: entry 300 at 1000 ms acked only at 1120 ms.
        let mut w = AckWatch::new(t0);
        w.observe(ms(1000), 300, 299);
        w.observe(ms(1040), 300, 299); // still waiting, 40 ms: slow
        assert!(!w.ready(ms(1040)));
        w.observe(ms(1120), 301, 300);
        assert_eq!(w.worst, Duration::from_millis(120));
        assert!(!w.ready(ms(1500)), "slow at 1120: not before 1620");
        w.observe(ms(1125), 301, 301);
        assert!(w.ready(ms(1620)));
        // No writes at all: ready after the window.
        let mut w = AckWatch::new(t0);
        w.observe(ms(0), 50, 50);
        w.observe(ms(600), 50, 50);
        assert!(!w.ready(ms(400)));
        assert!(w.ready(ms(600)));
        assert_eq!(w.worst, Duration::ZERO);
    }

    /// SE2125: the hand-off's wait is off unless set; capped at 5 s.
    #[test]
    fn the_hand_off_waits_only_when_set() {
        assert_eq!(settle_max(None), None);
        assert_eq!(settle_max(Some("0")), None);
        assert_eq!(settle_max(Some("soon")), None);
        assert_eq!(
            settle_max(Some(" 2000 ")),
            Some(Duration::from_millis(2000))
        );
        assert_eq!(settle_max(Some("60000")), Some(HAND_OFF_SETTLE_MAX));
    }

    fn mv(from: u64, to: u64) -> UnitMove {
        UnitMove {
            from,
            to,
            since_ms: 0,
            home_was: from,
            reason: String::new(),
        }
    }

    fn seen<'a>(me: u64, voters: &'a [u64], matched: &'a HashMap<u64, u64>) -> Seen<'a> {
        Seen {
            me,
            own: true,
            voters,
            outgoing: &[],
            matched,
            committed: 10,
            groups_done: true,
            age: Duration::from_secs(5),
        }
    }

    #[test]
    fn the_leader_copies_then_the_descriptor_follows() {
        let m = mv(1, 4);
        let matched = HashMap::from([(1, 10), (2, 10), (3, 9), (4, 10)]);
        let none = |_| false;
        let all = |_| true;
        // A follower of the move leads: it copies.
        assert_eq!(
            decide(&m, &seen(2, &[1, 2, 3], &matched), none, all),
            Step::Replace
        );
        // The leaving node leads: the target becomes a fourth voter first,
        // then the leadership goes to it in one transfer ...
        assert_eq!(
            decide(&m, &seen(1, &[1, 2, 3], &matched), none, all),
            Step::Promote
        );
        assert_eq!(
            decide(&m, &seen(1, &[1, 2, 3, 4], &matched), none, all),
            Step::HandOff(4)
        );
        // ... not before the target has the whole log.
        let lagging = HashMap::from([(1, 10), (2, 10), (3, 9), (4, 7)]);
        assert_eq!(
            decide(&m, &seen(1, &[1, 2, 3, 4], &lagging), none, all),
            Step::Wait
        );
        // ... else to the most caught-up voter that may lead.
        assert_eq!(
            decide(&m, &seen(1, &[1, 2, 3, 4], &matched), none, |n| n == 3),
            Step::HandOff(3)
        );
        // The new leader takes the source out.
        assert_eq!(
            decide(&m, &seen(4, &[1, 2, 3, 4], &matched), none, all),
            Step::Remove
        );
        // Swapped in: finish, once the partition groups are done too.
        assert_eq!(
            decide(&m, &seen(2, &[2, 3, 4], &matched), none, all),
            Step::Finish(vec![2, 3, 4])
        );
        let mut s = seen(2, &[2, 3, 4], &matched);
        s.groups_done = false;
        assert_eq!(decide(&m, &s, none, all), Step::Wait);
        // A joint configuration still open: wait.
        let mut s = seen(2, &[2, 3, 4], &matched);
        s.outgoing = &[1, 2, 3];
        assert_eq!(decide(&m, &s, none, all), Step::Wait);
    }

    #[test]
    fn moves_give_way_to_re_replication_and_odd_states() {
        let m = mv(1, 4);
        let matched = HashMap::new();
        let all = |_| true;
        assert_eq!(
            decide(&m, &seen(2, &[1, 2, 3], &matched), |n| n == 3, all),
            Step::Abandon("a copy is on a lost node: re-replication goes first")
        );
        assert!(matches!(
            decide(&m, &seen(2, &[1, 2, 4], &matched), |_| false, all),
            Step::Abandon(_)
        ));
        assert!(matches!(
            decide(&m, &seen(2, &[2, 3, 5], &matched), |_| false, all),
            Step::Abandon(_)
        ));
        let mut s = seen(2, &[1, 2, 3], &matched);
        s.age = MOVE_TIMEOUT + Duration::from_secs(1);
        assert!(matches!(decide(&m, &s, |_| false, all), Step::Abandon(_)));
        // A partition group never gives a move up itself.
        let mut s = seen(2, &[1, 2, 4], &matched);
        s.own = false;
        assert_eq!(decide(&m, &s, |_| false, all), Step::Wait);
        // ... and finishes its own part without writing anything.
        let mut s = seen(2, &[2, 3, 4], &matched);
        s.own = false;
        assert_eq!(decide(&m, &s, |_| false, all), Step::Wait);
    }

    #[test]
    fn partition_groups_follow_their_tenants_descriptor() {
        let d = UnitDescriptor {
            tenant: 7,
            unit: 7,
            voters: vec![2, 3, 4],
            learners: vec![6],
            home: 2,
            generation: 3,
            moving: None,
            last_move: None,
            ..Default::default()
        };
        assert_eq!(follow_descriptor(&d, &[2, 3, 4], &[6]), (None, None));
        assert_eq!(follow_descriptor(&d, &[2, 3, 4], &[5]), (Some(5), None));
        assert_eq!(follow_descriptor(&d, &[1, 2, 3], &[]), (Some(1), Some(4)));
        // Two voters off: left to re-replication and moves.
        assert_eq!(follow_descriptor(&d, &[1, 5, 3], &[]), (None, None));
        // A standby learner (another DC's copy, SE2101) stays.
        let with = UnitDescriptor {
            standby: vec![sprig_catalog::units::ReplicaDc {
                node: 9,
                dc: "dc-b".into(),
            }],
            ..d
        };
        assert_eq!(follow_descriptor(&with, &[2, 3, 4], &[6, 9]), (None, None));
        // A standby the unit lacks joins it (SE2102), after the read copies.
        assert_eq!(follow_descriptor(&with, &[2, 3, 4], &[]), (None, Some(6)));
        assert_eq!(follow_descriptor(&with, &[2, 3, 4], &[6]), (None, Some(9)));
    }

    /// SE2186 (readcopy's gap 3): a unit that follows its tenant's
    /// descriptor (a partition group, a shard unit placed with its tenant)
    /// gains the descriptor's read copies. Before, the read-copies
    /// reconciler skipped it (it has no descriptor of its own) and following
    /// only removed learners, so a read copy held the tenant's own unit but
    /// none of its partition groups or shards: a reader there reading a
    /// split table found no copy (39110), and a stream read as empty.
    #[test]
    fn a_following_unit_gains_its_tenants_read_copies() {
        let d = UnitDescriptor {
            tenant: 7,
            unit: 7,
            voters: vec![2, 3, 4],
            learners: vec![6],
            home: 2,
            generation: 3,
            ..Default::default()
        };
        assert_ne!(follow_descriptor(&d, &[2, 3, 4], &[]), (None, None));
        assert_eq!(follow_descriptor(&d, &[2, 3, 4], &[]), (None, Some(6)));
        // Held already, or a voter there: nothing to add.
        assert_eq!(follow_descriptor(&d, &[2, 3, 4], &[6]), (None, None));
        assert_eq!(follow_descriptor(&d, &[2, 3, 6], &[]), (Some(6), Some(4)));
        // A learner that went first leaves, then the new one joins.
        assert_eq!(follow_descriptor(&d, &[2, 3, 4], &[5]), (Some(5), None));
        // The read copy goes: the unit's learner leaves.
        let gone = UnitDescriptor {
            learners: Vec::new(),
            ..d
        };
        assert_eq!(follow_descriptor(&gone, &[2, 3, 4], &[6]), (Some(6), None));
    }
}
