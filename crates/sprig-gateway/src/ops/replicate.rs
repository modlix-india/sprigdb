//! Re-replication, on each unit's leader, and stale replicas leaving.
//!
//! ```text
//! every 2 s, for each tenant unit led here (units placed per tenant):
//!   a voter on a lost node (dead or removed) → replace it:
//!     new := the descriptor's learner, if it is usable; else the usable
//!            node (active, places units, gateway ready, not a member) in a
//!            failure domain no other voter has, fewest units, ties by a
//!            hash of unit and node
//!     1. descriptor: learners += new                  (generation + 1)
//!     2. Raft: new joins as a learner, gets a snapshot and the log, then
//!        one joint change makes it a voter in place of the lost one
//!     3. descriptor: voters := Raft's voters, learners -= new,
//!        home := this node if the home was lost        (generation + 1)
//!   a learner on a lost node → removed from the group
//!   never a standby (another DC's copy, SE2101) or a read copy placed in
//!   another DC as the new voter, never a node of another DC, and only
//!   where the tenant's residency allows (`ops::dcs::allows`)
//! a unit without a descriptor of its own (a partition group, a shard
//! placed with its tenant) takes the replacement the descriptor it follows
//! names (no descriptor writes of its own); a shard unit placed on its own
//! (S1b) is re-replicated from its own descriptor, as a tenant's unit
//! at most REBUILDS units at once per node
//!
//! every 10 s: a unit held here whose descriptor (generation > 0) lists
//! this node neither as voter nor learner nor standby leaves this node
//! (tombstone, keys cleared): a node that was dead or removed while its
//! units moved; a unit homed in another DC, by this DC's copy of its
//! descriptor (`standby-units/`, SE2101)
//! ```
//!
//! The descriptor is written after Raft's change, never before it, so a
//! node never drops a replica Raft still counts; and the replacement is in
//! the descriptor (as a learner) before it joins, so it never drops the
//! replica it is being given.
//!
//! An operator's replacement (`POST /admin/v1/engine/replicas:replace`,
//! [`replace_lost`]) takes the same steps for each unit holding the lost
//! node, right away (the node needn't be marked lost first), with the
//! unit's leadership moved to the node that runs it. A unit being
//! replaced (by either) is claimed here ([`replacing`]): the other one, and
//! the read copies' reconciler ([`crate::read_copies`]), leave it alone
//! until it is done, so none of them removes the learner another just
//! added (SE1132).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_catalog::units::{self, NODE_ACTIVE, UnitDescriptor};
use sprig_meta::{ListOpts, MetaStore, Record, Versioned};

use super::nodes;
use crate::node_engine;

/// Units one node re-replicates at once.
pub const REBUILDS: usize = 4;
/// How long one replacement may take (learner, snapshot, catch-up, change).
const REPLACE_TIMEOUT: Duration = Duration::from_secs(180);

/// Units being re-replicated from this node now.
static BUSY: Mutex<Option<HashSet<u64>>> = Mutex::new(None);

fn busy() -> std::sync::MutexGuard<'static, Option<HashSet<u64>>> {
    BUSY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether `unit` is being replaced from this node now (re-replication or
/// an operator's replacement): its learners are the replacement's.
#[must_use]
pub fn replacing(unit: u64) -> bool {
    busy().as_ref().is_some_and(|s| s.contains(&unit))
}

/// Claims `unit` for an operator's replacement, waiting (until `deadline`)
/// while re-replication works on it. Whether it was claimed.
async fn claim(unit: u64, deadline: Instant) -> bool {
    loop {
        if busy().get_or_insert_with(HashSet::new).insert(unit) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn release(unit: u64) {
    busy().get_or_insert_with(HashSet::new).remove(&unit);
}

/// Nodes an operator's replacement took out of units here, and when: unit
/// 0's copy keeper ([`super::peers`]) doesn't give them a copy back while
/// their records still say active (a node is marked dead only after
/// `replication.dead_node_minutes`).
static REPLACED: Mutex<Option<HashMap<u64, Instant>>> = Mutex::new(None);
const REPLACED_FOR: Duration = Duration::from_secs(900);

fn note_replaced(node: u64) {
    let mut g = REPLACED.lock().unwrap_or_else(PoisonError::into_inner);
    let m = g.get_or_insert_with(HashMap::new);
    m.retain(|_, t| t.elapsed() < REPLACED_FOR);
    m.insert(node, Instant::now());
}

/// Whether an operator's replacement took `node` out of units here
/// lately (see [`note_replaced`]).
#[must_use]
pub fn replaced_away(node: u64) -> bool {
    REPLACED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|m| m.get(&node))
        .is_some_and(|t| t.elapsed() < REPLACED_FOR)
}

/// Replacements that failed: (unit, node) → when; that node isn't chosen
/// for that unit again for [`AVOID_FOR`].
static AVOID: Mutex<Option<HashMap<(u64, u64), Instant>>> = Mutex::new(None);
const AVOID_FOR: Duration = Duration::from_secs(300);

fn avoided(unit: u64, node: u64) -> bool {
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

pub(super) fn start(dc: &Arc<dyn MetaStore>, stop: sprig_common::CancellationToken) {
    let store = Arc::clone(dc);
    let until = stop.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = until.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
            if let Err(e) = pass(&store).await {
                tracing::debug!(error = %e, "re-replication pass failed");
            }
        }
    });
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(10)) => {}
            }
            let _ = tokio::task::spawn_blocking(drop_stale).await;
        }
    });
}

/// A unit led here with a member on a lost node.
#[derive(Debug, Clone)]
struct Work {
    unit: u64,
    tenant: u64,
    /// The unit whose descriptor it follows (`node_engine::placed_by`).
    owner: u64,
    /// It has a descriptor of its own (`unit == owner`): the tenant's unit
    /// or a shard unit placed on its own; else it follows `owner`'s.
    own: bool,
    lost_voter: Option<u64>,
    lost_learners: Vec<u64>,
    voters: Vec<u64>,
    learners: Vec<u64>,
}

/// Whether `unit`'s descriptor (its tenant's) names a voter on a lost
/// node: its leader is (or will be) re-replicating it.
#[must_use]
pub fn short_of_copies(unit: u64) -> bool {
    node_engine::unit_directory()
        .and_then(|d| node_engine::descriptor_of(&d, unit))
        .is_some_and(|d| d.voters.iter().any(|v| nodes::is_lost(*v)))
}

/// The units led here that hold a member on a lost node.
fn work() -> Vec<Work> {
    let (Some(raft), Some(dir)) = (node_engine::engine_raft(), node_engine::unit_directory())
    else {
        return Vec::new();
    };
    if !node_engine::raft_placed() || nodes::directory().is_none() {
        return Vec::new();
    }
    let node = raft.node();
    let mut out = Vec::new();
    for g in node.groups() {
        if g >= sprig_engine::NODE_UNIT.0 {
            continue;
        }
        let tenant = node_engine::tenant_of_unit(g);
        let owner = node_engine::placed_by(&dir, g);
        if tenant == 0 || dir.get(owner).is_none() {
            continue;
        }
        let Some(st) = node.status(g) else { continue };
        if !st.is_leader || !st.voters_outgoing.is_empty() {
            continue;
        }
        let lost_voter = st.voters.iter().copied().find(|v| nodes::is_lost(*v));
        let lost_learners: Vec<u64> = st
            .learners
            .iter()
            .copied()
            .filter(|l| nodes::is_lost(*l))
            .collect();
        if lost_voter.is_none() && lost_learners.is_empty() {
            // Nothing lost: a tenant's own descriptor's voters must match
            // Raft's (a replacement whose last write failed leaves the old
            // voters). Learners are read copies, kept by their own
            // reconciler from the descriptor; they are left alone here.
            // A planned move's leader writes the descriptor itself.
            if g == owner
                && let Some(d) = dir.get(owner)
                && d.moving.is_none()
            {
                let mut v = st.voters.clone();
                v.sort_unstable();
                let mut dv = d.voters.clone();
                dv.sort_unstable();
                if dv != v {
                    out.push(Work {
                        unit: g,
                        tenant,
                        owner,
                        own: true,
                        lost_voter: None,
                        lost_learners: Vec::new(),
                        voters: st.voters,
                        learners: st.learners,
                    });
                }
            }
            continue;
        }
        out.push(Work {
            unit: g,
            tenant,
            owner,
            own: g == owner,
            lost_voter,
            lost_learners,
            voters: st.voters,
            learners: st.learners,
        });
    }
    out
}

/// Raft ids whose gateway registration is ready now.
pub(super) async fn ready_nodes(dc: &dyn MetaStore) -> sprig_common::Result<BTreeSet<u64>> {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Gw {
        state: String,
        #[serde(default)]
        raft_node: Option<u64>,
    }
    impl Versioned for Gw {
        const V: u32 = 1;
    }
    let prefix = dc.tier().key("gateways/")?;
    let page = dc
        .list(
            &prefix,
            ListOpts {
                limit: 10_000,
                ..ListOpts::default()
            },
        )
        .await?;
    Ok(page
        .kvs
        .iter()
        .filter_map(|kv| Record::<Gw>::decode(&kv.value).ok())
        .filter(|g| g.body.state == "ready")
        .filter_map(|g| g.body.raft_node)
        .collect())
}

/// A node usable as a new replica of a unit: what the choice sees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// Its Raft id.
    pub id: u64,
    /// Its failure domain (empty: one of its own).
    pub failure_domain: String,
    /// Units it holds a copy of.
    pub units: usize,
}

fn mix(a: u64, b: u64) -> u64 {
    let mut x = a.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ b.wrapping_mul(0xC2B2_AE3D_27D4_EB4F);
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x
}

/// Whether `n` is a copy of `d`'s unit in its home DC: not one of its
/// standbys, nor a read copy placed in another DC (SE2101).
#[must_use]
pub fn home_copy(d: &UnitDescriptor, n: u64) -> bool {
    !d.is_standby(n) && d.learner_dc(n).is_none()
}

/// The descriptor's read copy that replaces a lost voter of a unit with a
/// descriptor of its own: a learner `usable` here that isn't a voter
/// (`voters`, Raft's), and never a standby or a read copy placed in
/// another DC (SE2101): a voter never leaves the home DC this way.
#[must_use]
pub fn learner_replacement(
    d: &UnitDescriptor,
    voters: &[u64],
    usable: impl Fn(u64) -> bool,
) -> Option<u64> {
    d.learners
        .iter()
        .copied()
        .find(|n| !voters.contains(n) && home_copy(d, *n) && usable(*n))
}

/// Chooses the node that replaces a lost voter of `unit`: among
/// `candidates` (already usable and not members), one in a failure domain
/// none of `kept_domains` has (if any such exists, else any), with the
/// fewest units, ties broken by a hash of the unit and the node (so the
/// leaders of many units replaced at once spread them).
#[must_use]
pub fn choose(unit: u64, candidates: &[Candidate], kept_domains: &[String]) -> Option<u64> {
    let domain = |c: &Candidate| {
        if c.failure_domain.is_empty() {
            format!("\u{0}node-{}", c.id)
        } else {
            c.failure_domain.clone()
        }
    };
    let fresh: Vec<&Candidate> = candidates
        .iter()
        .filter(|c| !kept_domains.contains(&domain(c)))
        .collect();
    let pool: Vec<&Candidate> = if fresh.is_empty() {
        candidates.iter().collect()
    } else {
        fresh
    };
    pool.into_iter()
        .min_by_key(|c| (c.units, mix(unit, c.id)))
        .map(|c| c.id)
}

#[allow(clippy::too_many_lines)] // one pass: who is usable, then each unit's replacement
async fn pass(dc: &Arc<dyn MetaStore>) -> sprig_common::Result<()> {
    let work = tokio::task::spawn_blocking(work).await.unwrap_or_default();
    if work.is_empty() {
        return Ok(());
    }
    let (Some(ndir), Some(udir)) = (nodes::directory(), node_engine::unit_directory()) else {
        return Ok(());
    };
    let ready = ready_nodes(dc.as_ref()).await?;
    let all = ndir.all();
    let counts = udir.counts();
    // Voters stay in this DC (SE2101): a node of another DC (by its record)
    // is never a replacement.
    let here = super::dcs::dc_of(dc.as_ref());
    let in_dc = |id: u64| {
        all.get(&id)
            .is_some_and(|n| n.dc.is_empty() || n.dc == here)
    };
    let domain_of = |id: u64| {
        all.get(&id).map_or_else(
            || format!("\u{0}node-{id}"),
            |n| {
                if n.failure_domain.is_empty() {
                    format!("\u{0}node-{id}")
                } else {
                    n.failure_domain.clone()
                }
            },
        )
    };
    let usable = |id: u64| {
        ready.contains(&id)
            && in_dc(id)
            && all
                .get(&id)
                .is_some_and(|n| n.state == NODE_ACTIVE && n.placement)
    };
    for w in work {
        {
            let mut b = busy();
            let set = b.get_or_insert_with(HashSet::new);
            if set.len() >= REBUILDS || set.contains(&w.unit) {
                continue;
            }
            set.insert(w.unit);
        }
        let Some(desc) = udir.get(w.owner) else {
            busy().get_or_insert_with(HashSet::new).remove(&w.unit);
            continue;
        };
        let members: HashSet<u64> = w.voters.iter().chain(&w.learners).copied().collect();
        let new = match w.lost_voter {
            None => None,
            Some(_) if !w.own => {
                // A partition group follows its tenant's descriptor.
                desc.voters
                    .iter()
                    .chain(&desc.learners)
                    .copied()
                    .find(|n| !w.voters.contains(n) && !nodes::is_lost(*n) && home_copy(&desc, *n))
            }
            Some(_) => learner_replacement(&desc, &w.voters, |n| usable(n) && !avoided(w.unit, n))
                .or_else(|| {
                    let kept: Vec<String> = w
                        .voters
                        .iter()
                        .filter(|v| !nodes::is_lost(**v))
                        .map(|v| domain_of(*v))
                        .collect();
                    let cands: Vec<Candidate> = all
                        .values()
                        .filter(|n| {
                            usable(n.id)
                                && !members.contains(&n.id)
                                && !avoided(w.unit, n.id)
                                && !desc.is_standby(n.id)
                        })
                        .map(|n| Candidate {
                            id: n.id,
                            failure_domain: n.failure_domain.clone(),
                            units: counts.get(&n.id).map_or(0, |c| c.0),
                        })
                        .collect();
                    choose(w.unit, &cands, &kept)
                }),
        };
        // The per-unit residency check (SE2101): no new copy in a DC the
        // tenant doesn't allow.
        if new.is_some() && !super::dcs::allows(w.tenant, &here).await {
            busy().get_or_insert_with(HashSet::new).remove(&w.unit);
            continue;
        }
        let dc = Arc::clone(dc);
        tokio::spawn(async move {
            let unit = w.unit;
            let r = rebuild(&dc, &w, desc, new).await;
            busy().get_or_insert_with(HashSet::new).remove(&unit);
            if let Err(e) = r {
                metrics::counter!("sprig_node_rereplications_total", "result" => "failed")
                    .increment(1);
                tracing::warn!(unit, error = %e, "re-replication of a unit failed; retried");
            }
        });
    }
    Ok(())
}

#[allow(clippy::too_many_lines)] // one replacement, step by step
async fn rebuild(
    dc: &Arc<dyn MetaStore>,
    w: &Work,
    desc: UnitDescriptor,
    new: Option<u64>,
) -> sprig_common::Result<()> {
    let started = Instant::now();
    let me = nodes::me();
    // Learners on lost nodes leave the group first.
    for l in &w.lost_learners {
        let (unit, l) = (w.unit, *l);
        tokio::task::spawn_blocking(move || remove_learner(unit, l))
            .await
            .map_err(|e| sprig_common::SprigError::internal(e.to_string()))??;
        if w.own {
            units::update_unit(dc.as_ref(), w.tenant, w.owner, |d| {
                let had = d.learners.len();
                d.learners.retain(|x| *x != l);
                d.learners.len() != had
            })
            .await?;
        }
    }
    if w.lost_voter.is_none() && w.own {
        // Tidy: the descriptor takes Raft's voters and no learners.
        let mut v = w.voters.clone();
        v.sort_unstable();
        units::update_unit(dc.as_ref(), w.tenant, w.owner, |d| {
            let mut dv = d.voters.clone();
            dv.sort_unstable();
            if dv == v {
                return false;
            }
            d.voters.clone_from(&v);
            d.learners.retain(|l| !v.contains(l));
            if !d.voters.contains(&d.home) {
                d.home = me;
            }
            true
        })
        .await?;
        tracing::info!(unit = w.unit, voters = ?v, "unit descriptor brought in line with its Raft group");
        return Ok(());
    }
    let (Some(dead), Some(new)) = (w.lost_voter, new) else {
        if w.lost_voter.is_some() {
            tracing::debug!(
                unit = w.unit,
                "no usable node to re-replicate a unit to yet"
            );
        }
        return Ok(());
    };
    if w.own && !desc.learners.contains(&new) && !desc.voters.contains(&new) {
        list_learner(dc.as_ref(), w.tenant, w.owner, new).await?;
    }
    tracing::info!(
        event = "decision",
        kind = "unit.rereplicate",
        unit = w.unit,
        tenant = w.tenant,
        lost = dead,
        new,
        "re-replicating a unit whose voter is on a lost node"
    );
    let unit = w.unit;
    let raft_r = tokio::task::spawn_blocking(move || {
        let raft = node_engine::engine_raft()
            .ok_or_else(|| sprig_common::SprigError::internal("the node doesn't replicate"))?;
        raft.replace_replica(sprig_engine::UnitId(unit), dead, new, REPLACE_TIMEOUT)
            .map_err(|e| sprig_common::SprigError::internal(e.to_string()))?;
        Ok::<_, sprig_common::SprigError>(
            raft.node()
                .status(unit)
                .map(|s| s.voters)
                .unwrap_or_default(),
        )
    })
    .await
    .map_err(|e| sprig_common::SprigError::internal(e.to_string()))?;
    let voters = match raft_r {
        Ok(v) => v,
        Err(e) if e.message.contains("busy") => {
            // Another change or a leader transfer is running: try again on
            // the next pass, with the same node.
            return Err(e);
        }
        Err(e) => {
            // Give the node up for this unit for a while: take it out of
            // the group (if it is only a learner) and of the descriptor,
            // so the next pass chooses another.
            avoid(w.unit, new);
            let still_learner = tokio::task::spawn_blocking(move || {
                node_engine::engine_raft()
                    .and_then(|r| r.node().status(unit))
                    .is_some_and(|s| s.learners.contains(&new))
            })
            .await
            .unwrap_or(false);
            if still_learner {
                let _ = tokio::task::spawn_blocking(move || remove_learner(unit, new)).await;
            }
            if w.own {
                let _ = units::update_unit(dc.as_ref(), w.tenant, w.owner, |d| {
                    let had = d.learners.len();
                    d.learners.retain(|x| *x != new);
                    d.learners.len() != had
                })
                .await;
            }
            return Err(e);
        }
    };
    if w.own {
        take_voters(dc.as_ref(), w.tenant, w.owner, &voters, me, None).await?;
    }
    metrics::counter!("sprig_node_rereplications_total", "result" => "ok").increment(1);
    metrics::histogram!("sprig_node_rereplication_seconds").record(started.elapsed().as_secs_f64());
    tracing::info!(
        event = "decision",
        kind = "unit.rereplicated",
        unit = w.unit,
        tenant = w.tenant,
        lost = dead,
        new,
        ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "a unit is back at full copies"
    );
    Ok(())
}

/// Lists `new` as a learner of the descriptor of `tenant`'s unit `owner`
/// (unless it is a member already): before it joins the group, so its node
/// keeps the replica it is given (the stale-replica sweep drops what the
/// descriptor doesn't list).
async fn list_learner(
    dc: &dyn MetaStore,
    tenant: u64,
    owner: u64,
    new: u64,
) -> sprig_common::Result<()> {
    units::update_unit(dc, tenant, owner, |d| {
        if d.learners.contains(&new) || d.voters.contains(&new) {
            return false;
        }
        d.learners.push(new);
        true
    })
    .await?;
    Ok(())
}

/// After Raft's change: the descriptor of `tenant`'s unit `owner` takes the group's `voters`
/// (its learners lose them), and its home is `me` when the home left. With
/// `home_back`, the home an operator's replacement moved here goes back to
/// that node if it is still a voter and not lost.
async fn take_voters(
    dc: &dyn MetaStore,
    tenant: u64,
    owner: u64,
    voters: &[u64],
    me: u64,
    home_back: Option<u64>,
) -> sprig_common::Result<()> {
    units::update_unit(dc, tenant, owner, |d| {
        let mut v = voters.to_vec();
        v.sort_unstable();
        let mut changed = d.voters != v || d.learners.iter().any(|l| v.contains(l));
        d.voters = v;
        d.learners.retain(|l| !d.voters.contains(l));
        if let Some(h) = home_back
            && d.home != h
            && d.voters.contains(&h)
            && !nodes::is_lost(h)
        {
            d.home = h;
            changed = true;
        }
        if nodes::is_lost(d.home) || !d.voters.contains(&d.home) {
            d.home = me;
            return true;
        }
        changed
    })
    .await?;
    Ok(())
}

/// Makes `me` the home of `tenant`'s unit `owner` while an operator's replacement
/// runs here: the old home's preferred-leader thread would otherwise ask
/// for the leadership back mid-change, and on that node the read copies'
/// reconciler would drop the new learner. Returns the old home (`None`
/// when it already was `me`).
async fn home_here(
    dc: &dyn MetaStore,
    tenant: u64,
    owner: u64,
    me: u64,
) -> sprig_common::Result<Option<u64>> {
    let mut old = None;
    units::update_unit(dc, tenant, owner, |d| {
        if d.home == me {
            old = None;
            return false;
        }
        old = Some(d.home);
        d.home = me;
        true
    })
    .await?;
    Ok(old)
}

/// The longest an operator's replacement runs when the request names no
/// `timeout_seconds`: every unit holding the lost node, in all.
pub const REPLACE_LOST_TIMEOUT: Duration = Duration::from_secs(600);

/// An operator's replacement of `dead`, a lost replica, by `new` (a node
/// started with `SPRIGDB_ENGINE_RAFT_JOIN=true`, reachable at `new_addr`)
/// in every unit this node holds with `dead` among its voters, all within
/// `timeout`; the units go side by side. For each: claimed here (it waits
/// while re-replication works on the unit), its leadership moved here, the
/// new node listed as a learner in its tenant's descriptor (placed units),
/// Raft's replacement (learner, snapshot and log, one joint change), then
/// the descriptor takes Raft's voters. Idempotent: run on each surviving
/// node (each learns the new node's address); the first does the work
/// (SE1130).
///
/// # Errors
/// This node doesn't replicate, or the arguments name the same node.
pub async fn replace_lost(
    dead: u64,
    new: u64,
    new_addr: Option<std::net::SocketAddr>,
    timeout: Duration,
) -> sprig_common::Result<node_engine::ReplaceReport> {
    let deadline = Instant::now() + timeout;
    let work = tokio::task::spawn_blocking(move || node_engine::replace_work(dead, new, new_addr))
        .await
        .map_err(|e| sprig_common::SprigError::internal(e.to_string()))??;
    // From now on unit 0's copy keeper doesn't add the lost node back.
    note_replaced(dead);
    let me = node_engine::raft_node().map_or(0, |n| n.id());
    let one = |unit: u64| async move {
        if !claim(unit, deadline).await {
            return (
                unit,
                Err("re-replication of the unit is still running here".to_owned()),
            );
        }
        let r = replace_one(unit, dead, new, me, deadline).await;
        release(unit);
        (unit, r)
    };
    let done = futures::future::join_all(work.units.iter().map(|u| one(*u))).await;
    let mut report = node_engine::ReplaceReport {
        already: work.already,
        ..node_engine::ReplaceReport::default()
    };
    for (unit, r) in done {
        match r {
            Ok(()) => report.replaced.push(unit),
            Err(e) => report.failed.push((unit, e)),
        }
    }
    tracing::info!(
        dead,
        new,
        replaced = report.replaced.len(),
        already = report.already,
        failed = report.failed.len(),
        "engine: replaced a lost replica"
    );
    Ok(report)
}

/// One unit of [`replace_lost`], claimed.
async fn replace_one(
    unit: u64,
    dead: u64,
    new: u64,
    me: u64,
    deadline: Instant,
) -> Result<(), String> {
    // A placed unit: its tenant's descriptor lists the new node before it
    // joins (partition groups follow their tenant's descriptor); a tenant's
    // own unit has its home here meanwhile (`home_here`).
    let tenant = node_engine::tenant_of_unit(unit);
    let owner = node_engine::unit_directory().map_or(tenant, |d| node_engine::placed_by(&d, unit));
    let placed = unit < sprig_engine::NODE_UNIT.0
        && tenant != 0
        && node_engine::unit_directory().is_some_and(|d| d.get(owner).is_some());
    let dc = super::dc().filter(|_| placed);
    let mut home_back = None;
    if let Some(dc) = &dc
        && unit == owner
    {
        home_back = home_here(dc.as_ref(), tenant, owner, me)
            .await
            .map_err(|e| format!("making this node the unit's home: {e}"))?;
    }
    let changed =
        change_with_retries(unit, dead, new, deadline, dc.as_deref(), tenant, owner).await;
    let voters = match changed {
        Ok(v) => v,
        Err(e) => {
            // The home goes back to where it was (Raft's voters didn't change).
            if let (Some(dc), Some(h)) = (&dc, home_back) {
                let _ = units::update_unit(dc.as_ref(), tenant, owner, |d| {
                    if d.home == me && d.voters.contains(&h) {
                        d.home = h;
                        return true;
                    }
                    false
                })
                .await;
            }
            return Err(e);
        }
    };
    if let Some(dc) = &dc
        && unit == owner
    {
        take_voters(dc.as_ref(), tenant, owner, &voters, me, home_back)
            .await
            .map_err(|e| format!("the unit's descriptor after the change: {e}"))?;
    }
    tracing::info!(
        event = "decision",
        kind = "unit.replaced",
        unit,
        lost = dead,
        new,
        voters = ?voters,
        "an operator's replacement of a lost replica is done for the unit"
    );
    Ok(())
}

/// [`replace_one`]'s Raft part: the leadership here, the new node listed in
/// the descriptor (`dc`: a placed unit), Raft's replacement. The leadership
/// can move away while the change runs (a node asking for it back): it is
/// taken again and the change goes on, until `deadline`. Returns the
/// group's voters after the change.
async fn change_with_retries(
    unit: u64,
    dead: u64,
    new: u64,
    deadline: Instant,
    dc: Option<&dyn MetaStore>,
    tenant: u64,
    owner: u64,
) -> Result<Vec<u64>, String> {
    let join = |e: tokio::task::JoinError| e.to_string();
    loop {
        tokio::task::spawn_blocking(move || node_engine::lead_for_replace(unit, dead, deadline))
            .await
            .map_err(join)??;
        if let Some(dc) = dc {
            list_learner(dc, tenant, owner, new)
                .await
                .map_err(|e| format!("listing the new node in the unit's descriptor: {e}"))?;
        }
        let r = tokio::task::spawn_blocking(move || {
            node_engine::replace_in_raft(unit, dead, new, deadline)
        })
        .await
        .map_err(join)?;
        let again = matches!(
            r,
            Err(sprig_raft::RaftError::NotLeader { .. } | sprig_raft::RaftError::Busy(_))
        );
        match r {
            Ok(v) => return Ok(v),
            Err(e) if again && Instant::now() < deadline => {
                tracing::info!(
                    unit,
                    error = %e,
                    "replacing a lost replica: the leadership moved or a change is pending; again"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => return Err(e.to_string()),
        }
    }
}

/// Removes learner `l` (on a lost node) from `unit`'s group; on its leader.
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
    tracing::info!(unit, learner = l, "removed a learner on a lost node");
    Ok(())
}

/// Drops the replicas this node holds that their unit's descriptor no
/// longer lists here (module docs). Returns how many it dropped.
pub fn drop_stale() -> usize {
    let (Some(raft), Some(dir)) = (node_engine::engine_raft(), node_engine::unit_directory())
    else {
        return 0;
    };
    if !node_engine::raft_placed() || !dir.is_ready() {
        return 0;
    }
    let Ok(engine) = node_engine::engine() else {
        return 0;
    };
    let me = nodes::me();
    let node = raft.node();
    let snaps = sprig_raft::EngineSnapshots::new(engine);
    let mut dropped = 0;
    let mut by_owner: HashMap<u64, Option<UnitDescriptor>> = HashMap::new();
    let standby = node_engine::standby_directory();
    for g in node.groups() {
        if g >= sprig_engine::NODE_UNIT.0 {
            continue;
        }
        let tenant = node_engine::tenant_of_unit(g);
        if tenant == 0 {
            continue;
        }
        let owner = node_engine::placed_by(&dir, g);
        let d = by_owner.entry(owner).or_insert_with(|| {
            // Homed here, else this DC's copy of a unit homed in another DC
            // (SE2101): its own copy, or its tenant's.
            dir.get(owner).or_else(|| {
                let s = standby.as_ref()?;
                s.get(g).filter(|d| d.unit == g).or_else(|| s.get(tenant))
            })
        });
        let Some(d) = d else { continue };
        if d.generation == 0 || d.holds(me) {
            continue;
        }
        if node.status(g).is_some_and(|s| s.is_leader) {
            continue;
        }
        match node.drop_group(g) {
            Ok(true) => {
                dropped += 1;
                if let Err(e) =
                    sprig_raft::UnitSnapshots::ingest(&snaps, sprig_engine::UnitId(g), 0, &[])
                {
                    tracing::warn!(unit = g, error = %e, "engine: a stale replica's keys weren't cleared");
                }
                forget_streams(g);
                metrics::counter!("sprig_node_stale_replicas_dropped_total").increment(1);
                tracing::info!(
                    unit = g,
                    tenant,
                    generation = d.generation,
                    "engine: dropped a replica its unit's descriptor no longer lists on this node"
                );
            }
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(unit = g, error = %e, "engine: a stale replica wasn't dropped");
            }
        }
    }
    // Units the stream log still keeps floors for but this node holds no
    // replica of and isn't placed on (dropped before the stream log forgot
    // them, e.g. by an older build): forget them too.
    if let Some(streams) = crate::kafka::engine::streams() {
        for u in streams.log().floored_units() {
            if u >= sprig_engine::NODE_UNIT.0 || node.status(u).is_some() {
                continue;
            }
            let tenant = node_engine::tenant_of_unit(u);
            let placed_here = node_engine::descriptor_of(&dir, u)
                .or_else(|| {
                    let s = standby.as_ref()?;
                    s.get(u).or_else(|| s.get(tenant))
                })
                .is_some_and(|d| d.holds(me));
            if tenant != 0 && !placed_here {
                forget_streams(u);
            }
        }
    }
    dropped
}

/// The stream log forgets a unit that left this node: its partitions'
/// files go and it no longer waits for that unit's commit log (which this
/// node no longer has) before writing its manifest.
pub(crate) fn forget_streams(unit: u64) {
    if let Some(s) = crate::kafka::engine::streams() {
        let n = s.log().forget_unit(unit);
        if n > 0 {
            tracing::info!(
                unit,
                partitions = n,
                "stream log: dropped a departed unit's partitions"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(id: u64, fd: &str, units: usize) -> Candidate {
        Candidate {
            id,
            failure_domain: fd.into(),
            units,
        }
    }

    #[test]
    fn a_standby_never_becomes_a_voter_of_the_home_dc() {
        use sprig_catalog::units::ReplicaDc;
        let d = UnitDescriptor {
            tenant: 7,
            unit: 7,
            voters: vec![1, 2, 3],
            // 9 is a read copy placed in dc-b; 8 a standby listed (by an
            // older record) as a learner too; 4 a read copy here.
            learners: vec![9, 8, 4],
            home: 1,
            generation: 3,
            standby: vec![ReplicaDc {
                node: 8,
                dc: "dc-b".into(),
            }],
            learner_dcs: vec![ReplicaDc {
                node: 9,
                dc: "dc-b".into(),
            }],
            ..UnitDescriptor::default()
        };
        let voters = [1, 2];
        assert_eq!(learner_replacement(&d, &voters, |_| true), Some(4));
        assert_eq!(learner_replacement(&d, &voters, |n| n != 4), None);
        assert!(home_copy(&d, 4) && !home_copy(&d, 8) && !home_copy(&d, 9));
        // The standby keeps its replica: the stale sweep's test.
        assert!(d.holds(8) && d.holds(9) && !d.holds(5));
    }

    #[test]
    fn a_replacement_goes_to_a_fresh_domain_with_the_fewest_units() {
        let cands = [c(4, "a", 1), c(5, "b", 3), c(6, "c", 2)];
        // Domain a is kept by a surviving voter: 6 (domain c, 2 units)
        // beats 5 (domain b, 3 units); 4 is in a kept domain.
        assert_eq!(choose(9, &cands, &["a".into(), "x".into()]), Some(6));
        // Every candidate in a kept domain: the least loaded anyway.
        assert_eq!(
            choose(9, &cands, &["a".into(), "b".into(), "c".into()]),
            Some(4)
        );
        assert_eq!(choose(9, &[], &[]), None);
        // Nodes without a domain are each one of their own.
        let bare = [c(4, "", 0), c(5, "", 0)];
        let a = choose(1, &bare, &[]).unwrap();
        assert!(a == 4 || a == 5);
    }

    #[test]
    fn ties_spread_over_units() {
        let cands = [c(4, "", 0), c(5, "", 0), c(6, "", 0)];
        let picks: HashSet<u64> = (0..64).filter_map(|u| choose(u, &cands, &[])).collect();
        assert_eq!(picks.len(), 3, "equal nodes share the replacements");
    }
}
