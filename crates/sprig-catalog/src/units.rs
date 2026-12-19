//! Where each tenant's engine unit lives across nodes: unit descriptors.
//!
//! ```text
//! /sprig/dc/<dc_id>/units/<tenant_id>/<unit_id>           {voters, learners, standby, home, generation}
//! /sprig/dc/<dc_id>/standby-units/<tenant_id>/<unit_id>   a copy of a unit homed in another DC (N3)
//! /sprig/dc/<dc_id>/nodes/<raft id>                        this DC's nodes ({dc, failure_domain, state, ...})
//! /sprig/g/nodes/<raft id>                                 every DC's nodes, short ({dc, raft_addr, http, state})
//! /sprig/g/ids/raft_node                                   the highest Raft id handed out or claimed
//! ```
//!
//! **Several data centres (N3, SE2100, SE2101).** Raft ids are unique per
//! installation: a node claims its id in the global tier
//! ([`claim_raft_id`]) and two nodes with one id don't both start. Each node
//! mirrors a short record into the global tier ([`GlobalNode`]), from which
//! nodes in other DCs learn its Raft address and clock endpoint. A unit's
//! descriptor lives in its home DC's tier; a DC that holds one of its
//! replicas without being its home (a standby, a read copy in another DC)
//! keeps a copy under `standby-units/` carrying the home's generation
//! ([`put_standby_copy`]), so it can find the unit with the home DC gone
//! and its nodes never sweep the replicas they hold for it. Every field
//! the N3 milestones share (a node's `dc` and `region`; a descriptor's
//! `standby`, `learner_dcs`, `dcs`, `region`) is here, additive: records
//! written before them decode with the fields empty, and this build keeps
//! fields it doesn't know when it rewrites a record.
//!
//! The controller, as the placement driver, writes a tenant's descriptor
//! once (guarded by `Missing`) before anything is written to the unit, so
//! every rerun of a creation (after a crash, on another controller) finds
//! the same three nodes. Nodes follow the descriptors with a watch
//! ([`UnitDirectory::follow`]): a node a descriptor lists starts the unit's
//! Raft group with exactly those voters when it first hears of it, and
//! prefers the descriptor's home node as the unit's leader. The voters
//! listed are the unit's first membership; after that, Raft's own
//! configuration is the truth and the descriptor is a copy for discovery
//! (later moves raise `generation`).
//!
//! Which node leads a unit is never written here: callers keep a cache
//! corrected by "not the leader, try N" answers.
//!
//! A descriptor is deleted only with its tenant (after the tenant's catalog
//! records are gone): a node told of the deletion
//! ([`UnitDirectory::on_removed`]) drops its replicas of the tenant's units.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sprig_common::{CancellationToken, Result, SprigCode, SprigError};
use sprig_meta::{Cmp, Consistency, Key, ListOpts, MetaStore, Op, Record, Versioned, WatchEvent};

/// A unit's placement.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitDescriptor {
    /// The tenant.
    pub tenant: u64,
    /// The unit (a whole tenant's unit is the tenant id).
    pub unit: u64,
    /// The voters' node ids (Raft ids), in order.
    pub voters: Vec<u64>,
    /// Non-voting copies.
    #[serde(default)]
    pub learners: Vec<u64>,
    /// The node that should lead the unit: where the tenant's sessions run.
    pub home: u64,
    /// Raised by every forced reconfiguration and move.
    #[serde(default)]
    pub generation: u64,
    /// A planned replica move in progress ([`start_move`]): the unit's
    /// leader copies it to `to` and then takes `from` out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moving: Option<UnitMove>,
    /// The last replica move that finished (`since_ms`: when it finished):
    /// the balancer neither moves the unit again within its cooldown nor
    /// back to the node it left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_move: Option<UnitMove>,
    /// Standby learners in other DCs (N3 M18, SE2101): Raft learners the
    /// home DC's standby loop keeps, one per standby DC, apart from the
    /// read copies in `learners`. Re-replication never takes one as a
    /// voter, and the read copies' reconciler never counts or removes one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub standby: Vec<ReplicaDc>,
    /// The DCs of the learners in `learners` that live outside the home DC
    /// (read copies placed by `placement.read_copy_dcs`, SE2101); a learner
    /// not listed here is in the home DC.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub learner_dcs: Vec<ReplicaDc>,
    /// The DCs the unit's voters must be in, in order (N3 M19's D3); empty:
    /// its tenant's home DC, as before N3.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dcs: Vec<String>,
    /// The unit's region (N3 M20); empty until M20 fills it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub region: String,
    /// A unit with a descriptor of its own whose leader serves clients
    /// through its tenant's catalog (a shard of the tenant's queues: each
    /// queue's owner runs where its unit is led, SE2390): it is led only on
    /// a node holding a copy of the tenant's unit (a voter or a read copy)
    /// while one of its voters does. A node without one can't load the
    /// tenant's catalog (39110).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub with_tenant: bool,
    /// The tenant's reference unit (SE2466): the unit its reference tables
    /// live in, one per tenant, with a descriptor of its own. Its leader
    /// keeps a learner of it on every node of this DC holding a copy of the
    /// tenant's unit (a voter or a read copy) that holds no voter of it
    /// (`read_copies`, SE2565), so a join there reads the reference rows on
    /// its own node. In other DCs it gets copies only by the general rules
    /// (a standby placed as the tenant's is), and sessions there can't log
    /// in yet (SE2641, until N3).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reference: bool,
}

/// A replica outside the home DC: its node and that node's DC.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaDc {
    /// The node (Raft id).
    pub node: u64,
    /// Its DC.
    pub dc: String,
}

impl UnitDescriptor {
    /// Whether `node` holds a replica the descriptor lists: a voter, a read
    /// copy (learner) or a standby.
    #[must_use]
    pub fn holds(&self, node: u64) -> bool {
        self.voters.contains(&node) || self.learners.contains(&node) || self.is_standby(node)
    }

    /// Whether the unit is its tenant's reference unit
    /// ([`UnitDescriptor::reference`], SE2466).
    #[must_use]
    pub fn is_reference(&self) -> bool {
        self.reference
    }

    /// Whether `node` is one of the unit's standby learners.
    #[must_use]
    pub fn is_standby(&self, node: u64) -> bool {
        self.standby.iter().any(|s| s.node == node)
    }

    /// The DC of learner `node` when it lives outside the home DC.
    #[must_use]
    pub fn learner_dc(&self, node: u64) -> Option<&str> {
        self.learner_dcs
            .iter()
            .find(|l| l.node == node)
            .map(|l| l.dc.as_str())
    }
}

impl Versioned for UnitDescriptor {
    const V: u32 = 1;
}

/// A planned move of one replica of a unit from one node to another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitMove {
    /// The voter that leaves.
    pub from: u64,
    /// The node that takes its place (a learner until it has caught up).
    pub to: u64,
    /// When the move was asked for (Unix milliseconds).
    #[serde(default)]
    pub since_ms: u64,
    /// The unit's home before the move (restored when the move is given up).
    #[serde(default)]
    pub home_was: u64,
    /// Who asked and why (`balancer: ...`, `operator: ...`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
}

/// A node of the DC's engine cluster: `/sprig/dc/<dc_id>/nodes/<raft id>`,
/// written by the node when it starts. Placement takes nodes that have
/// this record and a ready gateway registration with the same Raft id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRecord {
    /// Its Raft id.
    pub id: u64,
    /// The gateway process running it (`[node] id`).
    pub gateway_id: String,
    /// The host other nodes reach it at.
    pub addr: String,
    /// Where other nodes reach its Raft traffic (`host:port`): nodes learn
    /// a node added after them from this. Empty: only the peers listed at
    /// start reach it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub raft_addr: String,
    /// Its failure domain (rack, zone); empty: a domain of its own.
    #[serde(default)]
    pub failure_domain: String,
    /// It places units per tenant (`SPRIGDB_ENGINE_PLACEMENT`, on by default
    /// on a replicated node since SE1619).
    #[serde(default)]
    pub placement: bool,
    /// `active` (takes units); `draining` (keeps its replicas, leads
    /// none); `dead` (the controller found it gone for
    /// `replication.dead_node_minutes`: its units are re-replicated);
    /// `removed` (an operator removed it: re-replicated at once).
    pub state: String,
    /// Its binary's version, as it reported it at start.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,
    /// When the node last started or `state` last changed (Unix
    /// milliseconds; 0: unknown).
    #[serde(default)]
    pub since_ms: u64,
    /// Why `state` last changed (an operator's reason, or the loop's).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// Replication features its binary has ([`RAFT_SNAPSHOT_CHUNKS`]); a
    /// record without one is a node of an older build.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub raft_features: Vec<String>,
    /// Its data centre: the DC tier it registers in, written by the node
    /// (N3, SE2100). Empty: a record from a build before N3 (its tier's DC).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub dc: String,
    /// Its region (N3 M20: its DC's `region` tag); empty until M20 fills it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub region: String,
}

/// The node takes unit snapshots in chunks ahead of their message. Leaders
/// send a node without it each snapshot whole, inside its message, as
/// builds before chunked snapshots did (a rolling upgrade).
pub const RAFT_SNAPSHOT_CHUNKS: &str = "snapshot-chunks";

impl NodeRecord {
    /// Whether the node takes unit snapshots in chunks.
    #[must_use]
    pub fn takes_snapshot_chunks(&self) -> bool {
        self.raft_features.iter().any(|f| f == RAFT_SNAPSHOT_CHUNKS)
    }
}

impl Versioned for NodeRecord {
    const V: u32 = 1;
}

/// A node that takes units and leaderships.
pub const NODE_ACTIVE: &str = "active";
/// A node leaving its leaderships (a planned stop): keeps its replicas.
pub const NODE_DRAINING: &str = "draining";
/// A node gone for longer than `replication.dead_node_minutes`.
pub const NODE_DEAD: &str = "dead";
/// A node an operator removed.
pub const NODE_REMOVED: &str = "removed";

impl NodeRecord {
    /// Whether its replicas must be replaced elsewhere.
    #[must_use]
    pub fn is_lost(&self) -> bool {
        self.state == NODE_DEAD || self.state == NODE_REMOVED
    }
}

/// `body` as a record that keeps the fields `stored` (the value it
/// replaces) has and this build doesn't know (a newer build's), so a
/// mixed-version cluster loses none of them; a fresh record when there is
/// none or this build can't write its schema version.
fn keeping<T: Versioned>(stored: Option<&[u8]>, body: T) -> Record<T> {
    match stored.and_then(|b| Record::<T>::decode(b).ok()) {
        Some(mut r) if r.writable() => {
            r.body = body;
            r
        }
        _ => Record::new(body),
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Writes (or rewrites) a node's record.
///
/// # Errors
/// The store's.
pub async fn register_node(store: &dyn MetaStore, n: &NodeRecord) -> Result<()> {
    let key = store.tier().key(&format!("nodes/{}", n.id))?;
    store
        .txn(sprig_meta::Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key,
                value: Record::new(n.clone()).encode()?,
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await
        .map(|_| ())
}

/// Records a starting node: `n` as given, except that a node an operator
/// is draining or removed keeps that state (a restart in the middle of a
/// drain stays drained until undrained; a removed node never takes units
/// again). A `dead` node that starts is `active` again. Returns the record
/// stored.
///
/// # Errors
/// The store's.
pub async fn register_starting_node(store: &dyn MetaStore, n: &NodeRecord) -> Result<NodeRecord> {
    let key = store.tier().key(&format!("nodes/{}", n.id))?;
    for _ in 0..20 {
        let old = store.get(&key, Consistency::Linearizable).await?;
        let mut rec = n.clone();
        // `since_ms` is when the node last started or changed state (the
        // controller counts a node as seen then).
        rec.since_ms = now_ms();
        let guard = if let Some(kv) = &old {
            if let Ok(prev) = Record::<NodeRecord>::decode(&kv.value) {
                let prev = prev.body;
                if prev.state == NODE_DRAINING || prev.state == NODE_REMOVED {
                    rec.state = prev.state;
                    rec.reason = prev.reason;
                } else {
                    "started".clone_into(&mut rec.reason);
                }
            }
            Cmp::ModRev(key.clone(), kv.mod_revision)
        } else {
            Cmp::Missing(key.clone())
        };
        let value = keeping(old.as_ref().map(|kv| kv.value.as_slice()), rec.clone()).encode()?;
        let r = store
            .txn(sprig_meta::Txn {
                when: vec![guard],
                then: vec![Op::Put {
                    key: key.clone(),
                    value,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(rec);
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the node's record kept changing while it was written",
    ))
}

/// Moves node `id` to state `to` when its state is one of `from` (any
/// state when `from` is empty), compare-and-set on the record. Returns the
/// record now stored, or `None` when the node has no record; a node whose
/// state isn't in `from` is returned unchanged.
///
/// # Errors
/// The store's.
pub async fn set_node_state(
    store: &dyn MetaStore,
    id: u64,
    from: &[&str],
    to: &str,
    reason: &str,
) -> Result<Option<NodeRecord>> {
    let key = store.tier().key(&format!("nodes/{id}"))?;
    for _ in 0..20 {
        let Some(kv) = store.get(&key, Consistency::Linearizable).await? else {
            return Ok(None);
        };
        let mut rec = Record::<NodeRecord>::decode(&kv.value)?.body;
        if rec.state == to || (!from.is_empty() && !from.contains(&rec.state.as_str())) {
            return Ok(Some(rec));
        }
        rec.state = to.to_owned();
        rec.reason = reason.to_owned();
        rec.since_ms = now_ms();
        let value = keeping(Some(kv.value.as_slice()), rec.clone()).encode()?;
        let r = store
            .txn(sprig_meta::Txn {
                when: vec![Cmp::ModRev(key.clone(), kv.mod_revision)],
                then: vec![Op::Put {
                    key: key.clone(),
                    value,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(Some(rec));
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the node's record kept changing while its state was set",
    ))
}

/// Rewrites `tenant`'s own unit's descriptor with `f`, compare-and-set,
/// raising its generation. `f` returns `false` to leave it as it is.
/// Returns the descriptor stored (or found), `None` when there is none.
///
/// # Errors
/// The store's.
pub async fn update(
    store: &dyn MetaStore,
    tenant: u64,
    f: impl FnMut(&mut UnitDescriptor) -> bool,
) -> Result<Option<UnitDescriptor>> {
    update_unit(store, tenant, tenant, f).await
}

/// [`update`] for any of `tenant`'s units with a descriptor of its own: the
/// tenant's unit (`unit == tenant`) or a shard unit placed on its own (S1b).
///
/// # Errors
/// The store's.
pub async fn update_unit(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
    mut f: impl FnMut(&mut UnitDescriptor) -> bool,
) -> Result<Option<UnitDescriptor>> {
    let key = unit_key(store, tenant, unit)?;
    for _ in 0..20 {
        let Some(kv) = store.get(&key, Consistency::Linearizable).await? else {
            return Ok(None);
        };
        let mut d = decode(&kv.value)?;
        if !f(&mut d) {
            return Ok(Some(d));
        }
        d.generation += 1;
        let value = keeping(Some(kv.value.as_slice()), d.clone()).encode()?;
        let r = store
            .txn(sprig_meta::Txn {
                when: vec![Cmp::ModRev(key.clone(), kv.mod_revision)],
                then: vec![Op::Put {
                    key: key.clone(),
                    value,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(Some(d));
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the unit descriptor kept changing while it was rewritten",
    ))
}

/// Asks for a replica move of `tenant`'s unit from voter `from` to node
/// `to`, compare-and-set: the descriptor records the move, lists `to` as a
/// learner (so `to` keeps the replica it is given), and names `to` home if
/// `from` was. The unit's leader then does the work and ends the move
/// ([`end_move`]). Returns the descriptor stored.
///
/// # Errors
/// 39792 when the unit has no descriptor, `from` isn't a voter or `to`
/// already holds a copy; 39470 (retryable) while another move of the unit
/// is pending; the store's.
pub async fn start_move(
    store: &dyn MetaStore,
    tenant: u64,
    from: u64,
    to: u64,
    reason: &str,
) -> Result<UnitDescriptor> {
    start_move_unit(store, tenant, tenant, from, to, reason).await
}

/// [`start_move`] for one of `tenant`'s units with a descriptor of its own.
///
/// # Errors
/// As [`start_move`].
pub async fn start_move_unit(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
    from: u64,
    to: u64,
    reason: &str,
) -> Result<UnitDescriptor> {
    let invalid = |m: String| SprigError::new(SprigCode::AdminRequestInvalid, m);
    let others = tenant_units(store, tenant).await?;
    let mut refused: Option<SprigError> = None;
    let r = update_unit(store, tenant, unit, |d| {
        refused = check_move(d, from, to)
            .and_then(|()| check_with_tenant(d, &others, from, to))
            .err();
        if refused.is_some() {
            return false;
        }
        d.moving = Some(UnitMove {
            from,
            to,
            since_ms: now_ms(),
            home_was: d.home,
            reason: reason.to_owned(),
        });
        d.learners.retain(|l| *l != to);
        d.learners.push(to);
        if d.home == from {
            d.home = to;
        }
        true
    })
    .await?;
    if let Some(e) = refused {
        return Err(e);
    }
    r.ok_or_else(|| invalid(format!("unit {unit} of tenant {tenant} has no descriptor")))
}

/// Marks `tenant`'s unit `unit` (a descriptor of its own) `with_tenant`,
/// compare-and-set (SE2390); a descriptor marked already is left as it is,
/// so reruns write nothing. `None` when the unit has no descriptor.
///
/// # Errors
/// The store's.
pub async fn mark_with_tenant(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
) -> Result<Option<UnitDescriptor>> {
    update_unit(store, tenant, unit, |d| {
        let new = !d.with_tenant;
        d.with_tenant = true;
        new
    })
    .await
}

/// Marks `tenant`'s unit `unit` (a descriptor of its own) as its
/// reference unit (SE2466): `reference` and `with_tenant`, compare-and-set;
/// a descriptor marked already is left as it is, so reruns write nothing.
/// `None` when the unit has no descriptor.
///
/// # Errors
/// The store's.
pub async fn mark_reference(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
) -> Result<Option<UnitDescriptor>> {
    update_unit(store, tenant, unit, |d| {
        let new = !d.reference || !d.with_tenant;
        d.reference = true;
        d.with_tenant = true;
        new
    })
    .await
}

/// Every descriptor of `tenant`'s units (its own and those placed on
/// their own).
async fn tenant_units(store: &dyn MetaStore, tenant: u64) -> Result<Vec<UnitDescriptor>> {
    let page = store
        .list(&tenant_prefix(store, tenant)?, ListOpts::default())
        .await?;
    Ok(page
        .kvs
        .iter()
        .filter_map(|kv| decode(&kv.value).ok())
        .collect())
}

/// `voters` with `from` replaced by `to`.
fn moved(voters: &[u64], from: u64, to: u64) -> Vec<u64> {
    voters
        .iter()
        .map(|v| if *v == from { to } else { *v })
        .collect()
}

/// Whether a unit marked `with_tenant` with voters `voters` keeps one on a
/// node of `holders` (those holding a copy of its tenant's unit, SE2391).
#[must_use]
pub fn keeps_tenant_copy(voters: &[u64], holders: &[u64]) -> bool {
    voters.iter().any(|v| holders.contains(v))
}

/// The nodes holding a copy of `tenant`'s own unit: its voters and read
/// copies, as [`UnitDescriptor::with_tenant`]'s rule counts them.
#[must_use]
pub fn tenant_holders(tenant: &UnitDescriptor) -> Vec<u64> {
    tenant
        .voters
        .iter()
        .chain(&tenant.learners)
        .copied()
        .collect()
}

/// SE2391: a move from voter `from` to node `to` of `d` (one of a tenant's
/// units; `others`, every descriptor of the tenant's units) must leave every
/// unit marked `with_tenant` (a queue shard) a voter on a node holding a
/// copy of the tenant's unit, when it has one now. Such a unit led nowhere
/// else could only be led where the tenant's catalog can't load, and its
/// queues would refuse every publish (SE2257).
///
/// # Errors
/// 39792 naming the unit left without one.
pub fn check_with_tenant(
    d: &UnitDescriptor,
    others: &[UnitDescriptor],
    from: u64,
    to: u64,
) -> Result<()> {
    let refuse = |shard: &UnitDescriptor, holders: &[u64]| {
        Err(SprigError::new(
            SprigCode::AdminRequestInvalid,
            format!(
                "moving unit {} of tenant {} from node {from} to node {to} would leave unit {} \
                 (a queue shard, led only where a copy of the tenant's unit is) with no voter \
                 among the nodes holding the tenant's unit {holders:?}; move it to one of those \
                 nodes, or add a read copy of the tenant there first",
                d.unit, d.tenant, shard.unit
            ),
        ))
    };
    if d.unit == d.tenant {
        let now = tenant_holders(d);
        let mut after = moved(&d.voters, from, to);
        after.extend(d.learners.iter().copied());
        for s in others.iter().filter(|s| s.with_tenant && s.unit != d.unit) {
            if keeps_tenant_copy(&s.voters, &now) && !keeps_tenant_copy(&s.voters, &after) {
                return refuse(s, &after);
            }
        }
        return Ok(());
    }
    if !d.with_tenant {
        return Ok(());
    }
    let Some(t) = others
        .iter()
        .find(|t| t.unit == t.tenant && t.tenant == d.tenant)
    else {
        return Ok(());
    };
    let holders = tenant_holders(t);
    if keeps_tenant_copy(&d.voters, &holders)
        && !keeps_tenant_copy(&moved(&d.voters, from, to), &holders)
    {
        return refuse(d, &holders);
    }
    Ok(())
}

/// Whether a move of `d`'s unit from `from` to `to` may start now.
///
/// # Errors
/// As [`start_move`].
pub fn check_move(d: &UnitDescriptor, from: u64, to: u64) -> Result<()> {
    let invalid = |m: String| SprigError::new(SprigCode::AdminRequestInvalid, m);
    if let Some(m) = &d.moving {
        return Err(SprigError::new(
            SprigCode::ShardBusy,
            format!(
                "unit {} is already moving from node {} to node {}",
                d.unit, m.from, m.to
            ),
        ));
    }
    if from == to || !d.voters.contains(&from) {
        return Err(invalid(format!(
            "node {from} isn't a voter of unit {} (voters {:?})",
            d.unit, d.voters
        )));
    }
    if d.voters.contains(&to) || d.learners.contains(&to) {
        return Err(invalid(format!(
            "node {to} already holds a copy of unit {}",
            d.unit
        )));
    }
    Ok(())
}

/// How a move ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveEnd {
    /// Raft's voters now (`to` in, `from` out): the descriptor takes them.
    Done(Vec<u64>),
    /// Given up: `to` leaves the learners and the old home comes back.
    Abandoned,
}

/// Ends the pending move of `tenant`'s unit (if it is still the one from
/// `from` to `to`), compare-and-set. Returns the descriptor stored.
///
/// # Errors
/// The store's.
pub async fn end_move(
    store: &dyn MetaStore,
    tenant: u64,
    from: u64,
    to: u64,
    how: &MoveEnd,
) -> Result<Option<UnitDescriptor>> {
    end_move_unit(store, tenant, tenant, from, to, how).await
}

/// [`end_move`] for one of `tenant`'s units with a descriptor of its own.
///
/// # Errors
/// The store's.
pub async fn end_move_unit(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
    from: u64,
    to: u64,
    how: &MoveEnd,
) -> Result<Option<UnitDescriptor>> {
    update_unit(store, tenant, unit, |d| {
        let Some(m) = d.moving.clone() else {
            return false;
        };
        if m.from != from || m.to != to {
            return false;
        }
        d.moving = None;
        d.learners.retain(|l| *l != to);
        match how {
            MoveEnd::Done(voters) => {
                let mut v = voters.clone();
                v.sort_unstable();
                d.voters = v;
                d.learners.retain(|l| !d.voters.contains(l));
                d.last_move = Some(UnitMove {
                    since_ms: now_ms(),
                    ..m.clone()
                });
            }
            MoveEnd::Abandoned => {
                if d.home == to && d.voters.contains(&m.home_was) {
                    d.home = m.home_was;
                }
            }
        }
        if !d.voters.contains(&d.home)
            && let Some(first) = d.voters.first()
        {
            d.home = *first;
        }
        true
    })
    .await
}

/// Names `home` the preferred leader of `tenant`'s unit (a leadership
/// move), compare-and-set; `home` must be one of its voters. Returns the
/// descriptor stored.
///
/// # Errors
/// 39792 when there is no descriptor or `home` isn't a voter; the store's.
pub async fn set_home(store: &dyn MetaStore, tenant: u64, home: u64) -> Result<UnitDescriptor> {
    set_home_unit(store, tenant, tenant, home).await
}

/// [`set_home`] for one of `tenant`'s units with a descriptor of its own.
///
/// # Errors
/// As [`set_home`].
pub async fn set_home_unit(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
    home: u64,
) -> Result<UnitDescriptor> {
    let mut not_voter = false;
    let r = update_unit(store, tenant, unit, |d| {
        not_voter = !d.voters.contains(&home);
        if not_voter || d.home == home {
            return false;
        }
        d.home = home;
        true
    })
    .await?;
    match r {
        Some(_) if not_voter => Err(SprigError::new(
            SprigCode::AdminRequestInvalid,
            format!("node {home} isn't a voter of unit {unit} of tenant {tenant}"),
        )),
        Some(d) => Ok(d),
        None => Err(SprigError::new(
            SprigCode::AdminRequestInvalid,
            format!("unit {unit} of tenant {tenant} has no descriptor"),
        )),
    }
}

/// The DC's node records, kept in memory by a watch of `nodes/`.
#[derive(Default)]
pub struct NodeDirectory {
    nodes: RwLock<HashMap<u64, NodeRecord>>,
    ready: AtomicBool,
}

impl std::fmt::Debug for NodeDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeDirectory")
            .field("nodes", &self.nodes)
            .finish_non_exhaustive()
    }
}

impl NodeDirectory {
    /// An empty directory; [`NodeDirectory::follow`] fills it.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Node `id`'s record.
    #[must_use]
    pub fn get(&self, id: u64) -> Option<NodeRecord> {
        self.nodes
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    /// Every record held, by id.
    #[must_use]
    pub fn all(&self) -> BTreeMap<u64, NodeRecord> {
        self.nodes
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect()
    }

    /// Whether the first listing has been read.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Node `id`'s state; `None` when it has no record (or none read yet).
    #[must_use]
    pub fn state(&self, id: u64) -> Option<String> {
        self.get(id).map(|n| n.state)
    }

    /// Records a node (tests, and a node after writing its own).
    pub fn put(&self, n: NodeRecord) {
        self.nodes
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(n.id, n);
    }

    /// Keeps the directory equal to `store`'s node records until `stop`.
    pub async fn follow(self: Arc<Self>, store: Arc<dyn MetaStore>, stop: CancellationToken) {
        let mut backoff = Duration::from_millis(100);
        while !stop.is_cancelled() {
            match self.follow_once(store.as_ref(), &stop).await {
                Ok(()) => return,
                Err(e) => {
                    tracing::warn!(error = %e, "node records: watch failed; listing again");
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
    }

    async fn follow_once(&self, store: &dyn MetaStore, stop: &CancellationToken) -> Result<()> {
        let prefix = store.tier().key("nodes/")?;
        let page = store
            .list(
                &prefix,
                ListOpts {
                    limit: 10_000,
                    ..ListOpts::default()
                },
            )
            .await?;
        let map: HashMap<u64, NodeRecord> = page
            .kvs
            .iter()
            .filter_map(|kv| Record::<NodeRecord>::decode(&kv.value).ok())
            .map(|r| (r.body.id, r.body))
            .collect();
        *self.nodes.write().unwrap_or_else(PoisonError::into_inner) = map;
        self.ready.store(true, Ordering::Release);
        let mut w = store.watch(&prefix, page.revision + 1).await?;
        loop {
            let ev = tokio::select! {
                () = stop.cancelled() => return Ok(()),
                ev = w.next() => ev,
            };
            match ev {
                None => return Err(SprigError::internal("the node record watch ended")),
                Some(Err(e)) => return Err(e),
                Some(Ok(WatchEvent::Put(kv))) => {
                    if let Ok(r) = Record::<NodeRecord>::decode(&kv.value) {
                        self.put(r.body);
                    }
                }
                Some(Ok(WatchEvent::Delete { key, .. })) => {
                    let s = key.as_str();
                    if let Some(id) = s
                        .rsplit_once('/')
                        .and_then(|(_, id)| id.parse::<u64>().ok())
                    {
                        self.nodes
                            .write()
                            .unwrap_or_else(PoisonError::into_inner)
                            .remove(&id);
                    }
                }
                Some(Ok(WatchEvent::Compacted { .. })) => {
                    return Err(SprigError::internal("the node record watch was compacted"));
                }
                Some(Ok(_)) => {}
            }
        }
    }
}

/// Every node record of the DC.
///
/// # Errors
/// The store's.
pub async fn nodes(store: &dyn MetaStore) -> Result<Vec<NodeRecord>> {
    let prefix = store.tier().key("nodes/")?;
    let page = store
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
        .filter_map(|kv| Record::<NodeRecord>::decode(&kv.value).ok())
        .map(|r| r.body)
        .collect())
}

/// The prefix of every descriptor in a DC.
///
/// # Errors
/// The tier's key error.
pub fn all_prefix(store: &dyn MetaStore) -> Result<Key> {
    store.tier().key("units/")
}

/// The prefix of `tenant`'s descriptors.
///
/// # Errors
/// The tier's key error.
pub fn tenant_prefix(store: &dyn MetaStore, tenant: u64) -> Result<Key> {
    store.tier().key(&format!("units/{tenant}/"))
}

/// The key of one descriptor.
///
/// # Errors
/// The tier's key error.
pub fn unit_key(store: &dyn MetaStore, tenant: u64, unit: u64) -> Result<Key> {
    store.tier().key(&format!("units/{tenant}/{unit}"))
}

fn decode(b: &[u8]) -> Result<UnitDescriptor> {
    Record::<UnitDescriptor>::decode(b).map(|r| r.body)
}

/// Writes `desc` unless the unit already has a descriptor, while `guard`
/// holds (the controller's leadership); returns the one stored (the
/// existing one wins, so every rerun of a creation agrees).
///
/// # Errors
/// The store's; 39504 when `guard` failed and nothing is stored.
pub async fn place_once(
    store: &dyn MetaStore,
    desc: &UnitDescriptor,
    guard: &[Cmp],
) -> Result<UnitDescriptor> {
    let key = unit_key(store, desc.tenant, desc.unit)?;
    let value = Record::new(desc.clone()).encode()?;
    let mut when = vec![Cmp::Missing(key.clone())];
    when.extend_from_slice(guard);
    let r = store
        .txn(sprig_meta::Txn {
            when,
            then: vec![Op::Put {
                key: key.clone(),
                value,
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await?;
    if r.succeeded {
        return Ok(desc.clone());
    }
    match store.get(&key, Consistency::Linearizable).await? {
        Some(kv) => decode(&kv.value),
        None => Err(SprigError::new(
            SprigCode::NotLeader,
            "this controller no longer leads the DC",
        )),
    }
}

/// Adds `d`'s copies to per-node counts of (units held, units homed), as
/// [`UnitDirectory::counts`] counts them: each voter and each learner (a
/// read copy, or a move's target) holds one unit; the home is home to it.
pub fn count_copies(d: &UnitDescriptor, c: &mut BTreeMap<u64, (usize, usize)>) {
    for n in d
        .voters
        .iter()
        .chain(d.learners.iter().filter(|l| !d.voters.contains(l)))
    {
        c.entry(*n).or_default().0 += 1;
    }
    c.entry(d.home).or_default().1 += 1;
}

/// `tenant`'s own unit's descriptor.
///
/// # Errors
/// The store's.
pub async fn read(store: &dyn MetaStore, tenant: u64) -> Result<Option<UnitDescriptor>> {
    let key = unit_key(store, tenant, tenant)?;
    match store.get(&key, Consistency::Linearizable).await? {
        Some(kv) => decode(&kv.value).map(Some),
        None => Ok(None),
    }
}

/// The descriptor of one of `tenant`'s units, when it has one of its own
/// (a shard unit placed on its own, S1b; `unit == tenant`: [`read`]).
///
/// # Errors
/// The store's.
pub async fn read_unit(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
) -> Result<Option<UnitDescriptor>> {
    let key = unit_key(store, tenant, unit)?;
    match store.get(&key, Consistency::Linearizable).await? {
        Some(kv) => decode(&kv.value).map(Some),
        None => Ok(None),
    }
}

/// Every descriptor in the DC: tenants' own units' and shard units placed
/// on their own (S1b).
///
/// # Errors
/// The store's.
pub async fn list(store: &dyn MetaStore) -> Result<Vec<UnitDescriptor>> {
    let prefix = all_prefix(store)?;
    let mut out = Vec::new();
    let mut opts = ListOpts {
        limit: 5_000,
        ..ListOpts::default()
    };
    loop {
        let page = store.list(&prefix, opts.clone()).await?;
        for kv in &page.kvs {
            match decode(&kv.value) {
                Ok(d) => out.push(d),
                Err(e) => {
                    tracing::warn!(key = %kv.key.as_str(), error = %e, "a unit descriptor doesn't decode");
                }
            }
        }
        match (page.more, page.kvs.last()) {
            (true, Some(last)) => {
                opts.at = Some(page.revision);
                opts.after = Some(last.key.clone());
            }
            _ => return Ok(out),
        }
    }
}

/// Deletes `tenant`'s descriptors (its unit leaves every node).
///
/// # Errors
/// The store's.
pub async fn remove(store: &dyn MetaStore, tenant: u64) -> Result<()> {
    let prefix = tenant_prefix(store, tenant)?;
    let page = store.list(&prefix, ListOpts::default()).await?;
    if page.kvs.is_empty() {
        return Ok(());
    }
    store
        .txn(sprig_meta::Txn {
            when: Vec::new(),
            then: page.kvs.into_iter().map(|kv| Op::Delete(kv.key)).collect(),
            otherwise: Vec::new(),
        })
        .await
        .map(|_| ())
}

/// Deletes the descriptor of one of `tenant`'s shard units placed on its
/// own (S1b: the shard was retired by a split or merge). The unit then
/// follows its tenant's descriptor again. Refuses the tenant's own unit
/// ([`remove`] takes the whole tenant).
///
/// # Errors
/// 39792 for the tenant's own unit; the store's.
pub async fn remove_unit(store: &dyn MetaStore, tenant: u64, unit: u64) -> Result<()> {
    if unit == tenant {
        return Err(SprigError::new(
            SprigCode::AdminRequestInvalid,
            "a tenant's own unit's descriptor goes only with the tenant",
        ));
    }
    store
        .txn(sprig_meta::Txn {
            when: Vec::new(),
            then: vec![Op::Delete(unit_key(store, tenant, unit)?)],
            otherwise: Vec::new(),
        })
        .await
        .map(|_| ())
}

/// The tenant of a descriptor key `.../units/<tenant>/<unit>`.
fn tenant_of(key: &Key) -> Option<(u64, u64)> {
    let s = key.as_str();
    let rest = &s[s.rfind("units/")? + "units/".len()..];
    let (t, u) = rest.split_once('/')?;
    Some((t.parse().ok()?, u.parse().ok()?))
}

/// What a directory calls with a unit whose descriptor was deleted.
type RemovedHook = Arc<dyn Fn(u64) + Send + Sync>;

/// The descriptors of a DC, kept in memory by a watch: what a node asks on
/// its Raft thread (so it answers from memory only).
#[derive(Default)]
pub struct UnitDirectory {
    /// By unit id.
    units: RwLock<HashMap<u64, UnitDescriptor>>,
    /// The first full listing has been read.
    ready: AtomicBool,
    /// Called with each unit whose descriptor the watch saw deleted (or
    /// that a new listing no longer has).
    removed: RwLock<Option<RemovedHook>>,
}

impl std::fmt::Debug for UnitDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitDirectory")
            .field("units", &self.units)
            .field("ready", &self.ready)
            .finish_non_exhaustive()
    }
}

impl UnitDirectory {
    /// An empty directory; [`UnitDirectory::follow`] fills it.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The descriptor of `unit`.
    #[must_use]
    pub fn get(&self, unit: u64) -> Option<UnitDescriptor> {
        self.units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&unit)
            .cloned()
    }

    /// Whether the first listing has been read: before it, "not placed"
    /// means "not known yet".
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Records a descriptor (tests, and the controller after writing one).
    pub fn put(&self, d: UnitDescriptor) {
        self.units
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(d.unit, d);
    }

    /// Forgets a unit.
    pub fn forget(&self, unit: u64) {
        self.units
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&unit);
    }

    /// Every descriptor held.
    #[must_use]
    pub fn all(&self) -> Vec<UnitDescriptor> {
        self.units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    /// `tenant`'s reference unit's descriptor (a descriptor of its own
    /// marked [`UnitDescriptor::reference`], SE2466), if it has one.
    #[must_use]
    pub fn reference_of(&self, tenant: u64) -> Option<UnitDescriptor> {
        self.units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .find(|d| d.tenant == tenant && d.reference)
            .cloned()
    }

    /// The descriptors of `tenant`'s units with a descriptor of their own
    /// (its own unit's included).
    #[must_use]
    pub fn of_tenant(&self, tenant: u64) -> Vec<UnitDescriptor> {
        self.units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|d| d.tenant == tenant)
            .cloned()
            .collect()
    }

    /// Per node id: how many units it holds a copy of (voters and learners:
    /// a read copy stores the whole unit and applies every change, as a
    /// voter that doesn't lead does; SE2185) and how many it is home to.
    #[must_use]
    pub fn counts(&self) -> BTreeMap<u64, (usize, usize)> {
        let mut c: BTreeMap<u64, (usize, usize)> = BTreeMap::new();
        for d in self
            .units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
        {
            count_copies(d, &mut c);
        }
        c
    }

    /// Calls `f` with each unit whose descriptor is deleted from now on
    /// (seen by the watch, or missing from a new listing of a directory
    /// that had it): the unit's tenant is gone.
    pub fn on_removed(&self, f: impl Fn(u64) + Send + Sync + 'static) {
        *self.removed.write().unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(f));
    }

    fn removed(&self, unit: u64) {
        let hook = self
            .removed
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(f) = hook {
            f(unit);
        }
    }

    fn replace(&self, all: Vec<UnitDescriptor>) {
        let map: HashMap<u64, UnitDescriptor> = all.into_iter().map(|d| (d.unit, d)).collect();
        let gone: Vec<u64> = {
            let mut units = self.units.write().unwrap_or_else(PoisonError::into_inner);
            let gone = units
                .keys()
                .filter(|u| !map.contains_key(u))
                .copied()
                .collect();
            *units = map;
            gone
        };
        self.ready.store(true, Ordering::Release);
        for u in gone {
            self.removed(u);
        }
    }

    /// Keeps the directory equal to `store`'s descriptors until `stop`:
    /// lists them, then watches from the listing's revision, listing again
    /// after a compaction or an error.
    pub async fn follow(self: Arc<Self>, store: Arc<dyn MetaStore>, stop: CancellationToken) {
        self.follow_prefix(store, "units/", stop).await;
    }

    /// [`UnitDirectory::follow`] for the copies this DC keeps of units
    /// homed in other DCs (`standby-units/`, [`put_standby_copy`]).
    pub async fn follow_standby(
        self: Arc<Self>,
        store: Arc<dyn MetaStore>,
        stop: CancellationToken,
    ) {
        self.follow_prefix(store, STANDBY_UNITS, stop).await;
    }

    async fn follow_prefix(
        self: Arc<Self>,
        store: Arc<dyn MetaStore>,
        rel: &'static str,
        stop: CancellationToken,
    ) {
        let mut backoff = Duration::from_millis(100);
        while !stop.is_cancelled() {
            match self.follow_once(store.as_ref(), rel, &stop).await {
                Ok(()) => return,
                Err(e) => {
                    tracing::warn!(error = %e, "unit descriptors: watch failed; listing again");
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
    }

    async fn follow_once(
        &self,
        store: &dyn MetaStore,
        rel: &str,
        stop: &CancellationToken,
    ) -> Result<()> {
        let prefix = store.tier().key(rel)?;
        let mut all = Vec::new();
        let mut opts = ListOpts {
            limit: 5_000,
            ..ListOpts::default()
        };
        let revision = loop {
            let page = store.list(&prefix, opts.clone()).await?;
            for kv in &page.kvs {
                if let Ok(d) = decode(&kv.value) {
                    all.push(d);
                }
            }
            match (page.more, page.kvs.last()) {
                (true, Some(last)) => {
                    opts.at = Some(page.revision);
                    opts.after = Some(last.key.clone());
                }
                _ => break page.revision,
            }
        };
        self.replace(all);
        let mut w = store.watch(&prefix, revision + 1).await?;
        loop {
            let ev = tokio::select! {
                () = stop.cancelled() => return Ok(()),
                ev = w.next() => ev,
            };
            match ev {
                None => {
                    return Err(SprigError::internal("the descriptor watch ended"));
                }
                Some(Err(e)) => return Err(e),
                Some(Ok(WatchEvent::Put(kv))) => match decode(&kv.value) {
                    Ok(d) => self.put(d),
                    Err(e) => tracing::warn!(error = %e, "a unit descriptor doesn't decode"),
                },
                Some(Ok(WatchEvent::Delete { key, .. })) => {
                    if let Some((_, unit)) = tenant_of(&key) {
                        self.forget(unit);
                        self.removed(unit);
                    }
                }
                Some(Ok(WatchEvent::Compacted { .. })) => {
                    return Err(SprigError::internal("the descriptor watch was compacted"));
                }
                Some(Ok(_)) => {}
            }
        }
    }
}

/// The prefix, in a DC tier, of the copies of descriptors of units homed in
/// another DC that this DC holds replicas of (N3, SE2101).
pub const STANDBY_UNITS: &str = "standby-units/";

/// The key of the copy of `tenant`'s unit `unit` in `store`'s DC tier.
///
/// # Errors
/// The tier's key error.
pub fn standby_key(store: &dyn MetaStore, tenant: u64, unit: u64) -> Result<Key> {
    store.tier().key(&format!("{STANDBY_UNITS}{tenant}/{unit}"))
}

/// Writes `d` (the home DC's descriptor, as stored there) as this DC's copy
/// (`store`: the DC tier of a DC that holds one of its replicas outside
/// the home), unless the copy held already has `d`'s generation or a
/// higher one: the newest generation wins, so copies written late or twice
/// never go back. Returns whether it wrote.
///
/// # Errors
/// The store's.
pub async fn put_standby_copy(store: &dyn MetaStore, d: &UnitDescriptor) -> Result<bool> {
    let key = standby_key(store, d.tenant, d.unit)?;
    for _ in 0..20 {
        let old = store.get(&key, Consistency::Linearizable).await?;
        let guard = match &old {
            Some(kv) => {
                if decode(&kv.value).is_ok_and(|o| o.generation >= d.generation) {
                    return Ok(false);
                }
                Cmp::ModRev(key.clone(), kv.mod_revision)
            }
            None => Cmp::Missing(key.clone()),
        };
        let value = keeping(old.as_ref().map(|kv| kv.value.as_slice()), d.clone()).encode()?;
        let r = store
            .txn(sprig_meta::Txn {
                when: vec![guard],
                then: vec![Op::Put {
                    key: key.clone(),
                    value,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(true);
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the unit's standby copy kept changing while it was written",
    ))
}

/// This DC's copy of `tenant`'s unit `unit`, if it holds one.
///
/// # Errors
/// The store's.
pub async fn read_standby_copy(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
) -> Result<Option<UnitDescriptor>> {
    match store
        .get(
            &standby_key(store, tenant, unit)?,
            Consistency::Linearizable,
        )
        .await?
    {
        Some(kv) => decode(&kv.value).map(Some),
        None => Ok(None),
    }
}

/// Whether this DC holds any copy of `tenant`'s units (read linearizably).
///
/// # Errors
/// The store's.
pub async fn has_standby_copies(store: &dyn MetaStore, tenant: u64) -> Result<bool> {
    let prefix = store.tier().key(&format!("{STANDBY_UNITS}{tenant}/"))?;
    let page = store
        .list(
            &prefix,
            ListOpts {
                limit: 1,
                ..ListOpts::default()
            },
        )
        .await?;
    Ok(!page.kvs.is_empty())
}

/// Deletes this DC's copy of `tenant`'s unit `unit` (its replica here left).
///
/// # Errors
/// The store's.
pub async fn remove_standby_copy(store: &dyn MetaStore, tenant: u64, unit: u64) -> Result<()> {
    store
        .txn(sprig_meta::Txn {
            when: Vec::new(),
            then: vec![Op::Delete(standby_key(store, tenant, unit)?)],
            otherwise: Vec::new(),
        })
        .await
        .map(|_| ())
}

/// A node's short record in the global tier, `/sprig/g/nodes/<raft id>`
/// (N3, SE2100): mirrored by the node from its DC record, so nodes in other
/// DCs learn its Raft address and clock endpoint. Its presence is also the
/// node's claim on its Raft id across the installation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobalNode {
    /// Its Raft id.
    pub id: u64,
    /// Its DC.
    pub dc: String,
    /// The gateway process running it (`[node] id`).
    pub gateway_id: String,
    /// The host other nodes reach it at.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub addr: String,
    /// Where other nodes reach its Raft traffic (`host:port`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub raft_addr: String,
    /// Its HTTP listener (`host:port`): the clock probe's endpoint.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub http: String,
    /// Its state, as in its DC record (`active`, `draining`, `dead`,
    /// `removed`).
    pub state: String,
    /// When the record last changed (Unix milliseconds).
    #[serde(default)]
    pub since_ms: u64,
    /// Its region (N3 M20); empty until M20 fills it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub region: String,
}

impl Versioned for GlobalNode {
    const V: u32 = 1;
}

/// The global counter of Raft ids: the highest id handed out
/// ([`next_raft_id`]) or claimed ([`claim_raft_id`]).
pub const RAFT_ID_COUNTER: &str = "ids/raft_node";

/// The counter's value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct RaftIdCounter {
    last: u64,
}

impl Versioned for RaftIdCounter {
    const V: u32 = 1;
}

fn global_node_key(global: &dyn MetaStore, id: u64) -> Result<Key> {
    global.tier().key(&format!("nodes/{id}"))
}

/// Claims Raft id `id` for the node `gateway_id` in DC `dc`, installation
/// wide: writes its global record (state `active`) unless another node
/// holds the id, and raises the id counter past it. A record of the same
/// node (same DC and gateway) is its own claim from an earlier start and
/// is kept. Returns the record stored.
///
/// # Errors
/// 39998 naming both nodes when another node (another DC, or another
/// gateway) holds the id: two nodes with one Raft id must not both run;
/// the store's.
pub async fn claim_raft_id(
    global: &dyn MetaStore,
    id: u64,
    dc: &str,
    gateway_id: &str,
) -> Result<GlobalNode> {
    let key = global_node_key(global, id)?;
    let counter = global.tier().key(RAFT_ID_COUNTER)?;
    for _ in 0..20 {
        let old = global.get(&key, Consistency::Linearizable).await?;
        let mut when = Vec::new();
        let mut then = Vec::new();
        let rec = if let Some(kv) = &old {
            let held = Record::<GlobalNode>::decode(&kv.value)?.body;
            if held.dc != dc || held.gateway_id != gateway_id {
                return Err(duplicate_id(id, &held, dc, gateway_id));
            }
            when.push(Cmp::ModRev(key.clone(), kv.mod_revision));
            held
        } else {
            let rec = GlobalNode {
                id,
                dc: dc.to_owned(),
                gateway_id: gateway_id.to_owned(),
                state: NODE_ACTIVE.to_owned(),
                since_ms: now_ms(),
                ..GlobalNode::default()
            };
            when.push(Cmp::Missing(key.clone()));
            then.push(Op::Put {
                key: key.clone(),
                value: Record::new(rec.clone()).encode()?,
                lease: None,
            });
            rec
        };
        let c = global.get(&counter, Consistency::Linearizable).await?;
        if let Some(kv) = &c {
            let last = Record::<RaftIdCounter>::decode(&kv.value)?.body.last;
            when.push(Cmp::ModRev(counter.clone(), kv.mod_revision));
            if last < id {
                then.push(Op::Put {
                    key: counter.clone(),
                    value: keeping(Some(kv.value.as_slice()), RaftIdCounter { last: id })
                        .encode()?,
                    lease: None,
                });
            }
        } else {
            when.push(Cmp::Missing(counter.clone()));
            then.push(Op::Put {
                key: counter.clone(),
                value: Record::new(RaftIdCounter { last: id }).encode()?,
                lease: None,
            });
        }
        if then.is_empty() {
            return Ok(rec);
        }
        let r = global
            .txn(sprig_meta::Txn {
                when,
                then,
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(rec);
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the node's Raft id claim kept changing while it was written",
    ))
}

fn duplicate_id(id: u64, held: &GlobalNode, dc: &str, gateway_id: &str) -> SprigError {
    SprigError::new(
        SprigCode::ConfigInvalid,
        format!(
            "Raft id {id} is already node {} in DC {}; this node ({gateway_id} in DC {dc}) can't \
             start with it: Raft ids are unique across the installation, so give it another \
             SPRIGDB_ENGINE_RAFT_ID (or delete /sprig/g/nodes/{id} if that node is gone for good)",
            held.gateway_id, held.dc
        ),
    )
}

/// Hands out a new Raft id, unique across the installation: the counter
/// raised by one (past any id already claimed).
///
/// # Errors
/// The store's.
pub async fn next_raft_id(global: &dyn MetaStore) -> Result<u64> {
    let counter = global.tier().key(RAFT_ID_COUNTER)?;
    for _ in 0..20 {
        let c = global.get(&counter, Consistency::Linearizable).await?;
        let (mut next, guard, old) = match &c {
            Some(kv) => (
                Record::<RaftIdCounter>::decode(&kv.value)?.body.last + 1,
                Cmp::ModRev(counter.clone(), kv.mod_revision),
                Some(kv.value.as_slice()),
            ),
            None => (1, Cmp::Missing(counter.clone()), None),
        };
        while global
            .get(&global_node_key(global, next)?, Consistency::Linearizable)
            .await?
            .is_some()
        {
            next += 1;
        }
        let r = global
            .txn(sprig_meta::Txn {
                when: vec![guard],
                then: vec![Op::Put {
                    key: counter.clone(),
                    value: keeping(old, RaftIdCounter { last: next }).encode()?,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(next);
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the Raft id counter kept changing while it was raised",
    ))
}

/// Writes node `n`'s global record when it differs from the stored one
/// (kept fields it doesn't know). Refuses to overwrite another node's
/// claim on the id. Returns whether it wrote.
///
/// # Errors
/// 39998 when another node holds the id; the store's.
pub async fn mirror_global_node(global: &dyn MetaStore, n: &GlobalNode) -> Result<bool> {
    let key = global_node_key(global, n.id)?;
    for _ in 0..20 {
        let old = global.get(&key, Consistency::Linearizable).await?;
        let guard = match &old {
            Some(kv) => {
                let held = Record::<GlobalNode>::decode(&kv.value)?.body;
                if held.dc != n.dc || held.gateway_id != n.gateway_id {
                    return Err(duplicate_id(n.id, &held, &n.dc, &n.gateway_id));
                }
                let mut same = n.clone();
                same.since_ms = held.since_ms;
                if same == held {
                    return Ok(false);
                }
                Cmp::ModRev(key.clone(), kv.mod_revision)
            }
            None => Cmp::Missing(key.clone()),
        };
        let value = keeping(old.as_ref().map(|kv| kv.value.as_slice()), n.clone()).encode()?;
        let r = global
            .txn(sprig_meta::Txn {
                when: vec![guard],
                then: vec![Op::Put {
                    key: key.clone(),
                    value,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(true);
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the node's global record kept changing while it was written",
    ))
}

/// Sets the state of node `id`'s global record when it has one (a node of
/// a cluster that spans DCs): what its DC's controller decided (`dead`,
/// `removed`) reaches the other DCs, even with the node down. Does nothing
/// without a record. Returns whether it wrote.
///
/// # Errors
/// The store's.
pub async fn set_global_node_state(global: &dyn MetaStore, id: u64, state: &str) -> Result<bool> {
    let key = global_node_key(global, id)?;
    for _ in 0..20 {
        let Some(kv) = global.get(&key, Consistency::Linearizable).await? else {
            return Ok(false);
        };
        let mut rec = Record::<GlobalNode>::decode(&kv.value)?;
        if rec.body.state == state {
            return Ok(false);
        }
        state.clone_into(&mut rec.body.state);
        rec.body.since_ms = now_ms();
        let r = global
            .txn(sprig_meta::Txn {
                when: vec![Cmp::ModRev(key.clone(), kv.mod_revision)],
                then: vec![Op::Put {
                    key: key.clone(),
                    value: rec.encode()?,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(true);
        }
    }
    Err(SprigError::new(
        SprigCode::MetaUnavailable,
        "the node's global record kept changing while its state was set",
    ))
}

/// Every node's global record, every DC's.
///
/// # Errors
/// The store's.
pub async fn global_nodes(global: &dyn MetaStore) -> Result<Vec<GlobalNode>> {
    let prefix = global.tier().key("nodes/")?;
    let page = global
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
        .filter_map(|kv| Record::<GlobalNode>::decode(&kv.value).ok())
        .map(|r| r.body)
        .collect())
}

/// Writes `d`'s copy into each other DC its `standby` and `learner_dcs`
/// name (newest generation wins, [`put_standby_copy`]), and removes it
/// from the DCs in `dropped` that no longer hold a replica. Each DC's tier
/// is reached through `home` ([`sprig_meta::TierView`], single-etcd mode:
/// one etcd holds every DC's keys). Best effort: a copy not written now
/// is written at the next change or pass.
pub async fn copy_standby_to_dcs(
    home: &Arc<dyn MetaStore>,
    d: &UnitDescriptor,
    dropped: &[String],
) {
    let here = match home.tier() {
        sprig_meta::Tier::Dc(dc) => dc.to_string(),
        sprig_meta::Tier::Global => String::new(),
    };
    let mut to: Vec<&str> = d
        .standby
        .iter()
        .chain(&d.learner_dcs)
        .map(|r| r.dc.as_str())
        .filter(|x| !x.is_empty() && *x != here)
        .collect();
    to.sort_unstable();
    to.dedup();
    for x in to {
        let Ok(id) = sprig_common::ids::DcId::new(x) else {
            continue;
        };
        let tier = sprig_meta::TierView::over(home, sprig_meta::Tier::Dc(id));
        if let Err(e) = put_standby_copy(tier.as_ref(), d).await {
            tracing::debug!(unit = d.unit, dc = x, error = %e, "a unit's descriptor copy wasn't written in another DC now");
        }
    }
    for x in dropped {
        if *x == here || d.standby.iter().chain(&d.learner_dcs).any(|r| r.dc == *x) {
            continue;
        }
        let Ok(id) = sprig_common::ids::DcId::new(x.as_str()) else {
            continue;
        };
        let tier = sprig_meta::TierView::over(home, sprig_meta::Tier::Dc(id));
        if let Err(e) = remove_standby_copy(tier.as_ref(), d.tenant, d.unit).await {
            tracing::debug!(unit = d.unit, dc = %x, error = %e, "a unit's descriptor copy wasn't removed from another DC now");
        }
    }
}

/// A node of a standby DC as [`standby_plan`] sees it: an active node and
/// how loaded it is (free capacity: fewest units, then fewest bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandbyNode {
    /// Its Raft id.
    pub id: u64,
    /// Units it holds in any role.
    pub units: usize,
    /// Bytes it holds (0 when unknown).
    pub bytes: u64,
}

/// One change [`standby_plan`] asks for, to a unit's descriptor in its home
/// DC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StandbyChange {
    /// List `node` of `dc` as the unit's standby (`from`: the standby it
    /// replaces there, if any).
    Place {
        /// The unit's tenant.
        tenant: u64,
        /// The unit.
        unit: u64,
        /// The standby it replaces in `dc` (its node left, or it's doubled).
        from: Option<u64>,
        /// The new standby.
        node: u64,
        /// Its DC.
        dc: String,
    },
    /// Drop standby `node` (its DC is no longer a standby DC of the unit,
    /// or the tenant's residency no longer allows it).
    Drop {
        /// The unit's tenant.
        tenant: u64,
        /// The unit.
        unit: u64,
        /// The standby dropped.
        node: u64,
        /// Its DC.
        dc: String,
    },
}

impl StandbyChange {
    /// The unit changed.
    #[must_use]
    pub fn unit(&self) -> (u64, u64) {
        match self {
            Self::Place { tenant, unit, .. } | Self::Drop { tenant, unit, .. } => (*tenant, *unit),
        }
    }

    /// The descriptor's `standby` after the change.
    #[must_use]
    pub fn apply(&self, d: &UnitDescriptor) -> Vec<ReplicaDc> {
        let mut s = d.standby.clone();
        match self {
            Self::Place { from, node, dc, .. } => {
                s.retain(|r| Some(r.node) != *from && r.node != *node);
                s.push(ReplicaDc {
                    node: *node,
                    dc: dc.clone(),
                });
            }
            Self::Drop { node, .. } => s.retain(|r| r.node != *node),
        }
        s
    }
}

/// What [`standby_plan`] reads besides the descriptors.
#[derive(Debug, Clone, Default)]
pub struct StandbyInputs {
    /// The standby DCs, per tenant (in order; empty: none). Already
    /// filtered by residency: a tenant with none allowed is listed in
    /// `not_allowed` instead.
    pub dcs: BTreeMap<u64, Vec<String>>,
    /// Tenants whose residency allows none of their wanted standby DCs.
    pub not_allowed: BTreeSet<u64>,
    /// The active nodes of each DC, with their load.
    pub nodes: BTreeMap<String, Vec<StandbyNode>>,
    /// Units whose standby changed lately (the churn cooldown): a standby
    /// there isn't replaced or dropped now; a missing one is still placed.
    pub cooling: BTreeSet<u64>,
    /// At most this many changes (the loop's lowest-priority budget).
    pub max: usize,
}

/// Whether a unit's membership has settled enough for a split or merge to
/// cut it over (SE2300): no joint configuration (`outgoing` voters), no move
/// of the unit under way in its descriptor, and every learner one the unit
/// keeps on purpose (`wanted`: the descriptor's read copies and standbys,
/// SE2101/SE2102). A learner outside `wanted` is a replica move's new copy
/// (added as a learner, then promoted), so the cutover waits for it. With no
/// descriptor known (`desc` is `None`), any learner waits, as before SE2300.
///
/// A wanted learner whose node is also a move's target is covered by the
/// `moving` check: while the move runs nothing cuts over (no early cutover),
/// and the move ends by clearing `moving` (no hang).
#[must_use]
pub fn membership_settled(
    learners: &[u64],
    outgoing: &[u64],
    desc: Option<&UnitDescriptor>,
) -> bool {
    if !outgoing.is_empty() {
        return false;
    }
    let Some(d) = desc else {
        return learners.is_empty();
    };
    d.moving.is_none()
        && learners
            .iter()
            .all(|l| d.learners.contains(l) || d.standby.iter().any(|s| s.node == *l))
}

/// The standby loop's planner (SE2102), pure over what the loop read:
/// for each unit descriptor (by tenant, then unit), its standbys made one
/// per standby DC of its tenant, on the active node of that DC with the
/// fewest units (then bytes, then id) that holds no replica of the unit;
/// standbys in DCs that aren't the tenant's standby DCs (or of tenants with
/// none allowed) are dropped. Load counts as changes are planned, so new
/// standbys spread. At most `max` changes.
#[must_use]
pub fn standby_plan(units: &[UnitDescriptor], inp: &StandbyInputs) -> Vec<StandbyChange> {
    let mut load: BTreeMap<String, Vec<StandbyNode>> = inp.nodes.clone();
    let mut out = Vec::new();
    let mut sorted: Vec<&UnitDescriptor> = units.iter().filter(|d| d.tenant != 0).collect();
    sorted.sort_by_key(|d| (d.tenant, d.unit));
    for d in sorted {
        if out.len() >= inp.max {
            break;
        }
        let wanted: &[String] = if inp.not_allowed.contains(&d.tenant) {
            &[]
        } else {
            inp.dcs.get(&d.tenant).map_or(&[], Vec::as_slice)
        };
        let cooling = inp.cooling.contains(&d.unit);
        // Standbys outside the wanted DCs go (not while cooling, unless the
        // tenant's residency forbids them: residency wins at once).
        if let Some(s) = d
            .standby
            .iter()
            .find(|s| !wanted.contains(&s.dc) && (!cooling || inp.not_allowed.contains(&d.tenant)))
        {
            out.push(StandbyChange::Drop {
                tenant: d.tenant,
                unit: d.unit,
                node: s.node,
                dc: s.dc.clone(),
            });
            continue;
        }
        for dc in wanted {
            let here: Vec<&ReplicaDc> = d.standby.iter().filter(|s| &s.dc == dc).collect();
            let active = load.get(dc).map_or(&[][..], Vec::as_slice);
            let alive = |n: u64| active.iter().any(|a| a.id == n);
            // One standby per DC, on an active node that holds nothing else
            // of the unit.
            let keep = here
                .iter()
                .find(|s| {
                    alive(s.node) && !d.voters.contains(&s.node) && !d.learners.contains(&s.node)
                })
                .map(|s| s.node);
            if here.len() == 1 && keep.is_some() {
                continue;
            }
            if keep.is_some() {
                // Doubled in this DC: drop the extra ones.
                let extra = here.iter().map(|s| s.node).find(|n| Some(*n) != keep);
                if let Some(node) = extra {
                    out.push(StandbyChange::Drop {
                        tenant: d.tenant,
                        unit: d.unit,
                        node,
                        dc: dc.clone(),
                    });
                }
                break;
            }
            let from = here.first().map(|s| s.node);
            if from.is_some() && cooling {
                continue;
            }
            let Some(pick) = load.get_mut(dc).and_then(|ns| {
                ns.iter_mut()
                    .filter(|n| !d.holds(n.id))
                    .min_by_key(|n| (n.units, n.bytes, n.id))
            }) else {
                continue;
            };
            pick.units += 1;
            out.push(StandbyChange::Place {
                tenant: d.tenant,
                unit: d.unit,
                from,
                node: pick.id,
                dc: dc.clone(),
            });
            break;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_common::ids::DcId;
    use sprig_meta::{MemStore, Tier};

    fn store() -> Arc<dyn MetaStore> {
        Arc::new(MemStore::new(Tier::Dc(DcId::new("dc-u").unwrap())))
    }

    fn desc(tenant: u64, voters: &[u64]) -> UnitDescriptor {
        UnitDescriptor {
            tenant,
            unit: tenant,
            voters: voters.to_vec(),
            learners: Vec::new(),
            home: voters[0],
            generation: 0,
            moving: None,
            last_move: None,
            ..UnitDescriptor::default()
        }
    }

    /// SE2185: a node counts the read copies (learners) it holds as units,
    /// so read copies and voters are placed away from it alike.
    #[test]
    fn read_copies_count_as_units_held() {
        let dir = UnitDirectory::new();
        dir.put(UnitDescriptor {
            learners: vec![4, 5],
            ..desc(7, &[1, 2, 3])
        });
        dir.put(UnitDescriptor {
            learners: vec![4],
            ..desc(8, &[1, 2, 5])
        });
        let c = dir.counts();
        assert_eq!(c[&1], (2, 2));
        assert_eq!(c[&3], (1, 0));
        assert_eq!(c[&4], (2, 0));
        assert_eq!(c[&5], (2, 0), "a voter of one unit, a read copy of another");
    }

    #[test]
    fn records_from_before_n3_decode_with_the_n3_fields_empty() {
        // As builds before N3 wrote them (SE2100, SE2101).
        let d = Record::<UnitDescriptor>::decode(
            br#"{"v":1,"tenant":7,"unit":7,"voters":[1,2,3],"learners":[4],"home":1,"generation":5}"#,
        )
        .unwrap()
        .body;
        assert_eq!(d.voters, vec![1, 2, 3]);
        assert!(d.standby.is_empty() && d.learner_dcs.is_empty() && d.dcs.is_empty());
        assert!(d.region.is_empty());
        assert!(d.holds(4) && !d.is_standby(4) && d.learner_dc(4).is_none());
        let n = Record::<NodeRecord>::decode(
            br#"{"v":1,"id":3,"gateway_id":"gw3","addr":"h","state":"active"}"#,
        )
        .unwrap()
        .body;
        assert!(n.dc.is_empty() && n.region.is_empty());
        // Empty N3 fields aren't written: an older build reads exactly what
        // it wrote.
        let bytes = Record::new(d.clone()).encode().unwrap();
        let text = String::from_utf8(bytes).unwrap();
        for f in ["standby", "learner_dcs", "dcs", "region"] {
            assert!(!text.contains(f), "{f} in {text}");
        }
        // And the fields round-trip once set.
        let mut d2 = d;
        d2.standby = vec![ReplicaDc {
            node: 9,
            dc: "dc-b".into(),
        }];
        d2.learner_dcs = vec![ReplicaDc {
            node: 4,
            dc: "dc-c".into(),
        }];
        d2.dcs = vec!["dc-a".into(), "dc-b".into(), "dc-c".into()];
        d2.region = "eu".into();
        let back = Record::<UnitDescriptor>::decode(&Record::new(d2.clone()).encode().unwrap())
            .unwrap()
            .body;
        assert_eq!(back, d2);
        assert!(back.holds(9) && back.is_standby(9) && !back.is_standby(4));
        assert_eq!(back.learner_dc(4), Some("dc-c"));
    }

    #[tokio::test]
    async fn rewrites_keep_fields_a_newer_build_added() {
        let s = store();
        let key = unit_key(s.as_ref(), 30, 30).unwrap();
        s.txn(sprig_meta::Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key: key.clone(),
                value: br#"{"v":1,"tenant":30,"unit":30,"voters":[1,2,3],"home":1,"generation":1,"from_a_newer_build":{"x":1}}"#.to_vec(),
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await
        .unwrap();
        set_home(s.as_ref(), 30, 2).await.unwrap();
        let kv = s
            .get(&key, Consistency::Linearizable)
            .await
            .unwrap()
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&kv.value).unwrap();
        assert_eq!(v["home"], 2);
        assert_eq!(v["from_a_newer_build"]["x"], 1);
    }

    /// SE2390: `with_tenant` reads as false from a record without it, is
    /// left out of a record when false, and survives a rewrite.
    #[tokio::test]
    async fn a_queue_shards_with_tenant_mark_reads_writes_and_stays() {
        let s = store();
        let old: UnitDescriptor =
            serde_json::from_str(r#"{"tenant":30,"unit":31,"voters":[1,2,3],"home":1}"#).unwrap();
        assert!(!old.with_tenant);
        assert!(!serde_json::to_string(&old).unwrap().contains("with_tenant"));
        let d = UnitDescriptor {
            unit: 31,
            with_tenant: true,
            ..desc(30, &[1, 2, 3])
        };
        place_once(s.as_ref(), &d, &[]).await.unwrap();
        set_home_unit(s.as_ref(), 30, 31, 2).await.unwrap();
        let back = read_unit(s.as_ref(), 30, 31).await.unwrap().unwrap();
        assert_eq!((back.home, back.with_tenant), (2, true));
    }

    /// SE2466: `reference` reads as false from a record without it, is
    /// left out when false, and `mark_reference` sets it with
    /// `with_tenant`, once.
    #[tokio::test]
    async fn the_reference_mark_reads_writes_and_stays() {
        let s = store();
        let old: UnitDescriptor =
            serde_json::from_str(r#"{"tenant":30,"unit":32,"voters":[1,2,3],"home":1}"#).unwrap();
        assert!(!old.reference);
        assert!(!serde_json::to_string(&old).unwrap().contains("reference"));
        let d = UnitDescriptor {
            unit: 32,
            ..desc(30, &[1, 2, 3])
        };
        place_once(s.as_ref(), &d, &[]).await.unwrap();
        let marked = mark_reference(s.as_ref(), 30, 32).await.unwrap().unwrap();
        assert!(marked.reference && marked.with_tenant, "{marked:?}");
        let back = read_unit(s.as_ref(), 30, 32).await.unwrap().unwrap();
        assert_eq!((back.reference, back.with_tenant), (true, true));
        assert!(
            serde_json::to_string(&back)
                .unwrap()
                .contains("\"reference\":true")
        );
        let again = mark_reference(s.as_ref(), 30, 32).await.unwrap().unwrap();
        assert_eq!(again, back, "a rerun writes nothing new");
        assert!(mark_reference(s.as_ref(), 30, 99).await.unwrap().is_none());
    }

    /// SE2390 (lead): a descriptor an older build wrote (no `with_tenant`,
    /// and a field of a newer build) loads unmarked, is marked by a rerun
    /// of the adoption, keeps the other field, and a second rerun writes
    /// nothing; an older build's reader ignores the mark.
    #[tokio::test]
    async fn an_older_descriptor_loads_and_is_marked_on_rerun() {
        #[derive(serde::Deserialize)]
        struct Older {
            unit: u64,
            voters: Vec<u64>,
            home: u64,
        }
        let s = store();
        let key = unit_key(s.as_ref(), 30, 31).unwrap();
        s.txn(sprig_meta::Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key: key.clone(),
                value: br#"{"v":1,"tenant":30,"unit":31,"voters":[1,3,4],"home":4,"generation":2,"from_a_newer_build":7}"#.to_vec(),
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await
        .unwrap();
        let old = read_unit(s.as_ref(), 30, 31).await.unwrap().unwrap();
        assert!(!old.with_tenant);
        let marked = mark_with_tenant(s.as_ref(), 30, 31).await.unwrap().unwrap();
        assert!(marked.with_tenant);
        assert_eq!(marked.generation, 3);
        let kv = s
            .get(&key, Consistency::Linearizable)
            .await
            .unwrap()
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&kv.value).unwrap();
        assert_eq!(
            (v["with_tenant"].as_bool(), v["from_a_newer_build"].as_u64()),
            (Some(true), Some(7))
        );
        let again = mark_with_tenant(s.as_ref(), 30, 31).await.unwrap().unwrap();
        assert_eq!(again.generation, 3, "a rerun writes nothing");
        assert!(
            mark_with_tenant(s.as_ref(), 30, 99)
                .await
                .unwrap()
                .is_none()
        );
        // An older build's reader (no such field) reads the marked record.
        let r: Older = serde_json::from_slice(&kv.value).unwrap();
        assert_eq!((r.unit, r.voters, r.home), (31, vec![1, 3, 4], 4));
    }

    /// SE2391: a move that would leave a queue shard (`with_tenant`) with
    /// no voter on a node holding a copy of the tenant's unit is refused,
    /// whether the shard or the tenant's unit moves; other moves aren't.
    #[tokio::test]
    async fn a_move_leaving_a_queue_shard_without_the_tenant_is_refused() {
        let s = store();
        let tenant = desc(40, &[1, 2, 3]);
        place_once(s.as_ref(), &tenant, &[]).await.unwrap();
        let shard = UnitDescriptor {
            unit: 41,
            with_tenant: true,
            ..desc(40, &[1, 4, 5])
        };
        place_once(s.as_ref(), &shard, &[]).await.unwrap();
        let plain = UnitDescriptor {
            unit: 42,
            ..desc(40, &[1, 4, 5])
        };
        place_once(s.as_ref(), &plain, &[]).await.unwrap();
        // The shard's last voter on the tenant's nodes leaves for node 6.
        let e = start_move_unit(s.as_ref(), 40, 41, 1, 6, "test")
            .await
            .unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AdminRequestInvalid));
        assert!(
            e.message.contains("unit 41") && e.message.contains("read copy"),
            "{}",
            e.message
        );
        // An unmarked unit moves.
        start_move_unit(s.as_ref(), 40, 42, 1, 6, "test")
            .await
            .unwrap();
        // The tenant's unit leaves node 1, the shard's only node with it.
        let e = start_move(s.as_ref(), 40, 1, 7, "test").await.unwrap_err();
        assert!(e.message.contains("unit 41"), "{}", e.message);
        // The shard's move off node 5 keeps node 1: allowed; so is the
        // tenant's onto node 4, a node the shard has.
        start_move_unit(s.as_ref(), 40, 41, 5, 6, "test")
            .await
            .unwrap();
        let t = start_move(s.as_ref(), 40, 2, 4, "test").await.unwrap();
        assert!(t.moving.is_some());
        // A read copy of the tenant counts.
        let mut with_copy = desc(40, &[1, 2, 3]);
        with_copy.learners = vec![6];
        assert!(check_with_tenant(&shard, std::slice::from_ref(&with_copy), 1, 6).is_ok());
        assert!(check_with_tenant(&shard, std::slice::from_ref(&tenant), 1, 6).is_err());
        assert!(check_with_tenant(&shard, &[tenant], 4, 6).is_ok());
        // A shard already without one isn't held back.
        let far = UnitDescriptor {
            voters: vec![7, 8, 9],
            ..shard
        };
        assert!(check_with_tenant(&far, &[with_copy], 7, 5).is_ok());
    }

    /// SE2466 (rt2): the reference unit's marker. A descriptor written
    /// before it reads unmarked; an unmarked one is written without the
    /// field (byte for byte as before); a marked one keeps it, and the
    /// directory finds the tenant's reference unit by it.
    #[test]
    fn the_reference_marker_reads_and_writes_compatibly() {
        let old = serde_json::json!({
            "tenant": 50, "unit": 51, "voters": [1, 2, 3], "home": 1, "generation": 2,
        });
        let d: UnitDescriptor = serde_json::from_value(old).unwrap();
        assert!(!d.is_reference(), "an old descriptor is no reference unit");
        let plain = serde_json::to_value(&d).unwrap();
        assert!(plain.get("reference").is_none(), "{plain}");
        let marked = UnitDescriptor {
            reference: true,
            ..d.clone()
        };
        let v = serde_json::to_value(&marked).unwrap();
        assert_eq!(v["reference"].as_bool(), Some(true));
        let back: UnitDescriptor = serde_json::from_value(v).unwrap();
        assert!(back.is_reference());
        let dir = UnitDirectory::new();
        dir.put(desc(50, &[1, 2, 3]));
        dir.put(d);
        assert!(dir.reference_of(50).is_none());
        dir.put(marked);
        dir.put(UnitDescriptor {
            unit: 61,
            reference: true,
            ..desc(60, &[1, 2, 3])
        });
        assert_eq!(dir.reference_of(50).map(|d| d.unit), Some(51));
        assert_eq!(dir.reference_of(60).map(|d| d.unit), Some(61));
        assert!(dir.reference_of(70).is_none());
        let mut of: Vec<u64> = dir.of_tenant(50).iter().map(|d| d.unit).collect();
        of.sort_unstable();
        assert_eq!(of, vec![50, 51]);
    }

    #[tokio::test]
    async fn a_raft_id_is_one_nodes_across_the_installation() {
        let gt: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Global));
        let first = claim_raft_id(gt.as_ref(), 3, "dc-a", "gw-a3")
            .await
            .unwrap();
        assert_eq!(
            (first.id, first.dc.as_str(), first.state.as_str()),
            (3, "dc-a", NODE_ACTIVE)
        );
        // The same node starting again keeps its claim.
        claim_raft_id(gt.as_ref(), 3, "dc-a", "gw-a3")
            .await
            .unwrap();
        // Another DC's node with the same id is refused, naming both.
        let err = claim_raft_id(gt.as_ref(), 3, "dc-b", "gw-b1")
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some(SprigCode::ConfigInvalid));
        for part in ["Raft id 3", "gw-a3", "dc-a", "gw-b1", "dc-b"] {
            assert!(err.message.contains(part), "{part}: {}", err.message);
        }
        // So is another gateway of the same DC.
        assert!(
            claim_raft_id(gt.as_ref(), 3, "dc-a", "gw-a9")
                .await
                .is_err()
        );
        // The counter is past every claim; new ids skip claimed ones.
        claim_raft_id(gt.as_ref(), 7, "dc-b", "gw-b7")
            .await
            .unwrap();
        let next = next_raft_id(gt.as_ref()).await.unwrap();
        assert_eq!(next, 8);
        claim_raft_id(gt.as_ref(), 9, "dc-b", "gw-b9")
            .await
            .unwrap();
        // 9 is claimed past the counter's 9: the next is 10.
        assert_eq!(next_raft_id(gt.as_ref()).await.unwrap(), 10);
        // The mirror refuses another node's id and writes only changes.
        let mut rec = GlobalNode {
            id: 3,
            dc: "dc-a".into(),
            gateway_id: "gw-a3".into(),
            raft_addr: "10.0.0.3:7000".into(),
            http: "10.0.0.3:8080".into(),
            state: NODE_ACTIVE.into(),
            ..GlobalNode::default()
        };
        assert!(mirror_global_node(gt.as_ref(), &rec).await.unwrap());
        assert!(!mirror_global_node(gt.as_ref(), &rec).await.unwrap());
        rec.gateway_id = "gw-x".into();
        assert!(mirror_global_node(gt.as_ref(), &rec).await.is_err());
        // A DC controller's verdict reaches the record; no record, no write.
        assert!(
            set_global_node_state(gt.as_ref(), 3, NODE_DEAD)
                .await
                .unwrap()
        );
        assert!(
            !set_global_node_state(gt.as_ref(), 44, NODE_DEAD)
                .await
                .unwrap()
        );
        let all = global_nodes(gt.as_ref()).await.unwrap();
        assert_eq!(all.len(), 3);
        let three = all.iter().find(|n| n.id == 3).unwrap();
        assert_eq!(
            (three.state.as_str(), three.raft_addr.as_str()),
            (NODE_DEAD, "10.0.0.3:7000")
        );
    }

    #[tokio::test]
    async fn a_standby_copy_keeps_the_newest_generation() {
        let b: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Dc(DcId::new("dc-b").unwrap())));
        let mut d = desc(40, &[1, 2, 3]);
        d.generation = 4;
        d.standby = vec![ReplicaDc {
            node: 11,
            dc: "dc-b".into(),
        }];
        assert!(!has_standby_copies(b.as_ref(), 40).await.unwrap());
        assert!(put_standby_copy(b.as_ref(), &d).await.unwrap());
        assert!(has_standby_copies(b.as_ref(), 40).await.unwrap());
        // An older generation (a late or repeated write) never goes back.
        let mut old = d.clone();
        old.generation = 3;
        old.voters = vec![1, 2, 9];
        assert!(!put_standby_copy(b.as_ref(), &old).await.unwrap());
        assert!(!put_standby_copy(b.as_ref(), &d).await.unwrap());
        let mut newer = d.clone();
        newer.generation = 6;
        newer.home = 2;
        assert!(put_standby_copy(b.as_ref(), &newer).await.unwrap());
        assert_eq!(
            read_standby_copy(b.as_ref(), 40, 40).await.unwrap(),
            Some(newer.clone())
        );
        // Copies aren't the DC's own descriptors.
        assert_eq!(read(b.as_ref(), 40).await.unwrap(), None);
        assert!(list(b.as_ref()).await.unwrap().is_empty());
        // A directory follows them by their own prefix.
        let dir = UnitDirectory::new();
        let stop = CancellationToken::new();
        let task = tokio::spawn(Arc::clone(&dir).follow_standby(Arc::clone(&b), stop.clone()));
        for _ in 0..500 {
            if dir.is_ready() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(dir.get(40), Some(newer));
        remove_standby_copy(b.as_ref(), 40, 40).await.unwrap();
        for _ in 0..500 {
            if dir.get(40).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(dir.get(40).is_none());
        assert!(!has_standby_copies(b.as_ref(), 40).await.unwrap());
        stop.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn a_unit_is_placed_once_and_reruns_get_the_first_placement() {
        let s = store();
        let first = place_once(s.as_ref(), &desc(10, &[1, 2, 3]), &[])
            .await
            .unwrap();
        assert_eq!(first.voters, vec![1, 2, 3]);
        // A rerun with another choice gets the stored one.
        let again = place_once(s.as_ref(), &desc(10, &[3, 4, 5]), &[])
            .await
            .unwrap();
        assert_eq!(again, first);
        assert_eq!(read(s.as_ref(), 10).await.unwrap(), Some(first));
        assert_eq!(read(s.as_ref(), 11).await.unwrap(), None);
        place_once(s.as_ref(), &desc(11, &[2, 3, 4]), &[])
            .await
            .unwrap();
        assert_eq!(list(s.as_ref()).await.unwrap().len(), 2);
        remove(s.as_ref(), 10).await.unwrap();
        assert_eq!(read(s.as_ref(), 10).await.unwrap(), None);
        assert_eq!(list(s.as_ref()).await.unwrap().len(), 1);
        // Removing twice is fine.
        remove(s.as_ref(), 10).await.unwrap();
    }

    #[tokio::test]
    async fn the_directory_follows_creates_and_removals() {
        let s = store();
        place_once(s.as_ref(), &desc(20, &[1, 2, 3]), &[])
            .await
            .unwrap();
        let dir = UnitDirectory::new();
        let gone = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&gone);
        dir.on_removed(move |u| seen.lock().unwrap().push(u));
        let stop = CancellationToken::new();
        let task = tokio::spawn(Arc::clone(&dir).follow(Arc::clone(&s), stop.clone()));
        for _ in 0..500 {
            if dir.is_ready() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(dir.is_ready());
        assert_eq!(dir.get(20).unwrap().voters, vec![1, 2, 3]);
        place_once(s.as_ref(), &desc(21, &[3, 4, 5]), &[])
            .await
            .unwrap();
        for _ in 0..500 {
            if dir.get(21).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(dir.get(21).unwrap().home, 3);
        let c = dir.counts();
        assert_eq!(c[&3], (2, 1));
        assert_eq!(c[&5], (1, 0));
        remove(s.as_ref(), 20).await.unwrap();
        for _ in 0..500 {
            if dir.get(20).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(dir.get(20).is_none());
        assert_eq!(*gone.lock().unwrap(), vec![20]);
        stop.cancel();
        task.await.unwrap();
        // A listing that no longer has a unit the directory held (deleted
        // while the watch was down) tells the hook too.
        dir.replace(Vec::new());
        assert_eq!(*gone.lock().unwrap(), vec![20, 21]);
    }

    /// S1b: a shard unit with a descriptor of its own is read, moved and
    /// re-homed on its own key, beside its tenant's, and goes with the
    /// tenant.
    #[tokio::test]
    async fn a_shard_unit_has_a_descriptor_of_its_own() {
        let s = store();
        let tenant = 30;
        let shard = 0x2000_0005_0000_001e_u64;
        place_once(s.as_ref(), &desc(tenant, &[1, 2, 3]), &[])
            .await
            .unwrap();
        let mut own = desc(tenant, &[4, 5, 6]);
        own.unit = shard;
        place_once(s.as_ref(), &own, &[]).await.unwrap();
        assert_eq!(
            read_unit(s.as_ref(), tenant, shard).await.unwrap(),
            Some(own)
        );
        assert_eq!(
            read(s.as_ref(), tenant).await.unwrap().unwrap().voters,
            vec![1, 2, 3]
        );
        assert_eq!(
            read_unit(s.as_ref(), tenant, shard + 1).await.unwrap(),
            None
        );
        // A move of the shard leaves the tenant's descriptor alone.
        let m = start_move_unit(s.as_ref(), tenant, shard, 4, 7, "test")
            .await
            .unwrap();
        assert_eq!(m.home, 7);
        assert_eq!(m.learners, vec![7]);
        assert!(
            read(s.as_ref(), tenant)
                .await
                .unwrap()
                .unwrap()
                .moving
                .is_none()
        );
        let e = start_move(s.as_ref(), tenant, 4, 7, "test")
            .await
            .unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AdminRequestInvalid));
        let done = end_move_unit(
            s.as_ref(),
            tenant,
            shard,
            4,
            7,
            &MoveEnd::Done(vec![5, 6, 7]),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(done.voters, vec![5, 6, 7]);
        assert!(done.moving.is_none());
        assert_eq!(
            set_home_unit(s.as_ref(), tenant, shard, 5)
                .await
                .unwrap()
                .home,
            5
        );
        assert_eq!(
            set_home_unit(s.as_ref(), tenant, shard, 1)
                .await
                .unwrap_err()
                .code(),
            Some(SprigCode::AdminRequestInvalid)
        );
        assert_eq!(list(s.as_ref()).await.unwrap().len(), 2);
        // The tenant's own descriptor goes only with the tenant; a shard's
        // goes on its own.
        assert!(remove_unit(s.as_ref(), tenant, tenant).await.is_err());
        remove_unit(s.as_ref(), tenant, shard).await.unwrap();
        assert_eq!(read_unit(s.as_ref(), tenant, shard).await.unwrap(), None);
        place_once(s.as_ref(), &done, &[]).await.unwrap();
        // The tenant's removal takes its shards' descriptors too.
        remove(s.as_ref(), tenant).await.unwrap();
        assert!(list(s.as_ref()).await.unwrap().is_empty());
    }

    #[test]
    fn descriptor_keys_name_their_tenant_and_unit() {
        let s = store();
        let k = unit_key(s.as_ref(), 28_306_000_001, 28_306_000_001).unwrap();
        assert_eq!(tenant_of(&k), Some((28_306_000_001, 28_306_000_001)));
        let shard = 0x2000_0002_0000_0001_u64;
        let k = unit_key(s.as_ref(), 28_306_000_001, shard).unwrap();
        assert_eq!(tenant_of(&k), Some((28_306_000_001, shard)));
    }

    fn sb(node: u64, dc: &str) -> ReplicaDc {
        ReplicaDc {
            node,
            dc: dc.into(),
        }
    }

    fn unit(tenant: u64, unit: u64, standby: Vec<ReplicaDc>) -> UnitDescriptor {
        UnitDescriptor {
            tenant,
            unit,
            voters: vec![1, 2, 3],
            home: 1,
            standby,
            ..Default::default()
        }
    }

    fn inputs(tenants: &[u64], b_nodes: &[u64]) -> StandbyInputs {
        StandbyInputs {
            dcs: tenants
                .iter()
                .map(|t| (*t, vec!["dc-b".to_owned()]))
                .collect(),
            nodes: BTreeMap::from([(
                "dc-b".to_owned(),
                b_nodes
                    .iter()
                    .map(|id| StandbyNode {
                        id: *id,
                        units: 0,
                        bytes: 0,
                    })
                    .collect(),
            )]),
            max: usize::MAX,
            ..StandbyInputs::default()
        }
    }

    /// SE2102: every unit gets one standby in its tenant's standby DC, on
    /// the emptiest node (then id), spreading as the plan goes.
    #[test]
    fn every_unit_gets_one_standby_on_the_emptiest_node() {
        let units = vec![unit(7, 7, vec![]), unit(7, 70, vec![]), unit(8, 8, vec![])];
        let mut inp = inputs(&[7, 8], &[11, 12]);
        inp.nodes.get_mut("dc-b").unwrap()[0].units = 1;
        let plan = standby_plan(&units, &inp);
        let placed: Vec<(u64, u64)> = plan
            .iter()
            .map(|c| match c {
                StandbyChange::Place { unit, node, .. } => (*unit, *node),
                StandbyChange::Drop { .. } => panic!("nothing to drop: {c:?}"),
            })
            .collect();
        // 12 is emptier; then both hold 1 and 11 wins by id; then 12.
        assert_eq!(placed, vec![(7, 12), (70, 11), (8, 12)]);
        // Placed ones stay as they are.
        let done: Vec<UnitDescriptor> = units
            .iter()
            .zip(&plan)
            .map(|(d, c)| UnitDescriptor {
                standby: c.apply(d),
                ..d.clone()
            })
            .collect();
        assert!(standby_plan(&done, &inp).is_empty());
    }

    /// Never a standby on a node that holds a replica of the unit, nor two
    /// standbys of one unit in one DC.
    #[test]
    fn a_standby_never_shares_a_node_with_another_replica_of_its_unit() {
        let mut d = unit(7, 7, vec![sb(11, "dc-b"), sb(12, "dc-b")]);
        let inp = inputs(&[7], &[11, 12, 13]);
        // Doubled: the second goes.
        assert_eq!(
            standby_plan(std::slice::from_ref(&d), &inp),
            vec![StandbyChange::Drop {
                tenant: 7,
                unit: 7,
                node: 12,
                dc: "dc-b".into()
            }]
        );
        // A read copy on 11 there: the standby can't be 11.
        d.standby = vec![sb(11, "dc-b")];
        d.learners = vec![11];
        let plan = standby_plan(std::slice::from_ref(&d), &inp);
        assert!(
            matches!(&plan[..], [StandbyChange::Place { from: Some(11), node, .. }] if *node != 11),
            "{plan:?}"
        );
        // Only nodes holding the unit: nothing placed.
        let only = inputs(&[7], &[11]);
        d.standby.clear();
        assert!(standby_plan(std::slice::from_ref(&d), &only).is_empty());
    }

    /// Residency wins: a tenant with no allowed standby DC gets none, and
    /// loses one it had at once, cooldown or not.
    #[test]
    fn a_tenant_whose_residency_allows_no_standby_dc_gets_none() {
        let mut inp = inputs(&[], &[11]);
        inp.not_allowed.insert(7);
        inp.cooling.insert(7);
        assert!(standby_plan(&[unit(7, 7, vec![])], &inp).is_empty());
        assert_eq!(
            standby_plan(&[unit(7, 7, vec![sb(11, "dc-b")])], &inp),
            vec![StandbyChange::Drop {
                tenant: 7,
                unit: 7,
                node: 11,
                dc: "dc-b".into()
            }]
        );
    }

    /// A standby whose node left is replaced, but not during the unit's
    /// cooldown; at most `max` changes per plan; no standby DCs: dropped.
    #[test]
    fn a_lost_standby_is_replaced_after_its_cooldown_within_the_budget() {
        let d = unit(7, 7, vec![sb(19, "dc-b")]);
        let mut inp = inputs(&[7], &[11]);
        inp.cooling.insert(7);
        assert!(standby_plan(std::slice::from_ref(&d), &inp).is_empty());
        inp.cooling.clear();
        assert_eq!(
            standby_plan(std::slice::from_ref(&d), &inp),
            vec![StandbyChange::Place {
                tenant: 7,
                unit: 7,
                from: Some(19),
                node: 11,
                dc: "dc-b".into()
            }]
        );
        let many: Vec<UnitDescriptor> = (1..=5).map(|u| unit(7, u, vec![])).collect();
        inp.max = 2;
        assert_eq!(standby_plan(&many, &inp).len(), 2);
        inp.dcs.clear();
        inp.max = usize::MAX;
        assert!(matches!(
            &standby_plan(std::slice::from_ref(&d), &inp)[..],
            [StandbyChange::Drop { node: 19, .. }]
        ));
    }
}
