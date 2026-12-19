//! Extra read-only copies of a tenant's unit: non-voting learners listed in
//! its unit descriptor (`learners`), which receive every change and serve
//! reader sessions ([`crate::reader`]) as voters do, without slowing
//! commits.
//!
//! The tenant's `placement.read_copies` says how many (`sprigctl unit
//! read-copies <tenant> <n>` sets it). The unit's leader keeps the
//! descriptor's learners at that number: it adds nodes that hold no
//! replica of the unit (active nodes placing units per tenant, in failure
//! domains the unit doesn't use yet when there are such, fewest units
//! first, a read copy counting as a unit held: SE2185) and drops the last
//! ones listed, rewriting the descriptor compare-and-set with its
//! generation raised.
//!
//! The descriptor says which nodes hold them; the unit's leader makes the
//! group's configuration match: it adds each listed learner that the group
//! lacks (the learner node creates its replica when the leader's first
//! message arrives and catches up from a snapshot and the log) and removes
//! learners the descriptor no longer lists. Voters are never changed here.
//! The units that follow the tenant's descriptor (its partition groups,
//! its shards placed with it) get and lose the same learners from their
//! own leaders ([`crate::ops::moves`], SE2186), so a read copy holds all
//! of the tenant's data. The tenant's own unit adds a new learner only
//! once the units following it on its leader's node list it (SE2189): a
//! read copy's node then holds them all by the time its copy of the
//! tenant can take reader logins, which also wait for them to catch up
//! ([`crate::reader::replica_ready`]).
//!
//! **Across DCs (N3, SE2101).** Standby learners (the descriptor's
//! `standby`, another DC's copies) are never counted or removed here. With
//! the cluster across DCs, `placement.read_copy_dcs` names the DCs the read
//! copies go in (filled in turn; empty: the home DC): a copy outside the
//! home DC goes to an active node of that DC by the global node records,
//! fewest units first, only where the tenant's residency allows the DC
//! (`ops::dcs::allows`), and is listed in `learner_dcs`. Each such DC gets a
//! copy of the descriptor (`standby-units/`), so its nodes keep the replica
//! and can find the unit (`ops::dcs::copy_to_dcs`).
//!
//! **Reference units (SE2466).** A tenant's reference unit also keeps a
//! learner on each node of a target set (the nodes leading the tenant's
//! shard units, or those holding a copy of the tenant's unit) that holds no
//! voter of it, listed after its read copies ([`reference`]). Only with
//! shards placed on their own: otherwise it follows its tenant's descriptor.

pub mod reference;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sprig_catalog::units::{GlobalNode, NodeRecord, ReplicaDc, UnitDescriptor, UnitDirectory};
use sprig_common::{CancellationToken, Result};
use sprig_meta::{Cmp, Consistency, MetaStore, Op, Record};
use sprig_raft::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

/// How often the leader compares its units' learners with the descriptors.
const EVERY: Duration = Duration::from_secs(1);

/// How often the leader compares its units' descriptors with
/// `placement.read_copies`.
const SETTING_EVERY: u32 = 5;

/// The most extra read copies a unit may have.
pub const MAX_READ_COPIES: u64 = 16;

/// `placement.read_copies`: extra read-only copies of a tenant's unit.
pub static READ_COPIES: Setting<u64> = Setting {
    key: "placement.read_copies",
    default: 0,
    scopes: Scopes::TREE,
    hard: HardBounds::range(0, 16),
    apply: Apply::Live,
    operator_only: false,
    owner: 61,
    doc: "Extra read-only copies (non-voting learners) of each of the tenant's units, serving reads from copies",
};
sprig_settings::register!(READ_COPIES);

/// `placement.read_copy_dcs`: the DCs the tenant's read copies go in.
pub static READ_COPY_DCS: Setting<Cow<'static, str>> = Setting {
    key: "placement.read_copy_dcs",
    default: Cow::Borrowed(""),
    scopes: Scopes::TREE,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: false,
    owner: 61,
    doc: "Data centres the tenant's read copies (placement.read_copies) go in, comma-separated and filled in turn; empty: the home DC. Needs the engine cluster across DCs (SPRIGDB_ENGINE_MULTI_DC); a DC the tenant's residency doesn't allow gets none",
};
sprig_settings::register!(READ_COPY_DCS);

/// The DCs `text` names, in order (`placement.read_copy_dcs`).
#[must_use]
pub fn parse_dcs(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for d in text.split(',').map(str::trim).filter(|d| !d.is_empty()) {
        if !out.iter().any(|x| x == d) {
            out.push(d.to_owned());
        }
    }
    out
}

/// Keeps the learners of the units this node leads equal to their
/// descriptors', and the descriptors' learners at `placement.read_copies`,
/// until `stop`.
pub async fn follow(dir: Arc<UnitDirectory>, store: Arc<dyn MetaStore>, stop: CancellationToken) {
    let mut pass = 0u32;
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(EVERY) => {}
        }
        pass = pass.wrapping_add(1);
        if pass.is_multiple_of(SETTING_EVERY) {
            apply_settings(&dir, &store).await;
        }
        let dir = Arc::clone(&dir);
        let _ = tokio::task::spawn_blocking(move || reconcile(&dir)).await;
        publish_read_counts();
    }
}

/// `tenant`'s `placement.read_copies`, from its latest catalog; `None`
/// when it can't be loaded now (the descriptor stays as it is: never the
/// DC's or global value in place of the tenant's, SE760).
async fn wanted(tenant: u64) -> Option<usize> {
    match crate::reader::tenant_value_latest(&READ_COPIES, tenant).await {
        Ok(n) => Some(usize::try_from(n.min(MAX_READ_COPIES)).unwrap_or(0)),
        Err(e) => {
            tracing::debug!(tenant, error = %e, "read copies: the tenant's settings aren't readable now");
            None
        }
    }
}

/// `tenant`'s `placement.read_copy_dcs` with the cluster across DCs and the
/// DC's cluster version at this build's (SE2100's rule: no `learner_dcs`
/// written while an older node could drop them); empty otherwise, or when
/// unreadable: the home DC, as before N3.
async fn wanted_dcs(tenant: u64, store: &dyn MetaStore) -> Vec<String> {
    if !crate::ops::dcs::on() || !crate::ops::dcs::fields_writable(store).await {
        return Vec::new();
    }
    match crate::reader::tenant_value_latest(&READ_COPY_DCS, tenant).await {
        Ok(t) => parse_dcs(&t),
        Err(_) => Vec::new(),
    }
}

/// The units this node leads whose descriptor lists a different number of
/// learners than their tenant's `placement.read_copies` (or learners in
/// other DCs than `placement.read_copy_dcs` names): their descriptors
/// rewritten.
#[allow(clippy::too_many_lines)] // one pass, step by step
async fn apply_settings(dir: &UnitDirectory, store_arc: &Arc<dyn MetaStore>) {
    let store = store_arc.as_ref();
    let (Some(node), Ok(engine)) = (
        crate::node_engine::raft_node(),
        crate::node_engine::engine(),
    ) else {
        return;
    };
    let mut nodes: Option<Vec<NodeRecord>> = None;
    let mut writable: Option<bool> = None;
    for g in node.groups() {
        if g >= sprig_engine::NODE_UNIT.0 || engine.leader_epoch(sprig_engine::UnitId(g)) == 0 {
            continue;
        }
        // A unit with a descriptor of its own: the tenant's, or a shard
        // unit placed on its own (S1b), which keeps its tenant's number of
        // read copies.
        let Some(d) = dir.get(g).filter(|d| d.unit == g) else {
            continue;
        };
        // A voter on a lost node: the unit is being re-replicated, and its
        // learner is the replacement catching up, not a read copy. Likewise
        // while a replacement of it runs here (SE1132).
        if crate::ops::replicate::short_of_copies(g) || crate::ops::replicate::replacing(g) {
            continue;
        }
        // A replica move lists its target as a learner until it is done.
        if d.moving.is_some() {
            continue;
        }
        let Some(want) = wanted(d.tenant).await else {
            continue;
        };
        let dcs = wanted_dcs(d.tenant, store).await;
        // The tenant's reference unit also keeps a learner on each node of
        // its target set (SE2466, SE2565), once the DC's cluster version is
        // this build's; below it the unit is left alone (SE2640).
        let pass = if reference::is_reference(&d) {
            if writable.is_none() {
                writable = Some(crate::ops::dcs::fields_writable(store).await);
            }
            reference::pass(&d, writable == Some(true))
        } else {
            reference::Pass::Plain
        };
        let targets = match pass {
            reference::Pass::Plain => None,
            reference::Pass::Reference => Some(reference::wanted(&node, dir, &d)),
            reference::Pass::Leave => continue,
        };
        if targets.is_none()
            && dcs.is_empty()
            && d.learners.len() == want
            && d.learner_dcs.is_empty()
        {
            continue;
        }
        if nodes.is_none() {
            nodes = sprig_catalog::units::nodes(store).await.ok();
        }
        let Some(all) = nodes.as_deref() else { return };
        let counts = dir.counts();
        let here = crate::ops::dcs::dc_of(store);
        // The per-unit residency check (SE2101), for each DC named.
        let mut allowed: Vec<String> = Vec::new();
        for x in &dcs {
            if crate::ops::dcs::allows(d.tenant, x).await {
                allowed.push(x.clone());
            }
        }
        let global = crate::ops::dcs::global_nodes();
        let was: Vec<String> = d.learner_dcs.iter().map(|r| r.dc.clone()).collect();
        let r = set_learners(store, d.tenant, d.unit, |d| {
            let (mut next, in_dcs) = if dcs.is_empty() {
                (choose(d, want, all, &counts), Vec::new())
            } else {
                choose_in_dcs(d, want, &dcs, &allowed, &here, all, &global, &counts)
            };
            if let Some(t) = &targets {
                next = reference::with_reference(d, next, t, all);
            }
            if next == d.learners && in_dcs == d.learner_dcs {
                return false;
            }
            d.learners = next;
            d.learner_dcs = in_dcs;
            true
        })
        .await;
        match r {
            Ok(Some(d)) => {
                dir.put(d.clone());
                if let Some(t) = &targets {
                    tracing::info!(tenant = d.tenant, unit = d.unit, learners = ?d.learners, targets = ?t, set = ?reference::TARGETS, read_copies = want, "reference unit: a learner on each target node holding no voter");
                }
                tracing::info!(tenant = d.tenant, unit = d.unit, learners = ?d.learners, in_dcs = ?d.learner_dcs, "read copies: the unit's descriptor follows placement.read_copies");
                if !d.learner_dcs.is_empty() || !was.is_empty() {
                    crate::ops::dcs::copy_to_dcs(store_arc, &d, &was).await;
                }
            }
            Ok(None) => {}
            Err(e) => {
                tracing::debug!(tenant = d.tenant, error = %e, "read copies: descriptor not rewritten now");
            }
        }
    }
}

/// The learners a unit should list for `want` copies: the ones it lists
/// (the first `want`), then active nodes placing units per tenant that
/// hold none of its replicas, in failure domains the unit doesn't use yet
/// first, fewest units first.
#[must_use]
pub fn choose(
    d: &UnitDescriptor,
    want: usize,
    nodes: &[NodeRecord],
    counts: &BTreeMap<u64, (usize, usize)>,
) -> Vec<u64> {
    let mut out: Vec<u64> = d.learners.iter().copied().take(want).collect();
    let domain = |id: u64| {
        nodes.iter().find(|n| n.id == id).map_or_else(
            || format!("node-{id}"),
            |n| {
                if n.failure_domain.is_empty() {
                    format!("node-{}", n.id)
                } else {
                    n.failure_domain.clone()
                }
            },
        )
    };
    let mut candidates: Vec<&NodeRecord> = nodes
        .iter()
        .filter(|n| n.state == "active" && n.placement)
        .filter(|n| !d.voters.contains(&n.id) && !out.contains(&n.id))
        .collect();
    while out.len() < want && !candidates.is_empty() {
        let used: Vec<String> = d
            .voters
            .iter()
            .chain(out.iter())
            .map(|n| domain(*n))
            .collect();
        let best = candidates
            .iter()
            .enumerate()
            .min_by_key(|(_, n)| {
                let d = domain(n.id);
                (
                    used.contains(&d),
                    counts.get(&n.id).map_or(0, |c| c.0),
                    n.id,
                )
            })
            .map(|(i, _)| i);
        let Some(i) = best else { break };
        out.push(candidates.remove(i).id);
    }
    out
}

/// The learners (and the DCs of those outside the home DC `here`) a unit
/// should list for `want` copies spread over `dcs` in turn (SE2101): the
/// learners it lists that fill a slot of their DC, then, per empty slot,
/// an active node of that DC holding none of its replicas, fewest units
/// first (`local`: this DC's records; `global`: every DC's). A DC not in
/// `allowed` (residency) gets none.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn choose_in_dcs(
    d: &UnitDescriptor,
    want: usize,
    dcs: &[String],
    allowed: &[String],
    here: &str,
    local: &[NodeRecord],
    global: &[GlobalNode],
    counts: &BTreeMap<u64, (usize, usize)>,
) -> (Vec<u64>, Vec<ReplicaDc>) {
    let slots: Vec<&str> = (0..want)
        .map(|i| dcs[i % dcs.len()].as_str())
        .filter(|x| allowed.iter().any(|a| a == x))
        .collect();
    let dc_of = |n: u64| d.learner_dc(n).unwrap_or(here).to_owned();
    let mut taken: Vec<(u64, String)> = Vec::new();
    let mut open: Vec<&str> = Vec::new();
    let mut kept: Vec<u64> = d.learners.clone();
    for s in &slots {
        if let Some(i) = kept.iter().position(|n| dc_of(*n) == *s) {
            let n = kept.remove(i);
            taken.push((n, (*s).to_owned()));
        } else {
            open.push(*s);
        }
    }
    for s in open {
        let used = |id: u64| {
            d.voters.contains(&id) || d.is_standby(id) || taken.iter().any(|(t, _)| *t == id)
        };
        let units = |id: u64| counts.get(&id).map_or(0, |c| c.0);
        let pick = if s == here {
            local
                .iter()
                .filter(|n| n.state == "active" && n.placement && !used(n.id))
                .min_by_key(|n| (units(n.id), n.id))
                .map(|n| n.id)
        } else {
            global
                .iter()
                .filter(|n| n.dc == s && n.state == "active" && !used(n.id))
                .min_by_key(|n| (units(n.id), n.id))
                .map(|n| n.id)
        };
        if let Some(id) = pick {
            taken.push((id, s.to_owned()));
        }
    }
    let learners = taken.iter().map(|(n, _)| *n).collect();
    let in_dcs = taken
        .into_iter()
        .filter(|(_, x)| x != here)
        .map(|(node, dc)| ReplicaDc { node, dc })
        .collect();
    (learners, in_dcs)
}

/// Rewrites the descriptor of `tenant`'s unit `unit` (its own unit, or a
/// shard unit placed on its own) with `f`, compare-and-set, raising its
/// generation; `f` returns `false` to leave it. The descriptor stored,
/// `None` when there is none or `f` left it.
async fn set_learners(
    store: &dyn MetaStore,
    tenant: u64,
    unit: u64,
    mut f: impl FnMut(&mut UnitDescriptor) -> bool,
) -> Result<Option<UnitDescriptor>> {
    let key = sprig_catalog::units::unit_key(store, tenant, unit)?;
    for _ in 0..5 {
        let Some(kv) = store.get(&key, Consistency::Linearizable).await? else {
            return Ok(None);
        };
        let mut d = Record::<UnitDescriptor>::decode(&kv.value)?.body;
        if !f(&mut d) {
            return Ok(None);
        }
        d.generation += 1;
        let r = store
            .txn(sprig_meta::Txn {
                when: vec![Cmp::ModRev(key.clone(), kv.mod_revision)],
                then: vec![Op::Put {
                    key: key.clone(),
                    value: Record::new(d.clone()).encode()?,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            return Ok(Some(d));
        }
    }
    Ok(None)
}

/// Reads served on this node's copies, by how they were let through
/// (`local`: at once; `waited`: after a short wait; `barrier`: after the
/// leader confirmed its commits).
fn publish_read_counts() {
    let (local, waited, barrier) = sprig_engine::reads::stats().get();
    for (served, n) in [("local", local), ("waited", waited), ("barrier", barrier)] {
        metrics::counter!("sprig_unit_follower_reads_total", "served" => served).absolute(n);
    }
}

/// One pass: at most one change per unit (a change waits for the previous
/// one). Returns how many changes it proposed.
fn reconcile(dir: &UnitDirectory) -> usize {
    let (Some(node), Ok(engine)) = (
        crate::node_engine::raft_node(),
        crate::node_engine::engine(),
    ) else {
        return 0;
    };
    let mut n = 0;
    for g in node.groups() {
        if g >= sprig_engine::NODE_UNIT.0 || engine.leader_epoch(sprig_engine::UnitId(g)) == 0 {
            continue;
        }
        let Some(d) = dir.get(g) else { continue };
        // (Re-replication, an operator's replacement, or a replica move's
        // leader, owns the unit's learners meanwhile: SE1132.)
        if d.unit != g
            || crate::ops::replicate::short_of_copies(g)
            || crate::ops::replicate::replacing(g)
            || d.moving.is_some()
        {
            continue;
        }
        let Some(st) = node.status(g) else { continue };
        let single = |t: ConfChangeType, id: u64| {
            let mut c = ConfChangeSingle::default();
            c.set_change_type(t);
            c.node_id = id;
            c
        };
        // A tenant's own unit gets a new read copy once the units that
        // follow it here have it (SE2189): its node then holds them all
        // when its copy of the tenant (catalog, logins) can serve. Its
        // standbys (another DC's copies, placed by the controller's standby
        // loop: SE2102) join the same way, after the read copies.
        let wanted: Vec<u64> = d
            .learners
            .iter()
            .copied()
            .chain(d.standby.iter().map(|s| s.node))
            .collect();
        let add = wanted
            .iter()
            .find(|l| !st.learners.contains(l) && !st.voters.contains(l))
            .filter(|l| {
                let ok = followers_hold(&node, dir, &d, **l);
                if !ok {
                    tracing::debug!(
                        unit = g,
                        node = **l,
                        "read copies: the units following the tenant gain the read copy first"
                    );
                }
                ok
            })
            .map(|l| single(ConfChangeType::AddLearnerNode, *l));
        // Standbys (another DC's copies, SE2101) aren't read copies: never
        // removed here.
        let remove = st
            .learners
            .iter()
            .find(|l| !d.learners.contains(l) && !d.is_standby(**l))
            .map(|l| single(ConfChangeType::RemoveNode, *l));
        let Some(change) = add.or(remove) else {
            continue;
        };
        let what = (change.get_change_type(), change.node_id);
        let mut cc = ConfChangeV2::default();
        cc.mut_changes().push(change);
        match node.change_membership(g, cc) {
            Ok(_) => {
                n += 1;
                tracing::info!(unit = g, change = ?what.0, node = what.1, "read copies: changing the unit's learners to match its descriptor");
            }
            Err(e) => {
                tracing::debug!(unit = g, error = %e, "read copies: learner change not proposed now");
            }
        }
    }
    n
}

/// Whether every unit held here that follows `d` (its tenant's partition
/// groups and shards placed with it), with `d`'s voters, already lists
/// node `l` as a learner or voter. Units whose voters differ (a move or a
/// replacement running) aren't waited for.
fn followers_hold(
    node: &sprig_raft::Node,
    dir: &UnitDirectory,
    d: &UnitDescriptor,
    l: u64,
) -> bool {
    let mut want = d.voters.clone();
    want.sort_unstable();
    node.groups().into_iter().all(|u| {
        if u == d.unit
            || u >= sprig_engine::NODE_UNIT.0
            || crate::node_engine::placed_by(dir, u) != d.unit
        {
            return true;
        }
        let Some(st) = node.status(u) else {
            return true;
        };
        let mut have = st.voters.clone();
        have.sort_unstable();
        have != want
            || !st.voters_outgoing.is_empty()
            || st.learners.contains(&l)
            || st.voters.contains(&l)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u64, domain: &str) -> NodeRecord {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "gateway_id": format!("gw{id}"),
            "addr": "127.0.0.1",
            "failure_domain": domain,
            "placement": true,
            "state": "active",
        }))
        .expect("a node record")
    }

    #[test]
    fn read_copies_go_to_new_domains_then_to_the_emptiest_nodes() {
        let d = UnitDescriptor {
            tenant: 7,
            unit: 7,
            voters: vec![1, 2, 3],
            learners: Vec::new(),
            home: 1,
            generation: 1,
            moving: None,
            last_move: None,
            ..Default::default()
        };
        let nodes = [
            node(1, "a"),
            node(2, "b"),
            node(3, "c"),
            node(4, "a"),
            node(5, "d"),
            node(6, "e"),
        ];
        let counts = BTreeMap::from([(4, (0, 0)), (5, (9, 0)), (6, (2, 0))]);
        assert_eq!(choose(&d, 1, &nodes, &counts), vec![6]);
        assert_eq!(choose(&d, 2, &nodes, &counts), vec![6, 5]);
        assert_eq!(choose(&d, 3, &nodes, &counts), vec![6, 5, 4]);
        assert_eq!(choose(&d, 9, &nodes, &counts).len(), 3);
        let with = UnitDescriptor {
            learners: vec![5, 4],
            ..d
        };
        assert_eq!(choose(&with, 1, &nodes, &counts), vec![5]);
        assert!(choose(&with, 0, &nodes, &counts).is_empty());
    }

    #[test]
    fn read_copies_go_to_the_named_dcs_and_never_count_standbys() {
        let d = UnitDescriptor {
            tenant: 7,
            unit: 7,
            voters: vec![1, 2, 3],
            learners: vec![4],
            home: 1,
            generation: 1,
            standby: vec![ReplicaDc {
                node: 21,
                dc: "dc-b".into(),
            }],
            ..UnitDescriptor::default()
        };
        let local = [
            node(1, "a"),
            node(2, "b"),
            node(3, "c"),
            node(4, "d"),
            node(5, "e"),
        ];
        let g = |id: u64, dc: &str| GlobalNode {
            id,
            dc: dc.into(),
            gateway_id: format!("gw{id}"),
            state: "active".into(),
            ..GlobalNode::default()
        };
        let global = [g(21, "dc-b"), g(22, "dc-b"), g(23, "dc-b"), g(31, "dc-c")];
        let counts = BTreeMap::from([(22, (5, 0)), (23, (1, 0))]);
        let dcs = vec!["dc-a".to_owned(), "dc-b".to_owned(), "dc-c".to_owned()];
        let all = dcs.clone();
        // One copy per DC: 4 stays (home DC), dc-b's emptiest non-standby
        // node, dc-c's only one.
        let (l, in_dcs) = choose_in_dcs(&d, 3, &dcs, &all, "dc-a", &local, &global, &counts);
        assert_eq!(l, vec![4, 23, 31]);
        assert_eq!(
            in_dcs,
            vec![
                ReplicaDc {
                    node: 23,
                    dc: "dc-b".into()
                },
                ReplicaDc {
                    node: 31,
                    dc: "dc-c".into()
                },
            ]
        );
        // Residency allows only dc-a and dc-b: dc-c gets none.
        let ab = vec!["dc-a".to_owned(), "dc-b".to_owned()];
        let (l, in_dcs) = choose_in_dcs(&d, 3, &dcs, &ab, "dc-a", &local, &global, &counts);
        assert_eq!(l, vec![4, 23]);
        assert_eq!(in_dcs.len(), 1);
        // The standby (21) is never taken, even as the only node left.
        let only = [g(21, "dc-b")];
        let (l, _) = choose_in_dcs(&d, 2, &ab, &ab, "dc-a", &local, &only, &counts);
        assert_eq!(l, vec![4]);
        assert_eq!(parse_dcs(" dc-b, dc-a ,dc-b,,"), vec!["dc-b", "dc-a"]);
    }

    fn desc(tenant: u64, voters: &[u64], learners: &[u64]) -> UnitDescriptor {
        serde_json::from_value(serde_json::json!({
            "tenant": tenant,
            "unit": tenant,
            "voters": voters,
            "learners": learners,
            "home": voters[0],
            "generation": 1,
        }))
        .expect("a descriptor")
    }

    /// SE2185 (readcopy's gap 1): the node counts read copies are placed
    /// by (`UnitDirectory::counts`, "fewest units first") count read
    /// copies too. Before, they counted voters only, so every tenant's
    /// read copy went to the node with the fewest voters, however many read
    /// copies it already held. Here node 4 holds two read copies and node 5
    /// one voter: the next copy goes to node 5.
    #[test]
    fn read_copies_already_held_count_when_placing_another() {
        let dir = UnitDirectory::new();
        dir.put(desc(7, &[1, 2, 3], &[4]));
        dir.put(desc(8, &[1, 2, 3], &[4]));
        dir.put(desc(9, &[1, 2, 5], &[]));
        let nodes = [
            node(1, "a"),
            node(2, "b"),
            node(3, "c"),
            node(4, "d"),
            node(5, "e"),
        ];
        let d = desc(10, &[1, 2, 3], &[]);
        assert_eq!(choose(&d, 1, &nodes, &dir.counts()), vec![5]);
    }
}
