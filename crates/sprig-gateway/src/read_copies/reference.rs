//! Learner copies of a tenant's reference unit (SE2466, step 2): the unit
//! its reference tables live in (shard [`sprig_engine::shards::REFERENCE_SHARD`], marked
//! [`UnitDescriptor::reference`]) gets one learner on each node of a target
//! set ([`Targets`]) that holds no voter of it, so a statement there reads
//! the reference rows on its own node. The set in use ([`TARGETS`], Kiran,
//! 18 Dec: SE2466's follow-up) is every node holding a copy of the tenant's
//! own unit, its read copies included, where the tenant's sessions run
//! (`forward::anywhere`). The nodes leading the tenant's shard units
//! (SE2466's first words) are kept as the other set, for when joins are
//! pushed to shard leaders.
//!
//! Only a reference unit with a descriptor of its own (shards placed on
//! their own, `SPRIGDB_ENGINE_SHARD_PLACEMENT=own`) has learners of its own.
//! Otherwise it follows its tenant's descriptor, as every shard does: it
//! has the tenant's voters and read copies, and this rule doesn't act.
//!
//! The rule runs where read copies are placed ([`super::apply_settings`],
//! on the reference unit's leader, every 5 s), in the same
//! compare-and-set write of the unit's descriptor: its `learners` are the
//! read copies (`placement.read_copies`, chosen as for any unit), then each
//! node of the target set, in id order. Read copies are listed first, and
//! `choose` keeps the first `want` learners listed, so a node that leaves
//! the set keeps its learner only while the read copies count it. [`super::reconcile`] then makes the group's Raft
//! learners match the descriptor; a new learner seeds from a snapshot
//! paced at `replication.snapshot_mb_per_second` (M18), as a read copy
//! does.
//!
//! **Who leads the tenant's shards** ([`shard_leaders_of`]): a node knows
//! the leader of each group it holds a replica of; for a shard unit with a
//! descriptor of its own that it doesn't hold, it takes that descriptor's
//! preferred leader, where the leadership mover takes it (spread over its
//! voters, or its home). The reference unit is marked `with_tenant`, so it
//! is led on a node holding a copy of the tenant's unit, which holds every
//! shard placed with the tenant too (SE2186): those are all seen (SE2565).
//!
//! **Grace** ([`Seen`]): a node keeps its place for [`GRACE`] after it was
//! last seen in the set, so a blip (a read copy replaced, or with the
//! shard-leader set an election or a transfer) doesn't drop a copy and
//! seed it again. A node that newly leads the reference unit counts the
//! learners listed as seen at its first pass.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use sprig_catalog::units::{NodeRecord, UnitDescriptor, UnitDirectory};
use sprig_engine::UnitId;
use sprig_engine::shards::{is_reference_unit, shard_of_unit};

use crate::node_engine::shard_leaders::{self, ShardLeaders};

/// The nodes a reference unit keeps a learner on (each holding no voter of
/// it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Targets {
    /// Each node leading one of the tenant's shard units (SE2466).
    ShardLeaders,
    /// Each node holding a copy of the tenant's own unit: its voters and
    /// read copies, where the tenant's sessions run.
    TenantHolders,
}

/// The target set in use: the nodes holding a copy of the tenant's unit
/// (Kiran, 18 Dec 2026 ~13:05 IST, SE2466's follow-up; SE2565).
pub const TARGETS: Targets = Targets::TenantHolders;

/// Whether `d` is its tenant's reference unit: by its id, or its marker.
#[must_use]
pub fn is_reference(d: &UnitDescriptor) -> bool {
    d.reference || is_reference_unit(UnitId(d.unit))
}

/// How long a node that left the target set keeps its learner of the
/// reference unit.
/// What the read-copy pass does with a unit's learners (SE2640).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pass {
    /// Not a reference unit: `placement.read_copies` alone.
    Plain,
    /// A reference unit with the DC's cluster version at this build: a
    /// learner on each target node too (SE2565).
    Reference,
    /// A reference unit below the cluster-version flip: left as it is,
    /// neither widened to its targets nor trimmed back to
    /// `placement.read_copies`, so leaders of two builds don't add and
    /// remove its learners in turn (review19 L4).
    Leave,
}

/// [`Pass`] for `d`, with `writable` whether the DC's cluster version is at
/// this build (`ops::dcs::fields_writable`, SE2100's rule).
#[must_use]
pub fn pass(d: &UnitDescriptor, writable: bool) -> Pass {
    match (is_reference(d), writable) {
        (false, _) => Pass::Plain,
        (true, true) => Pass::Reference,
        (true, false) => Pass::Leave,
    }
}

pub(super) const GRACE: Duration = Duration::from_secs(20);

/// A unit not looked at for this long is seen afresh (its leadership left
/// this node and came back).
const FRESH_AFTER: Duration = Duration::from_secs(15);

/// The learners the reference unit `d` should list: `copies` (its read
/// copies, as `choose` / `choose_in_dcs` gave them), then each node of
/// `targets` (id order) that is active in `nodes` and holds no voter, read
/// copy or standby of `d`.
#[must_use]
pub fn with_reference(
    d: &UnitDescriptor,
    copies: Vec<u64>,
    targets: &BTreeSet<u64>,
    nodes: &[NodeRecord],
) -> Vec<u64> {
    let mut out = copies;
    for n in targets {
        let active = nodes
            .iter()
            .any(|r| r.id == *n && r.state == sprig_catalog::units::NODE_ACTIVE);
        if active && !d.voters.contains(n) && !d.is_standby(*n) && !out.contains(n) {
            out.push(*n);
        }
    }
    out
}

/// The nodes leading the shard units of `reference`'s tenant, other than
/// `reference` itself and units marked `with_tenant` (queue shards):
/// `held`, each shard unit this node holds with its leader as Raft knows it
/// here (`None`: none known); `own`, the tenant's descriptors of their own,
/// whose preferred leader stands in for a shard not held here, or held with
/// no leader known (`spread`: over its voters in id order, else its home).
#[must_use]
pub fn shard_leaders_of(
    reference: &UnitDescriptor,
    held: &[(u64, Option<u64>)],
    own: &[UnitDescriptor],
    spread: bool,
) -> BTreeSet<u64> {
    let tenant = reference.tenant;
    let ours = |u: u64| {
        u != reference.unit
            && !is_reference_unit(UnitId(u))
            && shard_of_unit(UnitId(u)).is_some_and(|(t, _)| t == tenant)
    };
    let own_of = |u: u64| own.iter().find(|d| d.unit == u);
    let skipped = |u: u64| own_of(u).is_some_and(|d| d.with_tenant || d.reference);
    let preferred = |d: &UnitDescriptor| {
        if spread {
            let mut v = d.voters.clone();
            v.sort_unstable();
            shard_leaders::spread_leader(&v, d.unit)
        } else {
            Some(d.home)
        }
    };
    let mut out = BTreeSet::new();
    for (u, leader) in held {
        if !ours(*u) || skipped(*u) {
            continue;
        }
        if let Some(n) = leader.or_else(|| own_of(*u).and_then(preferred)) {
            out.insert(n);
        }
    }
    for d in own {
        if !ours(d.unit) || d.with_tenant || d.reference || held.iter().any(|(u, _)| *u == d.unit) {
            continue;
        }
        if let Some(n) = preferred(d) {
            out.insert(n);
        }
    }
    out
}

/// The nodes holding a copy of the tenant's own unit (`tenant`, its
/// descriptor): its voters and read copies, not its standbys (another DC's).
#[must_use]
pub fn tenant_holders_of(tenant: Option<&UnitDescriptor>) -> BTreeSet<u64> {
    tenant.map_or_else(BTreeSet::new, |t| {
        sprig_catalog::units::tenant_holders(t)
            .into_iter()
            .collect()
    })
}

/// When each node was last seen leading one of a reference unit's tenant's
/// shards, per reference unit led here.
#[derive(Debug, Default)]
pub struct Seen {
    units: HashMap<u64, Track>,
}

#[derive(Debug)]
struct Track {
    at: Instant,
    nodes: HashMap<u64, Instant>,
}

impl Seen {
    /// The nodes that keep a learner of reference unit `unit` at `now`:
    /// `leaders` (seen leading now) and those seen leading less than
    /// `grace` ago. At a unit's first pass here (or its first after
    /// [`FRESH_AFTER`] without one), the learners it lists (`listed`) count
    /// as seen now.
    pub fn within(
        &mut self,
        unit: u64,
        leaders: &BTreeSet<u64>,
        listed: &[u64],
        now: Instant,
        grace: Duration,
    ) -> BTreeSet<u64> {
        let mut fresh = false;
        let t = self.units.entry(unit).or_insert_with(|| {
            fresh = true;
            Track {
                at: now,
                nodes: HashMap::new(),
            }
        });
        if fresh || now.saturating_duration_since(t.at) > FRESH_AFTER {
            t.nodes = listed.iter().map(|n| (*n, now)).collect();
        }
        t.at = now;
        for n in leaders {
            t.nodes.insert(*n, now);
        }
        t.nodes
            .retain(|_, seen| now.saturating_duration_since(*seen) < grace);
        t.nodes.keys().copied().collect()
    }

    /// Forgets units not looked at for [`FRESH_AFTER`].
    fn prune(&mut self, now: Instant) {
        self.units
            .retain(|_, t| now.saturating_duration_since(t.at) <= FRESH_AFTER);
    }
}

fn seen() -> std::sync::MutexGuard<'static, Seen> {
    static SEEN: OnceLock<Mutex<Seen>> = OnceLock::new();
    SEEN.get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// The target set `which` of reference unit `d`: [`shard_leaders_of`]
/// (`held`, `own`, `spread` as there), or [`tenant_holders_of`] the
/// tenant's own descriptor, found among `own` (the tenant's descriptors of
/// their own).
#[must_use]
pub fn targets(
    which: Targets,
    d: &UnitDescriptor,
    held: &[(u64, Option<u64>)],
    own: &[UnitDescriptor],
    spread: bool,
) -> BTreeSet<u64> {
    match which {
        Targets::ShardLeaders => shard_leaders_of(d, held, own, spread),
        Targets::TenantHolders => {
            let t = sprig_engine::Engine::unit_of_tenant(d.tenant).0;
            tenant_holders_of(own.iter().find(|x| x.unit == t))
        }
    }
}

/// The nodes that should hold a learner of reference unit `d` (led here)
/// now: [`TARGETS`]'s set as this node sees it, with the grace. Voters and
/// inactive nodes are left out later ([`with_reference`]).
pub(super) fn wanted(
    node: &sprig_raft::Node,
    dir: &UnitDirectory,
    d: &UnitDescriptor,
) -> BTreeSet<u64> {
    let held = if TARGETS == Targets::ShardLeaders {
        held_here(node, d.tenant)
    } else {
        Vec::new()
    };
    let own = dir.of_tenant(d.tenant);
    let set = targets(
        TARGETS,
        d,
        &held,
        &own,
        shard_leaders::mode() == ShardLeaders::Spread,
    );
    let now = Instant::now();
    let mut s = seen();
    s.prune(now);
    s.within(d.unit, &set, &d.learners, now, GRACE)
}

/// `tenant`'s shard units held here, each with its leader as Raft knows it
/// here (this node when it leads).
fn held_here(node: &sprig_raft::Node, tenant: u64) -> Vec<(u64, Option<u64>)> {
    let me = node.id();
    node.groups()
        .into_iter()
        .filter(|u| shard_of_unit(UnitId(*u)).is_some_and(|(t, _)| t == tenant))
        .map(|u| {
            let leader = node
                .status(u)
                .and_then(|s| if s.is_leader { Some(me) } else { s.leader });
            (u, leader)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_catalog::units::ReplicaDc;
    use sprig_engine::shards::shard_unit;

    fn node(id: u64, state: &str) -> NodeRecord {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "gateway_id": format!("gw{id}"),
            "addr": "127.0.0.1",
            "failure_domain": "",
            "placement": true,
            "state": state,
        }))
        .expect("a node record")
    }

    fn nodes(ids: &[u64]) -> Vec<NodeRecord> {
        ids.iter().map(|i| node(*i, "active")).collect()
    }

    const T: u64 = 9_000;

    fn su(s: u32) -> u64 {
        shard_unit(T, s).expect("a shard unit").0
    }

    fn reference(voters: &[u64], learners: &[u64]) -> UnitDescriptor {
        UnitDescriptor {
            tenant: T,
            unit: sprig_engine::shards::reference_unit(T)
                .expect("a reference unit")
                .0,
            voters: voters.to_vec(),
            learners: learners.to_vec(),
            home: voters[0],
            reference: true,
            ..UnitDescriptor::default()
        }
    }

    fn set(n: &[u64]) -> BTreeSet<u64> {
        n.iter().copied().collect()
    }

    /// P1: each node leading a shard of the tenant gets a learner, unless
    /// it holds a voter; after the read copies, in id order, each once.
    /// SE2640 (review19 L4): below the cluster-version flip the pass
    /// leaves a reference unit's learners as they are; at this build it
    /// places them; a plain unit follows `placement.read_copies` either way.
    #[test]
    fn below_the_cluster_version_a_reference_unit_is_left_as_it_is() {
        let r = reference(&[1, 2, 3], &[4, 5]);
        assert_eq!(pass(&r, false), Pass::Leave);
        assert_eq!(pass(&r, true), Pass::Reference);
        let mut plain = r.clone();
        plain.reference = false;
        plain.unit = plain.tenant;
        assert_eq!(pass(&plain, false), Pass::Plain);
        assert_eq!(pass(&plain, true), Pass::Plain);
    }

    #[test]
    fn a_reference_unit_gets_a_learner_on_each_node_leading_a_shard() {
        let all = nodes(&[1, 2, 3, 4, 5, 6]);
        let d = reference(&[1, 2, 3], &[]);
        assert_eq!(
            with_reference(&d, Vec::new(), &set(&[5, 1, 4]), &all),
            vec![4, 5],
            "nodes 4 and 5 lead shards and hold no voter: a learner each; node 1 holds a voter"
        );
        assert_eq!(
            with_reference(&d, vec![6], &set(&[4]), &all),
            vec![6, 4],
            "the read copy first, then the shard leader"
        );
        assert_eq!(
            with_reference(&d, vec![4], &set(&[4, 5]), &all),
            vec![4, 5],
            "a read copy on a shard leader's node is listed once"
        );
        assert!(with_reference(&d, Vec::new(), &set(&[1, 2, 3]), &all).is_empty());
    }

    /// P1: a node not active (draining, dead, unknown) gets none, nor a
    /// standby (another DC's copy).
    #[test]
    fn no_learner_on_a_node_not_active_or_a_standby() {
        let mut all = nodes(&[1, 2, 3, 4]);
        all.push(node(5, "draining"));
        all.push(node(6, "dead"));
        let mut d = reference(&[1, 2, 3], &[]);
        d.standby = vec![ReplicaDc {
            node: 4,
            dc: "dc-b".into(),
        }];
        assert!(
            with_reference(&d, Vec::new(), &set(&[4, 5, 6, 7]), &all).is_empty(),
            "4 is a standby, 5 drains, 6 is dead, 7 has no record"
        );
    }

    /// P1: a node that stops leading the tenant's shards loses its learner,
    /// unless the read copies keep it (they keep the first `want` listed).
    #[test]
    fn a_node_that_stops_leading_loses_its_learner_unless_a_read_copy_keeps_it() {
        let all = nodes(&[1, 2, 3, 4, 5, 6]);
        let counts = std::collections::BTreeMap::new();
        // 4 and 5 were shard leaders; now only 5 is.
        let d = reference(&[1, 2, 3], &[4, 5]);
        let next = |d: &UnitDescriptor, want: usize, leaders: &[u64]| {
            with_reference(
                d,
                super::super::choose(d, want, &all, &counts),
                &set(leaders),
                &all,
            )
        };
        assert_eq!(next(&d, 0, &[5]), vec![5], "no read copies: 4 goes");
        assert_eq!(
            next(&d, 1, &[5]),
            vec![4, 5],
            "one read copy: the first listed, 4, stays as it"
        );
        // A read copy (6) listed first, then a shard leader's learner (4).
        let d = reference(&[1, 2, 3], &[6, 4]);
        assert_eq!(
            next(&d, 1, &[]),
            vec![6],
            "4 stops leading: it goes, 6 stays"
        );
        assert_eq!(
            next(&d, 1, &[4]),
            vec![6, 4],
            "nothing changes while 4 leads"
        );
        assert!(next(&d, 0, &[]).is_empty());
    }

    /// Who leads the tenant's shards: the Raft leader of each shard held
    /// here; the preferred leader of a shard with a descriptor of its own
    /// not held here (spread over its voters, or its home). Not the
    /// reference unit, the tenant's own unit, another tenant's shards, or a
    /// queue shard.
    #[test]
    fn the_shard_leaders_are_the_raft_leaders_held_and_the_preferred_of_the_rest() {
        let r = reference(&[1, 2, 3], &[]);
        let own_shard = UnitDescriptor {
            tenant: T,
            unit: su(4),
            voters: vec![6, 4, 5],
            home: 6,
            ..UnitDescriptor::default()
        };
        let queue = UnitDescriptor {
            tenant: T,
            unit: su(5),
            voters: vec![7, 8, 9],
            home: 7,
            with_tenant: true,
            ..UnitDescriptor::default()
        };
        let tenant = UnitDescriptor {
            tenant: T,
            unit: T,
            voters: vec![1, 2, 3],
            home: 1,
            ..UnitDescriptor::default()
        };
        let own = vec![tenant, r.clone(), own_shard, queue];
        let other = shard_unit(T + 1, 2).unwrap().0;
        let held = vec![
            (su(2), Some(1)),
            (su(3), Some(4)),
            (r.unit, Some(2)),
            (su(9), Some(3)),
            (T, Some(3)),
            (other, Some(7)),
            (su(5), Some(8)),
        ];
        let spread = shard_leaders::spread_leader(&[4, 5, 6], su(4)).unwrap();
        assert_eq!(
            shard_leaders_of(&r, &held, &own, true),
            set(&[1, 3, 4, spread])
        );
        assert_eq!(shard_leaders_of(&r, &held, &own, false), set(&[1, 3, 4, 6]));
        // Held with no leader known: its descriptor's preferred leader, if
        // it has one of its own; else nothing.
        let held = vec![(su(4), None), (su(2), None)];
        assert_eq!(shard_leaders_of(&r, &held, &own, false), set(&[6]));
        assert!(shard_leaders_of(&r, &[], &[], true).is_empty());
    }

    /// The other target set: each node holding a copy of the tenant's own
    /// unit (voters and read copies, not standbys) gets a learner unless it
    /// holds a voter of the reference unit. A reference unit is known by its
    /// id or its marker.
    #[test]
    fn the_tenant_holders_are_its_voters_and_read_copies() {
        let all = nodes(&[1, 2, 3, 4, 5, 6]);
        let tenant = UnitDescriptor {
            tenant: T,
            unit: T,
            voters: vec![1, 2, 3],
            learners: vec![5],
            home: 1,
            standby: vec![ReplicaDc {
                node: 6,
                dc: "dc-b".into(),
            }],
            ..UnitDescriptor::default()
        };
        let holders = tenant_holders_of(Some(&tenant));
        assert_eq!(holders, set(&[1, 2, 3, 5]), "the standby (6) isn't one");
        assert!(tenant_holders_of(None).is_empty());
        // The set in use (Kiran, 18 Dec), picked from the tenant's own
        // descriptors; the shard leaders' set from the same inputs differs.
        assert_eq!(TARGETS, Targets::TenantHolders);
        let r = reference(&[1, 2, 3], &[]);
        let own = vec![tenant, r.clone()];
        let held = vec![(su(2), Some(4))];
        assert_eq!(targets(TARGETS, &r, &held, &own, true), holders);
        assert_eq!(
            targets(Targets::ShardLeaders, &r, &held, &own, true),
            set(&[4])
        );
        assert!(
            targets(
                Targets::TenantHolders,
                &r,
                &held,
                std::slice::from_ref(&r),
                true
            )
            .is_empty()
        );
        // The reference unit on the tenant's voters: the read copy (5) gets one.
        let d = reference(&[1, 2, 3], &[]);
        assert_eq!(with_reference(&d, Vec::new(), &holders, &all), vec![5]);
        // Moved to 2, 3, 4: node 1 and the read copy get one each.
        let d = reference(&[2, 3, 4], &[]);
        assert_eq!(with_reference(&d, Vec::new(), &holders, &all), vec![1, 5]);
        assert!(is_reference(&d));
        let unmarked = UnitDescriptor {
            reference: false,
            ..d.clone()
        };
        assert!(is_reference(&unmarked), "the id alone");
        let marked = UnitDescriptor {
            unit: su(7),
            reference: true,
            ..d
        };
        assert!(is_reference(&marked), "the marker alone");
        assert!(!is_reference(&UnitDescriptor {
            reference: false,
            ..marked
        }));
    }

    /// A node keeps its place for the grace after it was last seen leading;
    /// a unit seen afresh counts the learners it lists as seen now.
    #[test]
    fn a_learner_outlives_a_leadership_blip_by_the_grace() {
        let g = Duration::from_secs(20);
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut s = Seen::default();
        // First pass: node 5 is listed, node 4 leads.
        assert_eq!(s.within(1, &set(&[4]), &[5], at(0), g), set(&[4, 5]));
        // 4 stops leading: kept through the grace, gone after it.
        assert_eq!(s.within(1, &set(&[]), &[4, 5], at(5), g), set(&[4, 5]));
        assert_eq!(s.within(1, &set(&[]), &[4, 5], at(15), g), set(&[4, 5]));
        assert_eq!(s.within(1, &set(&[6]), &[4, 5], at(21), g), set(&[6]));
        // Led again within the grace: kept from then on.
        assert_eq!(s.within(1, &set(&[]), &[6], at(30), g), set(&[6]));
        assert_eq!(s.within(1, &set(&[6]), &[6], at(35), g), set(&[6]));
        assert_eq!(s.within(1, &set(&[]), &[6], at(50), g), set(&[6]));
        assert!(s.within(1, &set(&[]), &[6], at(55), g).is_empty());
        assert!(
            s.within(1, &set(&[]), &[6], at(60), g).is_empty(),
            "a listing not yet rewritten doesn't bring it back"
        );
        // Units are apart; a unit not looked at for a while is seen afresh
        // from its listed learners.
        assert_eq!(s.within(2, &set(&[]), &[7], at(55), g), set(&[7]));
        assert_eq!(s.within(1, &set(&[]), &[8], at(90), g), set(&[8]));
        s.prune(at(200));
        assert!(s.units.is_empty());
    }
}
