//! Partition groups placed on their own (SE1652, N2 M15 step 5).
//!
//! On a replicated node a stream's partitions commit through its tenant's
//! partition groups (bit 62 units, SE227): partition `p` through group
//! `p mod groups` ([`crate::node_engine::stream_groups`]). By default a
//! group follows its tenant's descriptor, so all of a tenant's partitions
//! live on the tenant's three voters, whatever the cluster's size.
//!
//! With [`GROUP_PLACEMENT_VAR`] `own` (and placement on), each group gets
//! a descriptor of its own (`units/<tenant>/<group unit>`), as a split's
//! shard units do with S1b (SE1615):
//!
//! ```text
//! every 5 s, on the node leading a tenant's own unit, for each of the
//! tenant's partition groups held here that still follows the tenant:
//!   the tenant's descriptor has a move pending       → wait (the group
//!                                                      moves with it)
//!   the group's voters differ from the tenant's,
//!   or a joint configuration is open                 → wait
//!   else                                             → write the group a
//!     copy of the tenant's descriptor: the same voters, its learners that
//!     the group holds, home = the voter that leads the group now by the
//!     partition-group rule; once (an existing one wins)
//! ```
//!
//! From then on re-replication, read copies, operator moves and homes
//! (`POST /admin/v1/units/<tenant>:move` / `:home` with `unit`) and the
//! controller's balancer treat the group as a unit of its own, and it is
//! led on its descriptor's home where that node holds a copy of the
//! tenant's unit, a voter or a read copy (a Kafka produce there reads the
//! tenant's catalog from it; SE2188), else on a voter that does
//! (`group_leader`). So a topic's partition replicas spread over any nodes,
//! and its leaders over the tenant's copies, wherever the
//! tenant's unit is moved; Kafka Metadata names each partition's leader as
//! before (SE195, SE228). Groups keep their unit
//! ids, leader epochs, write-once blobs and offsets: nothing moves at
//! adoption, and a group's later moves are ordinary Raft membership
//! changes with a snapshot (the stream log's export of the unit).
//!
//! Turning the switch back to `tenant` writes no new descriptors; groups
//! that have one keep it (every node honours descriptors it finds).
//! A tenant's drop removes every descriptor of the tenant, the groups'
//! with it.

use std::sync::Arc;
use std::time::Duration;

use sprig_catalog::units::{self, UnitDescriptor};
use sprig_meta::MetaStore;

use crate::node_engine;

/// Partition groups placed on their own: `own` or `tenant` (default).
pub const GROUP_PLACEMENT_VAR: &str = "SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT";

/// How often the tenant's leader looks for groups to place.
const EVERY: Duration = Duration::from_secs(5);

/// [`GROUP_PLACEMENT_VAR`]'s value: `own` (also `on`, `true`, any case)
/// places groups on their own; anything else, or nothing, is `tenant`.
pub(crate) fn own_from(v: Option<&str>) -> bool {
    v.is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "own" | "on" | "true"
        )
    })
}

/// Whether partition groups get descriptors of their own on this node
/// ([`GROUP_PLACEMENT_VAR`] `own`, with placement on).
#[must_use]
pub fn own() -> bool {
    node_engine::placement_from_env()
        && own_from(std::env::var(GROUP_PLACEMENT_VAR).ok().as_deref())
}

pub(super) fn start(dc: &Arc<dyn MetaStore>, stop: sprig_common::CancellationToken) {
    if !own() {
        return;
    }
    tracing::info!("partition groups get descriptors of their own (SE1652)");
    let store = Arc::clone(dc);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(EVERY) => {}
            }
            pass(&store).await;
        }
    });
}

/// The descriptor partition group `unit` gets from its tenant's `tenant`,
/// given the group's Raft `voters`, `outgoing` voters (a joint
/// configuration) and `learners`: `None` while the tenant moves or the
/// group's membership isn't the tenant's (it is still following it).
#[must_use]
pub(crate) fn adopt(
    tenant: &UnitDescriptor,
    unit: u64,
    voters: &[u64],
    outgoing: &[u64],
    learners: &[u64],
) -> Option<UnitDescriptor> {
    if tenant.moving.is_some() || !outgoing.is_empty() {
        return None;
    }
    let mut want = tenant.voters.clone();
    want.sort_unstable();
    let mut have = voters.to_vec();
    have.sort_unstable();
    if want != have {
        return None;
    }
    let home = node_engine::preferred_leader(&want, unit)?;
    let mut d = tenant.clone();
    d.unit = unit;
    d.home = home;
    d.moving = None;
    d.last_move = None;
    d.learners.retain(|l| learners.contains(l));
    Some(d)
}

/// Where partition group `d` (with a descriptor of its own) is led, given
/// its tenant's own unit's descriptor `tenant`. A Kafka client produces to
/// a partition's leader, and that gateway reads the tenant's catalog and
/// users from its own replica of the tenant's unit (a node without one
/// can't load them: 39110). So the group is led on its home when that node
/// holds a copy of the tenant's unit (a voter, or a read copy: SE2188),
/// else on one of its voters that does (the partition-group rule over
/// them, in id order), else (none does, or the tenant's descriptor isn't
/// known) on its home. A read copy counts since its catalog loads at once
/// (SE2180, SE2181) and its gateway serves Kafka (SE2187); before those,
/// SE2182 kept groups on the tenant's voters. So leaders spread over the
/// tenant's copies, replicas over any nodes.
#[must_use]
pub(crate) fn group_leader(d: &UnitDescriptor, tenant: Option<&UnitDescriptor>) -> u64 {
    let Some(t) = tenant else {
        return d.home;
    };
    let holds = |n: &u64| t.voters.contains(n) || t.learners.contains(n);
    if holds(&d.home) {
        return d.home;
    }
    let mut able: Vec<u64> = d.voters.iter().copied().filter(|n| holds(n)).collect();
    able.sort_unstable();
    node_engine::preferred_leader(&able, d.unit).unwrap_or(d.home)
}

/// The groups to place now: partition groups held here, following their
/// tenant, whose tenant's own unit this node leads.
fn todo() -> Vec<UnitDescriptor> {
    let (Some(raft), Some(dir)) = (node_engine::engine_raft(), node_engine::unit_directory())
    else {
        return Vec::new();
    };
    if !node_engine::raft_placed() {
        return Vec::new();
    }
    let node = raft.node();
    let mut out = Vec::new();
    for g in node.groups() {
        let Some((tenant, _)) = sprig_streams::seg::group_of_unit(g) else {
            continue;
        };
        if dir.get(g).is_some_and(|d| d.unit == g) {
            continue;
        }
        let own_unit = sprig_engine::Engine::unit_of_tenant(tenant).0;
        let Some(td) = dir.get(own_unit).filter(|d| d.unit == own_unit) else {
            continue;
        };
        if !node.status(own_unit).is_some_and(|s| s.is_leader) {
            continue;
        }
        let Some(st) = node.status(g) else { continue };
        if let Some(d) = adopt(&td, g, &st.voters, &st.voters_outgoing, &st.learners) {
            out.push(d);
        }
    }
    out
}

async fn pass(dc: &Arc<dyn MetaStore>) {
    let todo = tokio::task::spawn_blocking(todo).await.unwrap_or_default();
    for d in todo {
        match units::place_once(dc.as_ref(), &d, &[]).await {
            Ok(stored) => {
                tracing::info!(
                    event = "decision",
                    kind = "unit.group_placed",
                    tenant = stored.tenant,
                    unit = stored.unit,
                    voters = ?stored.voters,
                    home = stored.home,
                    "a partition group is placed on its own"
                );
                if let Some(dir) = node_engine::unit_directory() {
                    dir.put(stored);
                }
            }
            Err(e) => {
                tracing::debug!(unit = d.unit, error = %e, "a partition group's descriptor wasn't written now");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Built from JSON, so fields added to descriptors later (with serde
    /// defaults) need no change here.
    fn tenant(voters: &[u64], home: u64) -> UnitDescriptor {
        serde_json::from_value(serde_json::json!({
            "tenant": 7, "unit": 7, "voters": voters, "home": home, "generation": 3,
        }))
        .unwrap()
    }

    #[test]
    fn the_switch_reads_own_on_and_true() {
        for v in ["own", " OWN ", "on", "true"] {
            assert!(own_from(Some(v)), "{v}");
        }
        for v in ["", "tenant", "off", "false", "yes"] {
            assert!(!own_from(Some(v)), "{v}");
        }
        assert!(!own_from(None));
    }

    /// A group following its tenant gets a copy of the tenant's
    /// descriptor, led where the partition-group rule leads it today.
    #[test]
    fn a_group_on_its_tenants_voters_is_adopted_as_it_runs() {
        let td = tenant(&[3, 1, 2], 1);
        for g in 0..6u32 {
            let unit = sprig_streams::seg::group_unit(7, g);
            let d = adopt(&td, unit, &[1, 2, 3], &[], &[]).unwrap();
            assert_eq!(d.unit, unit);
            assert_eq!(d.tenant, 7);
            assert_eq!(d.voters, vec![3, 1, 2]);
            // (7 mod 3 + g) mod 3 over [1, 2, 3].
            let want = [1u64, 2, 3][usize::try_from((1 + g) % 3).unwrap()];
            assert_eq!(d.home, want, "group {g}");
            assert_eq!(node_engine::preferred_leader(&[1, 2, 3], unit), Some(want));
            assert!(d.moving.is_none() && d.last_move.is_none());
        }
    }

    /// SE1652: a group is led on its home only where that node holds the
    /// tenant's unit (its catalog), else on a voter that does.
    #[test]
    fn a_group_is_led_where_its_tenants_catalog_is() {
        let td = tenant(&[1, 2, 3], 1);
        let unit = sprig_streams::seg::group_unit(7, 0);
        let mut g = adopt(&td, unit, &[1, 2, 3], &[], &[]).unwrap();
        assert_eq!(group_leader(&g, Some(&td)), g.home);
        // Moved to node 4 and homed there: node 4 holds no copy of the
        // tenant, so a voter that does leads ([1, 3] at (7 mod 2 + 0) mod 2).
        g.voters = vec![1, 3, 4];
        g.home = 4;
        assert_eq!(group_leader(&g, Some(&td)), 3);
        // A read copy of the tenant on node 4 counts, as a voter does
        // (SE2188).
        let mut with_copy = td.clone();
        with_copy.learners = vec![4];
        assert_eq!(group_leader(&g, Some(&with_copy)), 4);
        let mut moved = td.clone();
        moved.voters = vec![1, 3, 4];
        assert_eq!(group_leader(&g, Some(&moved)), 4);
        // No voter holds the tenant, or no tenant descriptor: its home.
        g.voters = vec![4, 5, 6];
        assert_eq!(group_leader(&g, Some(&td)), 4);
        assert_eq!(group_leader(&g, None), 4);
    }

    /// Learners: only those the group holds as well.
    #[test]
    fn learners_are_kept_only_where_the_group_has_them() {
        let mut td = tenant(&[1, 2, 3], 1);
        td.learners = vec![4, 5];
        let unit = sprig_streams::seg::group_unit(7, 0);
        let d = adopt(&td, unit, &[1, 2, 3], &[], &[5]).unwrap();
        assert_eq!(d.learners, vec![5]);
    }

    /// No adoption while the tenant moves, in a joint configuration, or
    /// while the group's voters aren't the tenant's yet.
    #[test]
    fn a_group_still_following_its_tenant_waits() {
        let unit = sprig_streams::seg::group_unit(7, 1);
        let mut moving = tenant(&[1, 2, 3], 1);
        moving.moving = Some(
            serde_json::from_value(serde_json::json!({"from": 3, "to": 4, "since_ms": 1})).unwrap(),
        );
        assert!(adopt(&moving, unit, &[1, 2, 3], &[], &[]).is_none());
        let td = tenant(&[1, 2, 3], 1);
        assert!(adopt(&td, unit, &[1, 2, 4], &[], &[]).is_none());
        assert!(adopt(&td, unit, &[1, 2, 3], &[1, 2, 4], &[]).is_none());
        assert!(adopt(&td, unit, &[1, 2], &[], &[]).is_none());
    }
}
