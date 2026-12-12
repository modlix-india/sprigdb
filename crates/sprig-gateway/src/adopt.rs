//! Adoption of tenant units made while units weren't placed per tenant
//! (SE1618). A cluster that ran with `SPRIGDB_ENGINE_PLACEMENT` off has
//! tenant units on its nodes and no unit descriptors for them; once
//! placement is on, such a tenant would answer 39072 (not placed) although
//! its data is right there. The node leading such a unit writes the
//! descriptor that says where its replicas already are: the group's voters
//! and learners as Raft has them now, homed on this node (the leader). Nothing moves.
//!
//! - **Once:** the write is a compare-and-set that stores only while the
//!   unit has no descriptor ([`units::place_once`]), so two leaders one
//!   after the other, a rerun, or a controller placing the same tenant at
//!   once all end with one descriptor, the first one written. It doesn't
//!   depend on which controller leads.
//! - **Which units:** a tenant's own unit (shards and partition groups
//!   follow their tenant's), led here, not in a membership change, whose
//!   tenant's directory entry says `active` (a tenant being created is the
//!   controller's to place, one being deleted must stay gone; the others
//!   wait for `active`).
//! - **Seen:** one decision line per adopted tenant (`kind = "unit.adopt"`)
//!   and the gauge `sprig_node_units_unplaced` (tenant units led here with
//!   no descriptor after the last pass), which goes to 0.

use std::sync::Arc;
use std::time::Duration;

use sprig_catalog::units::{self, UnitDescriptor, UnitDirectory};
use sprig_meta::{Consistency, MetaStore};

use crate::node_engine;

/// The pause between passes.
const PASS_EVERY: Duration = Duration::from_secs(5);

/// Adopts this node's unplaced tenant units until `stop`, once the
/// directory has listed the descriptors.
pub(crate) async fn follow(
    dir: Arc<UnitDirectory>,
    dc: Arc<dyn MetaStore>,
    global: Arc<dyn MetaStore>,
    stop: sprig_common::CancellationToken,
) {
    while !dir.is_ready() {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }
    loop {
        let left = pass(&dir, dc.as_ref(), global.as_ref()).await;
        metrics::gauge!("sprig_node_units_unplaced")
            .set(f64::from(u32::try_from(left).unwrap_or(u32::MAX)));
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(PASS_EVERY) => {}
        }
    }
}

/// What to do about a unit led here that has no descriptor, by its
/// tenant's directory entry (`None`: there is none).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Write the descriptor of where it is.
    Adopt,
    /// Not now, for this reason.
    Wait(&'static str),
}

/// [`Verdict`] for a tenant whose directory entry has `state`.
pub(crate) fn verdict(state: Option<&str>) -> Verdict {
    match state {
        Some("active") => Verdict::Adopt,
        Some("creating") => Verdict::Wait("being created: the controller places it"),
        Some("deleting" | "deleted") | None => Verdict::Wait("deleted"),
        Some(_) => Verdict::Wait("not active"),
    }
}

/// The descriptor of unit `unit` where it is: `status`'s members, homed on
/// `here`.
pub(crate) fn descriptor_here(
    unit: u64,
    here: u64,
    status: &sprig_raft::GroupStatus,
) -> UnitDescriptor {
    let mut voters = status.voters.clone();
    voters.sort_unstable();
    let mut learners = status.learners.clone();
    learners.sort_unstable();
    UnitDescriptor {
        tenant: unit,
        unit,
        voters,
        learners,
        home: here,
        generation: 0,
        moving: None,
        last_move: None,
        ..Default::default()
    }
}

/// One pass; returns how many tenant units led here still have no
/// descriptor.
async fn pass(dir: &UnitDirectory, dc: &dyn MetaStore, global: &dyn MetaStore) -> usize {
    let Some(node) = node_engine::raft_node() else {
        return 0;
    };
    if !node_engine::raft_placed() {
        return 0;
    }
    let here = node.id();
    let mut left = 0;
    for g in node.groups() {
        if g == 0 || g >= sprig_engine::NODE_UNIT.0 || node_engine::tenant_of_unit(g) != g {
            continue;
        }
        if dir.get(g).is_some() {
            continue;
        }
        let Some(st) = node.status(g) else { continue };
        if !st.is_leader || !st.voters_outgoing.is_empty() || st.voters.is_empty() {
            continue;
        }
        left += 1;
        let state = match entry_state(global, g).await {
            Ok(s) => s,
            Err(e) => {
                tracing::debug!(tenant = g, error = %e, "adoption: directory entry unreadable");
                continue;
            }
        };
        if let Verdict::Wait(why) = verdict(state.as_deref()) {
            tracing::debug!(tenant = g, why, "adoption: not adopting the unit now");
            continue;
        }
        let desc = descriptor_here(g, here, &st);
        match units::place_once(dc, &desc, &[]).await {
            Ok(stored) => {
                dir.put(stored.clone());
                left -= 1;
                if stored == desc {
                    tracing::info!(event = "decision", component = "gateway", kind = "unit.adopt",
                        tenant = g, voters = ?stored.voters, learners = ?stored.learners,
                        home = stored.home,
                        "tenant unit adopted: placed where its replicas are, nothing moved");
                }
            }
            Err(e) => {
                tracing::warn!(tenant = g, error = %e, "adoption: descriptor not written; next pass retries");
            }
        }
    }
    left
}

/// The state of `tenant`'s directory entry (`tenants/<id>`), read
/// linearizably; `None` when there is none.
async fn entry_state(global: &dyn MetaStore, tenant: u64) -> sprig_common::Result<Option<String>> {
    let key = global.tier().key(&format!("tenants/{tenant}"))?;
    let Some(kv) = global.get(&key, Consistency::Linearizable).await? else {
        return Ok(None);
    };
    let r = sprig_meta::Record::<crate::inherited::DirEntry>::decode(&kv.value)?;
    Ok(Some(r.body.state))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_active_tenants_are_adopted() {
        assert_eq!(verdict(Some("active")), Verdict::Adopt);
        for s in [
            None,
            Some("creating"),
            Some("deleting"),
            Some("deleted"),
            Some("migrating"),
            Some("fenced"),
        ] {
            assert!(matches!(verdict(s), Verdict::Wait(_)), "{s:?}");
        }
    }

    #[test]
    fn the_descriptor_says_where_the_replicas_are() {
        let st = sprig_raft::GroupStatus {
            voters: vec![3, 1, 2],
            learners: vec![5],
            is_leader: true,
            ..sprig_raft::GroupStatus::default()
        };
        let d = descriptor_here(42, 2, &st);
        assert_eq!((d.tenant, d.unit, d.home, d.generation), (42, 42, 2, 0));
        assert_eq!(d.voters, vec![1, 2, 3]);
        assert_eq!(d.learners, vec![5]);
        assert!(d.moving.is_none() && d.last_move.is_none());
    }
}
