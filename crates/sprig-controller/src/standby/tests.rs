#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::Arc;

use sprig_catalog::units::{self, GlobalNode, ReplicaDc, StandbyChange, UnitDescriptor};
use sprig_common::ids::DcId;
use sprig_meta::bootstrap::DcRecord;
use sprig_meta::{MemStore, MetaStore, Op, Record, Tier, Txn};

use super::*;

fn dc(name: &str) -> DcId {
    DcId::new(name).unwrap()
}

async fn put_dc(global: &dyn MetaStore, name: &str, kind: &str) {
    let rec = DcRecord {
        dc_id: dc(name),
        kind: kind.into(),
        state: "active".into(),
        dc_epoch: 1,
        tags: serde_json::Map::new(),
        global_voter: true,
    };
    global
        .txn(Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key: Tier::Global.key(&format!("dcs/{name}")).unwrap(),
                value: Record::new(rec).encode().unwrap(),
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await
        .unwrap();
}

async fn node(global: &dyn MetaStore, id: u64, at: &str, state: &str) {
    units::mirror_global_node(
        global,
        &GlobalNode {
            id,
            dc: at.into(),
            gateway_id: format!("gw{id}"),
            state: state.into(),
            ..GlobalNode::default()
        },
    )
    .await
    .unwrap();
}

/// DC a (home: nodes 1-3), DC b (nodes 11, 12 active, 13 dead), DC c
/// (node 21), witness w; units of tenants `tenants` (own unit and one
/// shard unit each) homed in a.
async fn installation(tenants: &[u64]) -> (Arc<dyn MetaStore>, Arc<dyn MetaStore>) {
    let store = MemStore::new(Tier::Dc(dc("dc-a")));
    let home: Arc<dyn MetaStore> = Arc::new(store.clone());
    let global: Arc<dyn MetaStore> = Arc::new(store.with_tier(Tier::Global));
    for (name, kind) in [
        ("dc-a", "full"),
        ("dc-b", "full"),
        ("dc-c", "full"),
        ("dc-w", "witness"),
    ] {
        put_dc(global.as_ref(), name, kind).await;
    }
    for id in 1..=3 {
        node(global.as_ref(), id, "dc-a", "active").await;
    }
    node(global.as_ref(), 11, "dc-b", "active").await;
    node(global.as_ref(), 12, "dc-b", "active").await;
    node(global.as_ref(), 13, "dc-b", "dead").await;
    node(global.as_ref(), 21, "dc-c", "active").await;
    sprig_catalog::cluster_version::finalize(home.as_ref(), env!("CARGO_PKG_VERSION"), "test")
        .await
        .unwrap();
    for t in tenants {
        for u in [*t, *t * 10] {
            let d = UnitDescriptor {
                tenant: *t,
                unit: u,
                voters: vec![1, 2, 3],
                home: 1,
                ..UnitDescriptor::default()
            };
            units::place_once(home.as_ref(), &d, &[]).await.unwrap();
        }
    }
    (home, global)
}

async fn standbys(home: &dyn MetaStore, tenant: u64, unit: u64) -> Vec<ReplicaDc> {
    units::read_unit(home, tenant, unit)
        .await
        .unwrap()
        .unwrap()
        .standby
}

/// SE2102: the ring after the home DC, or the listed DCs in order; the
/// home DC is never one.
#[test]
fn the_standby_dcs_are_the_listed_ones_or_the_ring_after_home() {
    let dcs: Vec<String> = ["dc-a", "dc-b", "dc-c"].map(String::from).to_vec();
    assert_eq!(wanted_dcs("dc-b", &dcs, ""), ["dc-c", "dc-a"]);
    assert_eq!(wanted_dcs("dc-c", &dcs, ""), ["dc-a", "dc-b"]);
    assert_eq!(
        wanted_dcs("dc-a", &dcs, " dc-c, dc-a ,dc-c,dc-b"),
        ["dc-c", "dc-b"]
    );
}

/// Every unit of every tenant homed here (its own unit and its shard units)
/// gets exactly one standby in the next DC, on a live node of it, spread by
/// load; each standby DC holds the descriptor's copy, written after the
/// home copy; a second pass changes nothing.
#[tokio::test]
async fn every_unit_homed_here_gets_one_standby_in_the_paired_dc() {
    let (home, global) = installation(&[61_001, 61_002]).await;
    let l = StandbyLoop::new(None, None);
    let done = l.pass(&home, &global).await.unwrap();
    assert_eq!(done.len(), 4, "{done:?}");
    assert!(done.iter().all(|(_, r)| *r == "ok"), "{done:?}");
    let mut per_node: BTreeMap<u64, usize> = BTreeMap::new();
    for t in [61_001u64, 61_002] {
        for u in [t, t * 10] {
            let s = standbys(home.as_ref(), t, u).await;
            assert_eq!(s.len(), 1, "unit {u}: {s:?}");
            assert_eq!(s[0].dc, "dc-b");
            assert!([11, 12].contains(&s[0].node), "never the dead 13: {s:?}");
            *per_node.entry(s[0].node).or_default() += 1;
            let b = sprig_meta::TierView::over(&home, Tier::Dc(dc("dc-b")));
            let copy = units::read_standby_copy(b.as_ref(), t, u)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(copy.standby, s, "dc-b's copy");
        }
    }
    assert_eq!(
        per_node.values().copied().collect::<Vec<_>>(),
        [2, 2],
        "spread"
    );
    assert!(l.pass(&home, &global).await.unwrap().is_empty());
}

/// Residency wins: a tenant whose residency allows only its home DC gets
/// no standby and a `StandbyNotAllowed` decision; one allowing only dc-c gets
/// its standby there, not in the ring's dc-b.
#[tokio::test]
async fn residency_decides_where_a_standby_may_go() {
    let (home, global) = installation(&[61_003, 61_004]).await;
    sprig_shard::residency::remember(61_003, Some(BTreeSet::from(["dc-a".to_owned()])));
    sprig_shard::residency::remember(
        61_004,
        Some(BTreeSet::from(["dc-a".to_owned(), "dc-c".to_owned()])),
    );
    let l = StandbyLoop::new(None, None);
    l.pass(&home, &global).await.unwrap();
    assert!(standbys(home.as_ref(), 61_003, 61_003).await.is_empty());
    assert!(standbys(home.as_ref(), 61_003, 610_030).await.is_empty());
    let s = standbys(home.as_ref(), 61_004, 61_004).await;
    assert_eq!(
        s,
        vec![ReplicaDc {
            node: 21,
            dc: "dc-c".into()
        }]
    );
}

/// A standby whose node died is replaced, but not within the cooldown of
/// its last change; a dropped standby DC's copy goes.
#[tokio::test]
async fn a_dead_standby_node_is_replaced_after_the_cooldown() {
    let (home, global) = installation(&[61_005]).await;
    let l = StandbyLoop::new(None, None);
    l.pass(&home, &global).await.unwrap();
    let first = standbys(home.as_ref(), 61_005, 61_005).await[0].node;
    node(global.as_ref(), first, "dc-b", "dead").await;
    // Cooling: nothing replaced yet.
    assert!(
        l.pass(&home, &global)
            .await
            .unwrap()
            .iter()
            .all(|(c, _)| c.unit().1 != 61_005),
    );
    l.changed.lock().unwrap().clear();
    let done = l.pass(&home, &global).await.unwrap();
    assert!(
        done.iter().any(|(c, r)| matches!(c, StandbyChange::Place { unit: 61_005, from: Some(f), .. } if *f == first)
            && *r == "ok"),
        "{done:?}"
    );
    let now = standbys(home.as_ref(), 61_005, 61_005).await;
    assert_eq!(now.len(), 1);
    assert_ne!(now[0].node, first);
}

/// SE2100's rule: before the cluster version reaches this build, the loop
/// writes nothing (an older node would drop the field on a rewrite).
#[tokio::test]
async fn nothing_is_written_before_the_cluster_version_allows_it() {
    let store = MemStore::new(Tier::Dc(dc("dc-a")));
    let home: Arc<dyn MetaStore> = Arc::new(store.clone());
    let global: Arc<dyn MetaStore> = Arc::new(store.with_tier(Tier::Global));
    put_dc(global.as_ref(), "dc-a", "full").await;
    put_dc(global.as_ref(), "dc-b", "full").await;
    node(global.as_ref(), 11, "dc-b", "active").await;
    let d = UnitDescriptor {
        tenant: 61_009,
        unit: 61_009,
        voters: vec![1, 2, 3],
        home: 1,
        ..UnitDescriptor::default()
    };
    units::place_once(home.as_ref(), &d, &[]).await.unwrap();
    let l = StandbyLoop::new(None, None);
    assert!(l.pass(&home, &global).await.unwrap().is_empty());
    assert!(standbys(home.as_ref(), 61_009, 61_009).await.is_empty());
    sprig_catalog::cluster_version::finalize(home.as_ref(), env!("CARGO_PKG_VERSION"), "test")
        .await
        .unwrap();
    assert_eq!(l.pass(&home, &global).await.unwrap().len(), 1);
}
