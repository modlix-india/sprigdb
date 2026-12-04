#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::many_single_char_names,
    clippy::needless_raw_string_hashes
)]

use std::time::SystemTime;

use serde_json::Map;
use sprig_common::time::SystemClock;
use sprig_meta::MemStore;

use super::*;
use crate::tree::{Directory, NewTenant, TenantState};

fn dc(s: &str) -> DcId {
    DcId::new(s).unwrap()
}

fn rec(id: &str, tags: Value) -> DcRecord {
    DcRecord {
        dc_id: dc(id),
        kind: "full".into(),
        state: "active".into(),
        dc_epoch: 1,
        tags: match tags {
            Value::Object(m) => m,
            _ => Map::new(),
        },
        global_voter: true,
    }
}

fn set(v: &[&str]) -> BTreeSet<DcId> {
    v.iter().map(|d| dc(d)).collect()
}

fn registry() -> Vec<DcRecord> {
    vec![
        rec("fra1", json!({"jurisdiction": "EU", "country": "DE"})),
        rec("ams1", json!({"jurisdiction": "EU", "country": "NL"})),
        rec("sin1", json!({"jurisdiction": "SG", "zone": "a"})),
        rec("sin2", json!({"jurisdiction": "SG", "zone": "b"})),
        rec("zrh1", json!({"jurisdiction": "CH"})),
    ]
}

fn node(parent: Option<u64>, policy: Option<&str>) -> Node {
    Node {
        parent: parent.map(TenantId),
        policy: policy.map(|p| Policy::parse(p).unwrap()),
    }
}

#[test]
fn a_childs_set_is_within_its_ancestors() {
    let mut nodes = BTreeMap::new();
    nodes.insert(TenantId(1), node(None, Some(r#"jurisdiction = "EU""#)));
    nodes.insert(TenantId(2), node(Some(1), None));
    nodes.insert(TenantId(3), node(Some(2), Some(r#"country = "DE""#)));
    // A child asking for more than its ancestors allow gets the
    // intersection: here nothing.
    nodes.insert(TenantId(4), node(Some(1), Some(r#"jurisdiction = "SG""#)));
    nodes.insert(TenantId(5), node(None, None));
    nodes.insert(TenantId(6), node(Some(5), Some("")));
    let r = resolve_tree(&nodes, &registry());
    assert_eq!(r[&TenantId(1)], Some(set(&["ams1", "fra1"])));
    assert_eq!(r[&TenantId(2)], Some(set(&["ams1", "fra1"])), "inherited");
    assert_eq!(r[&TenantId(3)], Some(set(&["fra1"])));
    assert_eq!(r[&TenantId(4)], Some(BTreeSet::new()));
    assert_eq!(r[&TenantId(5)], None, "no policy anywhere: unrestricted");
    assert_eq!(r[&TenantId(6)], None, "an empty policy adds nothing");
    // Property: every tenant's set is a subset of its parent's.
    for (t, n) in &nodes {
        if let (Some(p), Some(Some(mine))) = (n.parent, r.get(t))
            && let Some(Some(theirs)) = r.get(&p)
        {
            assert!(mine.is_subset(theirs), "{t} widens {p}");
        }
    }
}

#[test]
fn a_cycle_fails_closed() {
    let mut nodes = BTreeMap::new();
    nodes.insert(TenantId(1), node(Some(2), None));
    nodes.insert(TenantId(2), node(Some(1), None));
    let r = resolve_tree(&nodes, &registry());
    // Neither recursion nor an unrestricted answer for a broken tree.
    assert!(
        r.values()
            .all(|v| v.as_ref().is_some_and(BTreeSet::is_empty))
    );
}

fn facts() -> Facts {
    Facts {
        tenant: TenantId(7),
        name: "acme".into(),
        home_dc: dc("sin1"),
        state: "active".into(),
        pinned_dc: None,
        standby_dcs: vec![dc("sin2"), dc("ams1")],
        migration_to: None,
        clusters: vec![ClusterFacts {
            id: ClusterId::new("sin1-c1").unwrap(),
            dcs: set(&["sin1"]),
        }],
        feed_subs: Vec::new(),
    }
}

#[test]
fn a_home_outside_is_blocked_and_the_standby_dropped() {
    let eu = set(&["ams1", "fra1"]);
    // The home can't move between DCs: blocked, and the standby outside
    // still goes.
    let p = plan(&facts(), &eu);
    assert_eq!(p.steps, vec![Step::DropStandby(dc("sin2"))]);
    assert_eq!(p.blocking.len(), 1, "{p:?}");
    assert!(p.blocking[0].contains("home DC sin1 is outside"), "{p:?}");
    // Pinned outside: blocked, with how to unblock.
    let mut f = facts();
    f.pinned_dc = Some(dc("sin1"));
    let p = plan(&f, &eu);
    assert!(p.blocking[0].contains("unpin"));
    // The home inside: only the standby outside goes.
    let p = plan(&facts(), &set(&["sin1", "ams1"]));
    assert_eq!(p.steps, vec![Step::DropStandby(dc("sin2"))]);
    assert!(p.blocking.is_empty());
}

#[test]
fn clusters_with_copies_outside_and_moves_in_flight_are_planned() {
    let mut f = facts();
    f.home_dc = dc("fra1");
    f.standby_dcs = vec![dc("ams1")];
    f.clusters = vec![ClusterFacts {
        id: ClusterId::new("fra1-c1").unwrap(),
        dcs: set(&["fra1", "sin1"]),
    }];
    f.migration_to = Some(dc("sin2"));
    let p = plan(&f, &set(&["ams1", "fra1"]));
    assert_eq!(
        p.steps,
        vec![
            Step::StopMove(dc("sin2")),
            Step::MoveOffCluster {
                cluster: ClusterId::new("fra1-c1").unwrap(),
                outside: set(&["sin1"]),
            },
        ]
    );
    // Compliant: nothing to do.
    f.clusters[0].dcs = set(&["fra1"]);
    f.migration_to = None;
    assert_eq!(plan(&f, &set(&["ams1", "fra1"])), Plan::default());
}

#[test]
fn a_missing_or_broken_block_fails_closed() {
    let mut raw = Map::new();
    assert_eq!(home::allowed_dcs(&raw), None);
    raw.insert("residency".into(), json!({"policy": "x"}));
    assert_eq!(home::allowed_dcs(&raw), Some(BTreeSet::new()));
    raw.insert(
        "residency".into(),
        json!({"allowed_dcs": ["fra1", "BAD DC"]}),
    );
    assert_eq!(home::allowed_dcs(&raw), Some(set(&["fra1"])));
    raw.insert("residency".into(), json!(42));
    assert_eq!(home::allowed_dcs(&raw), Some(BTreeSet::new()));
    let b = ResidencyBlock::of(&raw).unwrap();
    assert_eq!(b.state, "violated");
    assert!(b.allowed().is_empty());
}

async fn put(store: &dyn MetaStore, key: sprig_meta::Key, value: Vec<u8>) {
    store
        .txn(Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key,
                value,
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await
        .unwrap();
}

struct World {
    mem: Arc<dyn MetaStore>,
    global: Arc<dyn MetaStore>,
    acme: TenantId,
    child: TenantId,
}

/// Five DCs (EU: fra1, ams1; SG: sin1 zone a, sin2 zone b; CH: zrh1);
/// `acme` homed in sin1 with a standby in sin2, and its child `acme-eu`
/// homed in fra1.
async fn world() -> World {
    let mem: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Dc(dc("sin1"))));
    let global = TierView::over(&mem, Tier::Global);
    for r in registry() {
        put(
            &*global,
            sprig_meta::dclease::dc_key(&r.dc_id).unwrap(),
            Record::new(r.clone()).encode().unwrap(),
        )
        .await;
    }
    let dir = Directory::new(Arc::clone(&global));
    let mk = |name: &str, parent: Option<TenantId>, home: &str| NewTenant {
        name: name.into(),
        parent,
        home_dc: dc(home),
        placement_hint: None,
    };
    let acme = dir
        .create(&mk("acme", None, "sin1"), 64, SystemTime::now())
        .await
        .unwrap()
        .body()
        .tenant_id;
    let activate = |t: TenantId| {
        let dir = dir.clone();
        async move {
            dir.update(t, |b| {
                b.state = TenantState::Active;
                Ok(true)
            })
            .await
            .unwrap();
        }
    };
    activate(acme).await;
    let child = dir
        .create(&mk("acme-eu", Some(acme), "fra1"), 64, SystemTime::now())
        .await
        .unwrap()
        .body()
        .tenant_id;
    activate(child).await;
    home::update_home(&*global, acme, |e| {
        e.raw.insert("standby_dcs".into(), json!(["sin2"]));
        Ok(true)
    })
    .await
    .unwrap();
    // acme's map in sin1, its standby map in sin2.
    for (d, role) in [("sin1", MapRole::Home), ("sin2", MapRole::Standby)] {
        let tier = TierView::over(&mem, Tier::Dc(dc(d)));
        let mut m = ShardMap::catalog(acme, ClusterId::new(format!("{d}-c1")).unwrap(), 1);
        m.role = role;
        put(
            &*tier,
            ShardMap::catalog_key(tier.tier(), acme).unwrap(),
            Record::new(m).encode().unwrap(),
        )
        .await;
    }
    World {
        mem,
        global,
        acme,
        child,
    }
}

fn residency(w: &World, here: &str) -> Residency {
    Residency::single_etcd(dc(here), &w.mem, Arc::new(SystemClock))
}

#[tokio::test]
async fn set_policy_dry_run_then_apply() {
    let w = world().await;
    let r = residency(&w, "sin1");
    // Bad policy: 39506.
    let e = r
        .set(
            "acme",
            &ResidencyRequest {
                policy: Some("jurisdiction = EU".into()),
                ..ResidencyRequest::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::ResidencyInvalid));
    // No DC: 39507.
    let e = r
        .set(
            "acme",
            &ResidencyRequest {
                policy: Some(r#"jurisdiction = "US""#.into()),
                ..ResidencyRequest::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::ResidencyUnsatisfiable));
    // Dry run: the plan, nothing written.
    let eu = ResidencyRequest {
        policy: Some(r#"jurisdiction = "EU""#.into()),
        ..ResidencyRequest::default()
    };
    let v = r.set("acme", &eu).await.unwrap();
    assert!(!v.applied);
    assert_eq!(v.allowed_dcs, Some(vec![dc("ams1"), dc("fra1")]));
    let acme_plan = &v.plans.iter().find(|p| p.tenant == "acme").unwrap().plan;
    // The home (sin1) is outside, and homes don't move between DCs.
    assert!(
        acme_plan
            .iter()
            .any(|l| l.starts_with("blocked:") && l.contains("home DC sin1 is outside")),
        "{acme_plan:?}"
    );
    assert!(
        acme_plan
            .iter()
            .any(|l| l.contains("drop the standby in sin2"))
    );
    let child_plan = v.plans.iter().find(|p| p.tenant == "acme-eu").unwrap();
    assert!(
        child_plan.plan.is_empty(),
        "fra1 is allowed: {child_plan:?}"
    );
    assert_eq!(r.show("acme").await.unwrap().state, "none");
    // Applying it is refused: no way to comply (39507).
    let e = r
        .set(
            "acme",
            &ResidencyRequest {
                apply: true,
                ..eu.clone()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::ResidencyUnsatisfiable));
    // A policy that keeps the home applies, and the SG standby stays.
    let wide = r#"jurisdiction in ("EU", "SG")"#;
    let v = r
        .set(
            "acme",
            &ResidencyRequest {
                policy: Some(wide.into()),
                apply: true,
                ..ResidencyRequest::default()
            },
        )
        .await
        .unwrap();
    assert!(v.applied);
    assert_eq!(v.state, "compliant");
    let s = r.show("acme").await.unwrap();
    assert_eq!(s.policy, wide);
    assert_eq!(s.state, "compliant");
    // The child got the inherited set.
    let s = r.show("acme-eu").await.unwrap();
    assert_eq!(
        s.allowed_dcs,
        Some(vec![dc("ams1"), dc("fra1"), dc("sin1"), dc("sin2")])
    );
    assert_eq!(s.policy, "");
    // The child can't ask for Switzerland (only the intersection: none).
    let e = r
        .set(
            "acme-eu",
            &ResidencyRequest {
                policy: Some(r#"jurisdiction = "CH""#.into()),
                apply: true,
                ..ResidencyRequest::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::ResidencyUnsatisfiable));
    assert!(e.message.contains("ancestor acme"), "{}", e.message);
    // Narrowing within the parent works.
    let v = r
        .set(
            "acme-eu",
            &ResidencyRequest {
                policy: Some(r#"country = "DE""#.into()),
                deny_remote_access: Some(true),
                apply: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(v.allowed_dcs, Some(vec![dc("fra1")]));
    assert_eq!(v.state, "compliant");
    let e = home::read_home(&*w.global, w.child).await.unwrap().unwrap();
    assert!(e.residency_allows(&dc("fra1")) && !e.residency_allows(&dc("ams1")));
    assert!(ResidencyBlock::of(&e.raw).unwrap().deny_remote_access);
}

#[tokio::test]
async fn the_loop_drops_the_standby_and_reports_what_is_left() {
    let w = world().await;
    let r = residency(&w, "sin1");
    // sin1 and the EU: acme's home stays, its standby in sin2 goes.
    let policy = r#"zone = "a" or jurisdiction = "EU""#;
    r.set(
        "acme",
        &ResidencyRequest {
            policy: Some(policy.into()),
            apply: true,
            ..ResidencyRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(r.reconcile_tenant(w.acme).await.unwrap(), Outcome::Done);
    let e = home::read_home(&*w.global, w.acme).await.unwrap().unwrap();
    assert!(standby_dcs(&e.raw).is_empty(), "sin2 dropped");
    let sin2 = TierView::over(&w.mem, Tier::Dc(dc("sin2")));
    let maps = sin2
        .list(
            &sin2.tier().key(&format!("shardmaps/{}/", w.acme)).unwrap(),
            ListOpts::default(),
        )
        .await
        .unwrap();
    assert!(maps.kvs.is_empty(), "the standby map in sin2 is gone");
    let b = ResidencyBlock::of(&e.raw).unwrap();
    assert_eq!(b.state, "compliant", "{b:?}");
    // sin1 re-tagged out of the set: the home can't move between DCs, so
    // the tenant is violated, with why.
    let retag = |zone: &str, epoch: u64| {
        let mut sin1 = rec("sin1", json!({"jurisdiction": "SG", "zone": zone}));
        sin1.dc_epoch = epoch;
        sin1
    };
    put(
        &*w.global,
        sprig_meta::dclease::dc_key(&dc("sin1")).unwrap(),
        Record::new(retag("c", 2)).encode().unwrap(),
    )
    .await;
    let r = residency(&w, "sin1");
    assert_eq!(
        r.reconcile_tenant(w.acme).await.unwrap(),
        Outcome::RequeueAfter(RECHECK)
    );
    let e = home::read_home(&*w.global, w.acme).await.unwrap().unwrap();
    let b = ResidencyBlock::of(&e.raw).unwrap();
    assert_eq!(b.state, "violated");
    assert!(
        b.pending
            .iter()
            .any(|p| p.contains("home DC sin1 is outside")),
        "{b:?}"
    );
    // Tagged back: compliant where it is.
    put(
        &*w.global,
        sprig_meta::dclease::dc_key(&dc("sin1")).unwrap(),
        Record::new(retag("a", 3)).encode().unwrap(),
    )
    .await;
    let r = residency(&w, "sin1");
    assert_eq!(r.reconcile_tenant(w.acme).await.unwrap(), Outcome::Done);
    let e = home::read_home(&*w.global, w.acme).await.unwrap().unwrap();
    let b = ResidencyBlock::of(&e.raw).unwrap();
    assert_eq!(b.state, "compliant");
    assert_eq!(b.allowed(), set(&["ams1", "fra1", "sin1"]));
    // Removing the policy removes the child's inherited block.
    r.set(
        "acme",
        &ResidencyRequest {
            policy: Some(String::new()),
            apply: true,
            ..ResidencyRequest::default()
        },
    )
    .await
    .unwrap();
    let e = home::read_home(&*w.global, w.child).await.unwrap().unwrap();
    assert_eq!(e.allowed_dcs(), None);
}

#[test]
fn a_child_is_created_only_inside_its_parents_set() {
    let mut raw = Map::new();
    assert!(child_block("acme", &raw, &dc("sin1"), 1).unwrap().is_none());
    raw.insert(
        "residency".into(),
        json!({"policy": "x", "allowed_dcs": ["fra1", "ams1"]}),
    );
    let b = child_block("acme", &raw, &dc("fra1"), 1).unwrap().unwrap();
    assert!(b.policy.is_empty());
    assert_eq!(b.allowed(), set(&["ams1", "fra1"]));
    let e = child_block("acme", &raw, &dc("sin1"), 1).unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::ResidencyUnsatisfiable));
}

/// The commit points refuse a target outside the residency read in the
/// same transaction: a policy written after the decision (or the move's
/// start) still stops the home change.
#[tokio::test]
async fn commit_points_refuse_a_disallowed_target() {
    let w = world().await;
    // An operator restricts acme to the EU.
    home::update_home(&*w.global, w.acme, |x| {
        x.raw.insert(
            "residency".into(),
            json!({"policy": "jurisdiction = \"EU\"", "allowed_dcs": ["ams1", "fra1"]}),
        );
        Ok(true)
    })
    .await
    .unwrap();
    // A DC move: the directory says migrating to sin2 (started before the
    // policy); its commit is rejected.
    home::update_home(&*w.global, w.acme, |x| {
        x.raw.insert("state".into(), json!("migrating"));
        x.raw.insert("migration".into(), json!({"to": "sin2"}));
        Ok(true)
    })
    .await
    .unwrap();
    let c = home::commit(
        &w.mem,
        &home::HomeChange {
            tenant: w.acme,
            from: dc("sin1"),
            to: dc("sin2"),
            cluster: ClusterId::new("sin2-c1").unwrap(),
            holder: "job#1".into(),
            now_ms: 1,
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(&c, home::HomeCommit::Rejected(why) if why.contains("residency")),
        "{c:?}"
    );
}

/// The change feed: a subscription can't be registered in a DC tier the
/// tenant's residency excludes, and the loop pauses one made before the
/// policy.
#[tokio::test]
async fn feed_subscriptions_stay_inside_the_residency() {
    use sprig_feed::subs::{Subscription, Subscriptions};
    let w = world().await;
    let sub = |name: &str| Subscription {
        tenant: w.acme,
        name: name.into(),
        kind: "logic".into(),
        ordering: "merged".into(),
        owner_ref: None,
        state: "active".into(),
        created_at_ms: 1,
    };
    let sin2 = Subscriptions::new(TierView::over(&w.mem, Tier::Dc(dc("sin2"))));
    let ams1 = Subscriptions::new(TierView::over(&w.mem, Tier::Dc(dc("ams1"))));
    // Before any policy: anywhere.
    ams1.register(&sub("logic:b1")).await.unwrap();
    sin2.register(&sub("logic:b2")).await.unwrap();
    let r = residency(&w, "sin1");
    r.set(
        "acme",
        &ResidencyRequest {
            // SG and Germany: the child homed in fra1 stays inside; ams1 is out.
            policy: Some(r#"jurisdiction = "SG" or country = "DE""#.into()),
            apply: true,
            ..ResidencyRequest::default()
        },
    )
    .await
    .unwrap();
    let e = ams1.register(&sub("logic:b3")).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::ResidencyUnsatisfiable));
    sin2.register(&sub("logic:b4")).await.unwrap();
    // The loop pauses ams1's old one; sin2's stay active.
    assert_eq!(r.reconcile_tenant(w.acme).await.unwrap(), Outcome::Done);
    assert_eq!(ams1.get(w.acme, "logic:b1").await.unwrap().state, "paused");
    assert_eq!(sin2.get(w.acme, "logic:b2").await.unwrap().state, "active");
    let b = ResidencyBlock::of(
        &home::read_home(&*w.global, w.acme)
            .await
            .unwrap()
            .unwrap()
            .raw,
    )
    .unwrap();
    assert_eq!(b.state, "compliant", "{b:?}");
}

/// After a data centre's tags change, the loop recomputes every tenant
/// homed there whose set depends on them: a parent with its own policy, a
/// child with its own, and a grandchild that only inherits. A snapshot the
/// loop read just before the change must not answer for any of them.
#[tokio::test]
async fn a_dc_retag_recomputes_every_tenant_of_the_tree() {
    let w = world().await;
    let dir = Directory::new(Arc::clone(&w.global));
    let mut ids = Vec::new();
    let mut parent = None;
    for name in ["rp", "rpc", "rpcg"] {
        let t = dir
            .create(
                &NewTenant {
                    name: name.into(),
                    parent,
                    home_dc: dc("fra1"),
                    placement_hint: None,
                },
                64,
                SystemTime::now(),
            )
            .await
            .unwrap()
            .body()
            .tenant_id;
        dir.update(t, |b| {
            b.state = TenantState::Active;
            Ok(true)
        })
        .await
        .unwrap();
        ids.push(t);
        parent = Some(t);
    }
    let lp = ResidencyLoop(Arc::new(residency(&w, "fra1")));
    let eu = |apply| ResidencyRequest {
        policy: Some(r#"jurisdiction = "EU""#.into()),
        apply,
        ..ResidencyRequest::default()
    };
    lp.0.set("rp", &eu(true)).await.unwrap();
    lp.0.set("rpc", &eu(true)).await.unwrap();
    // The loop has seen all three (compliant in fra1); its snapshot is warm.
    for t in &ids {
        assert_eq!(lp.0.reconcile_tenant(*t).await.unwrap(), Outcome::Done);
    }
    // fra1 leaves the EU.
    let mut fra1 = rec("fra1", json!({"jurisdiction": "US", "country": "US"}));
    fra1.dc_epoch = 2;
    let key = sprig_meta::dclease::dc_key(&dc("fra1")).unwrap();
    put(&*w.global, key.clone(), Record::new(fra1).encode().unwrap()).await;
    let ev = crate::runtime::MetaEvent {
        source: crate::runtime::Source::Global,
        key,
        kv: None,
        mod_revision: 0,
    };
    let keys: BTreeSet<TenantId> = lp.keys_for(&ev).into_iter().collect();
    assert_eq!(keys, ids.iter().copied().collect::<BTreeSet<_>>());
    for t in &keys {
        lp.0.reconcile_tenant(*t).await.unwrap();
    }
    for (t, name) in ids.iter().zip(["rp", "rpc", "rpcg"]) {
        let e = home::read_home(&*w.global, *t).await.unwrap().unwrap();
        let b = ResidencyBlock::of(&e.raw).unwrap();
        assert_eq!(b.allowed(), set(&["ams1"]), "{name}: {b:?}");
        assert_ne!(b.state, "compliant", "{name}: homed outside its set now");
    }
}
