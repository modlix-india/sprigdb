use std::sync::Arc;

use sprig_catalog::standby_lag::UnitLag;
use sprig_catalog::units::{self, ReplicaDc};
use sprig_meta::{MemStore, Tier};

use super::*;

fn copy(tenant: u64, unit: u64, node: u64) -> UnitDescriptor {
    UnitDescriptor {
        tenant,
        unit,
        voters: vec![1, 2, 3],
        home: 1,
        generation: 1,
        standby: vec![ReplicaDc {
            node,
            dc: "dc-b".into(),
        }],
        ..UnitDescriptor::default()
    }
}

/// The true lag of a standby whose anchor follows time 100 ms behind,
/// stands still from `stop` (its home gone), and follows again from
/// `resume`.
fn true_lag(t: u64, stop: u64, resume: u64) -> u64 {
    if t < stop || t >= resume {
        100
    } else {
        t - (stop - 100)
    }
}

/// SE2103 done-when 3: with the node publishing every second and the
/// loop passing every second at any phase against it, a tenant flips over
/// its RPO no earlier than one period before and no later than one period
/// after its true lag crosses it, and back within two periods (the node's
/// next record, then the next pass) of falling under it.
#[test]
fn tenants_flip_over_their_rpo_within_one_period_of_crossing_it() {
    let (stop, resume) = (5_000u64, 15_000u64);
    let copies = vec![copy(7, 70, 4), copy(8, 80, 4)];
    // Tenant 7: the DC's 5 s; tenant 8: a 2 s override.
    let rpo = |t: u64| Duration::from_secs(if t == 8 { 2 } else { 5 });
    for node_phase in [0u64, 37, 500, 999] {
        for pass_phase in (0..10).map(|i| i * 100 + 13) {
            let mut flips: BTreeMap<u64, (Option<u64>, Option<u64>)> = BTreeMap::new();
            let mut was: BTreeMap<u64, bool> = BTreeMap::new();
            let mut pass = pass_phase;
            while pass < 25_000 {
                // The node's latest record published before this pass.
                let published = (pass > node_phase)
                    .then(|| node_phase + (pass - node_phase - 1) / 1_000 * 1_000);
                let mut records = BTreeMap::new();
                if let Some(p) = published {
                    let lag = true_lag(p, stop, resume);
                    records.insert(
                        4,
                        NodeLags {
                            at_ms: p,
                            units: vec![
                                UnitLag {
                                    tenant: 7,
                                    unit: 70,
                                    lag_ms: Some(lag),
                                },
                                UnitLag {
                                    tenant: 8,
                                    unit: 80,
                                    lag_ms: Some(lag),
                                },
                            ],
                        },
                    );
                }
                let r = evaluate(&copies, "dc-b", &records, pass, &rpo);
                for (t, tl) in &r.tenants {
                    let w = was.insert(*t, tl.over).unwrap_or(true);
                    let f = flips.entry(*t).or_default();
                    if tl.over && !w && f.0.is_none() {
                        f.0 = Some(pass);
                    }
                    if !tl.over && w && f.0.is_some() && f.1.is_none() {
                        f.1 = Some(pass);
                    }
                }
                pass += 1_000;
            }
            for t in [7u64, 8] {
                let r = u64::try_from(rpo(t).as_millis()).unwrap();
                // The true lag exceeds the RPO just after this.
                let crossing = stop - 100 + r;
                let (over, back) = flips[&t];
                let over = over.unwrap_or_else(|| {
                    panic!("tenant {t} never went over (phases {node_phase}/{pass_phase})")
                });
                assert!(
                    over + 1_000 >= crossing && over <= crossing + 1_000,
                    "tenant {t}: over at {over} ms, true crossing {crossing} ms (phases {node_phase}/{pass_phase})"
                );
                let back = back.unwrap_or_else(|| panic!("tenant {t} never came back"));
                assert!(
                    back >= resume && back <= resume + 2_000,
                    "tenant {t}: back at {back} ms, lag fell at {resume} ms (phases {node_phase}/{pass_phase})"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_pass_reads_the_copies_and_records_of_this_dc() {
    let b: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Dc(DcId::new("dc-b").unwrap())));
    for d in [copy(7, 70, 4), copy(7, 71, 4), copy(8, 80, 5)] {
        units::put_standby_copy(b.as_ref(), &d).await.unwrap();
    }
    let now = 1_000_000u64;
    standby_lag::publish(
        b.as_ref(),
        4,
        &NodeLags {
            at_ms: now - 300,
            units: vec![
                UnitLag {
                    tenant: 7,
                    unit: 70,
                    lag_ms: Some(200),
                },
                UnitLag {
                    tenant: 7,
                    unit: 71,
                    lag_ms: Some(50),
                },
            ],
        },
    )
    .await
    .unwrap();
    let l = StandbyLagLoop::new(None, None);
    let r = l.pass(b.as_ref(), now).await.unwrap();
    // Tenant 7: its worst unit, 200 ms published, 500 ms with the record's
    // age; within the default 5 s.
    let t7 = &r.tenants[&7];
    assert_eq!(t7.published, Some(Duration::from_millis(200)));
    assert_eq!(t7.lag, Some(Duration::from_millis(500)));
    assert!(!t7.over);
    // Tenant 8: its standby (n5) reports nothing: unbounded, over.
    let t8 = &r.tenants[&8];
    assert_eq!((t8.lag, t8.over, t8.unbounded_units), (None, true, 1));
    assert_eq!(
        (r.max_published(), r.over(), r.unbounded_units()),
        (Some(Duration::from_millis(200)), 1, 1)
    );
    assert_eq!(l.report(), r);
    // A split's new unit of tenant 7 whose standby hasn't caught up once.
    units::put_standby_copy(b.as_ref(), &copy(7, 72, 4))
        .await
        .unwrap();
    standby_lag::publish(
        b.as_ref(),
        4,
        &NodeLags {
            at_ms: now,
            units: vec![
                UnitLag {
                    tenant: 7,
                    unit: 70,
                    lag_ms: Some(200),
                },
                UnitLag {
                    tenant: 7,
                    unit: 71,
                    lag_ms: Some(50),
                },
                UnitLag {
                    tenant: 7,
                    unit: 72,
                    lag_ms: None,
                },
            ],
        },
    )
    .await
    .unwrap();
    let r = l.pass(b.as_ref(), now + 100).await.unwrap();
    assert_eq!(
        (r.tenants[&7].over, r.tenants[&7].unbounded_units),
        (true, 1)
    );
    // n4 stops publishing: past STALE_AFTER every unit is unbounded.
    let r = l.pass(b.as_ref(), now + 100 + 3_100).await.unwrap();
    assert_eq!((r.over(), r.unbounded_units()), (2, 4));
    assert_eq!(r.max_published(), None);
}
