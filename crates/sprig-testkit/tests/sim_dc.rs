//! Engine units across simulated data centres (`sim::dc`, seam D5):
//! what holds across DCs today, before DC failover exists.
//!
//! - `dc_learners`: voters in DC a, learners in DC b, a witness DC w; DC
//!   cuts (both ways and one way), whole-DC freezes and kills, WAN delay.
//!   Every acknowledged write reaches every replica, learners included;
//!   replicas converge; reads on learners see consistent cuts; a DC's
//!   controller grants permits only while its DC lease exists, a thaw
//!   included (confirmed grants, SE2104; stored regressions 8200507 and
//!   22200086 failed on the code before it); every DC takes its lease back
//!   once it returns.
//! - `dc_fence`, `dc_fence_counting`: the DC fence at the unit (SE2104):
//!   permits at every engine node; no commit acknowledged by a DC whose lease
//!   is gone, but the measured residual window of a node frozen with its DC
//!   (none with counting clocks).
//! - `dc_spread_voters`: one voter in each of three DCs (n3-m19's shape)
//!   under the same faults.
//! - `dc_wan_delay_reaches_learners`: a commit reaches a learner in the
//!   other DC no sooner than the WAN's one-way delay.
//!
//! 200 seeds per change, 2,000 to land (`SPRIG_SIM_SEEDS`); n3-m18's gate
//! runs 10,000.

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_engine::Engine;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::txn::TxnOptions;
use sprig_testkit::sim::dc::{DcRunStats, DcSim, DcSimConfig, Site};
use sprig_testkit::sim::{FaultPlan, Sim};

fn suite(name: &str, cfg: DcSimConfig, seeds: u64) {
    let totals = Arc::new(Mutex::new((0u64, DcRunStats::default())));
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new(name)
        .seeds(seeds)
        .max_time(Duration::from_secs(900))
        .run_with_faults(
            move |rng| DcSim::plan(rng, &plan_cfg),
            move |world, plan| {
                let cfg = cfg.clone();
                let t = Arc::clone(&t);
                async move {
                    let d = DcSim::start(&world, cfg).await;
                    d.run(&plan).await;
                    let s = d.check().await?;
                    world.record(format!("stats {s:?}"));
                    if std::env::var_os("SPRIG_DC_OVERRUN_REPORT").is_some()
                        && (s.frozen_overruns > 0 || s.fence_residual_acks > 0)
                    {
                        eprintln!(
                            "overrun seed {} samples {} max_ms {} residual_acks {} residual_max_ms {}",
                            world.seed(),
                            s.frozen_overruns,
                            s.max_frozen_overrun.as_millis(),
                            s.fence_residual_acks,
                            s.fence_residual_max.as_millis()
                        );
                    }
                    let mut t = t.lock().unwrap();
                    t.0 += 1;
                    let a = &mut t.1;
                    a.repl.transfers += s.repl.transfers;
                    a.repl.rows += s.repl.rows;
                    a.repl.failed += s.repl.failed;
                    a.repl.cuts += s.repl.cuts;
                    a.repl.follower_cuts += s.repl.follower_cuts;
                    a.repl.learner_cuts += s.repl.learner_cuts;
                    a.repl.learners_added += s.repl.learners_added;
                    a.lease_checks += s.lease_checks;
                    a.permits_valid += s.permits_valid;
                    a.frozen_overruns += s.frozen_overruns;
                    a.max_frozen_overrun = a.max_frozen_overrun.max(s.max_frozen_overrun);
                    a.fence_acks += s.fence_acks;
                    a.fence_residual_acks += s.fence_residual_acks;
                    a.fence_residual_max = a.fence_residual_max.max(s.fence_residual_max);
                    a.fence_conflicting_acks += s.fence_conflicting_acks;
                    Ok(())
                }
            },
        );
    let t = totals.lock().unwrap();
    eprintln!("sim {name}: {} runs, totals {:?}", t.0, t.1);
}

#[test]
fn dc_learners() {
    suite("dc_learners", DcSimConfig::default(), 50);
}

/// SE2104, the DC fence at the unit: every engine node holds a permit of
/// its DC's controller, linked to its Raft node's write fence. Under DC
/// cuts (both ways and one way), whole-DC freezes and kills, no commit is
/// acknowledged by a node of a DC whose lease the global tier no longer
/// holds, but in the residual window of a node frozen with its DC (counted,
/// with its longest stretch after the thaw).
#[test]
fn dc_fence() {
    let cfg = DcSimConfig {
        fence: true,
        ..DcSimConfig::default()
    };
    suite("dc_fence", cfg, 50);
}

/// [`dc_fence`] with counting clocks (an x86 TSC on a plain KVM stop): a
/// node finds its own stop and drops its permit at once, so no window is
/// excused at all.
#[test]
fn dc_fence_counting() {
    let mut cfg = DcSimConfig {
        fence: true,
        ..DcSimConfig::default()
    };
    cfg.repl.counting_clock = true;
    suite("dc_fence_counting", cfg, 20);
}

#[test]
fn dc_spread_voters() {
    let cfg = DcSimConfig {
        sites: vec![
            Site::new("a", 1, 0),
            Site::new("b", 1, 0),
            Site::new("c", 1, 1),
        ],
        wan: vec![
            ("a".into(), "b".into(), Duration::from_millis(30)),
            ("a".into(), "c".into(), Duration::from_millis(60)),
            ("b".into(), "c".into(), Duration::from_millis(80)),
        ],
        ..DcSimConfig::default()
    };
    suite("dc_spread_voters", cfg, 20);
}

fn row_key(tenant: u64, id: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object: 9,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

#[test]
fn dc_wan_delay_reaches_learners() {
    Sim::new("dc_wan").seeds(3).run(|world| async move {
        let mut cfg = DcSimConfig::default();
        cfg.repl.workload = Duration::from_secs(4);
        let d = DcSim::start(&world, cfg).await;
        // A short workload starts the units and adds the learners.
        d.run(&FaultPlan::default()).await;
        let r = Arc::clone(d.repl());
        // The tenant the workload's clients wrote first (tenant_of(0)).
        let tenant = 7_000;
        let unit = Engine::unit_of_tenant(tenant);
        let learner = *d.topology().learners().first().unwrap();
        let one_way = d.topology().rtt(0, 1) / 2;
        for id in 1..=5u64 {
            let leader = d
                .topology()
                .voters()
                .iter()
                .filter_map(|v| r.engine(*v))
                .find(|e| e.leader_epoch(unit) > 0)
                .ok_or("no leader")?;
            let key = row_key(tenant, id);
            let t0 = tokio::time::Instant::now();
            let mut t = leader.begin(TxnOptions::default())?;
            t.put(key.clone(), b"x".to_vec())?;
            t.commit()?.wait_async().await?;
            let committed = t0.elapsed();
            let seen = loop {
                let e = r.engine(learner).ok_or("learner down")?;
                let mut t = e.begin(TxnOptions::default())?;
                let got = t.get_snapshot(&key)?;
                t.rollback();
                if got.is_some() {
                    break t0.elapsed();
                }
                if t0.elapsed() > Duration::from_secs(5) {
                    return Err(format!("row {id} never reached learner n{learner}").into());
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            world.record(format!(
                "row {id}: committed in {committed:?}, on learner n{learner} after {seen:?}"
            ));
            if seen < one_way {
                return Err(format!(
                    "row {id} reached learner n{learner} after {seen:?}, under the WAN's one-way {one_way:?}"
                )
                .into());
            }
        }
        Ok(())
    });
}
