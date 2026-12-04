//! N2 M12's simulation gate: reads at one timestamp across shards, under
//! clock skew (`sprig_testkit::sim::snapshot`).
//!
//! `bank_reads_see_whole_transfers_under_skew`: a bank over a table split
//! into four shard units, on three nodes whose clocks are skewed (up to half
//! of `replication.max_offset_ms` either way, so any two are within it) and
//! drift, while the plan kills, pauses and partitions nodes, slows links and
//! steps clocks (some beyond the bound). Writers transfer between accounts,
//! mostly across shards (commits across units); readers sum every account in
//! one transaction. On every read and after healing: every account is there
//! and the total holds, no read sees part of a transfer, a read started after
//! a transfer was acknowledged sees it, and acknowledged transfers commit in
//! each account's write order. Uncertainty restarts and 1213s are counted.
//!
//! Runs today's paths: every shard is served by the tenant's home node
//! (SE584), clients on the other nodes forward to it. The spread owners
//! (seam S1a) and remote reads at one timestamp (seam S3) join as options of
//! `SnapshotSimConfig` when they land.
//!
//! `SPRIG_SIM_SEEDS=10000 cargo test -p sprig-testkit --test sim_snapshot`
//! runs the gate's 10,000 seeds; CI runs the default (its
//! `SPRIG_SIM_SEEDS`). Regression cases in `tests/regressions/snapshot/` run
//! first (set `CARGO_MANIFEST_DIR` when running the test binary bare).

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_testkit::sim::snapshot::{SnapshotCluster, SnapshotRunStats, SnapshotSimConfig, body};
use sprig_testkit::sim::{FaultPlan, Sim};

#[test]
fn bank_reads_see_whole_transfers_under_skew() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig::default();
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new("snapshot")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        // Every part of the workload ran: transfers across shards
        // acknowledged, reads checked while transfers committed under
        // them, requests forwarded to the home, and kills.
        assert!(
            s.acked_cross > 0 && s.reads > 0 && s.reads_overlapped > 0 && s.forwarded > 0,
            "a part of the workload never ran: {s:?}"
        );
        assert!(s.restarts > 0, "no node was ever killed: {s:?}");
        // Today's paths have no uncertainty window.
        assert_eq!(s.uncertainty_restarts, 0, "{s:?}");
    }
}

/// The modes that need seams S1a and S3 refuse to start until they land.
#[test]
fn spread_and_global_snapshot_are_not_available_yet() {
    for (spread, global_snapshot) in [(true, false), (false, true), (true, true)] {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let r = rt.block_on(async {
            let w = sprig_testkit::sim::World::new(1);
            let cfg = SnapshotSimConfig {
                spread,
                global_snapshot,
                ..SnapshotSimConfig::default()
            };
            body(w, FaultPlan::default(), cfg, None).await
        });
        let e = r.unwrap_err().to_string();
        assert!(e.contains("not available yet"), "{e}");
    }
}

/// The checker catches what it is there for: with each point read in a
/// transaction of its own, reads see transfers in part and the run fails.
#[test]
fn torn_reads_are_caught() {
    let cfg = SnapshotSimConfig {
        torn_reads: true,
        workload: Duration::from_secs(4),
        faults: 0,
        ..SnapshotSimConfig::default()
    };
    let sim = Sim::new("snapshot_torn").max_time(Duration::from_secs(600));
    let body = |world, plan| body(world, plan, cfg.clone(), None);
    let failed: Vec<String> = (1..=5)
        .filter_map(|seed| {
            sim.run_once(seed, &FaultPlan::default(), &body)
                .result
                .err()
        })
        .collect();
    assert!(!failed.is_empty(), "no torn read was caught in 5 seeds");
    assert!(
        failed
            .iter()
            .all(|f| f.contains("part of transfer") || f.contains("sum to")),
        "{failed:?}"
    );
}

fn trace_of(seed: u64) -> Vec<String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(async {
        let w = sprig_testkit::sim::World::new(seed);
        let cfg = SnapshotSimConfig {
            workload: Duration::from_secs(4),
            ..SnapshotSimConfig::default()
        };
        let plan = SnapshotCluster::plan(&sprig_testkit::sim::SimRng::new(seed), &cfg);
        body(w.clone(), plan, cfg, None).await.unwrap();
        w.trace().lines()
    })
}

/// The same seed gives the same trace (transfers, answers, kills, clock
/// steps).
#[test]
fn bank_runs_are_deterministic() {
    for seed in 1..=4 {
        assert_eq!(trace_of(seed), trace_of(seed), "seed {seed}");
    }
}
