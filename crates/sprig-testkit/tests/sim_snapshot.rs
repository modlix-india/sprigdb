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
//! (SE584), clients on the other nodes forward to it.
//!
//! `global_snapshot_reads_see_acknowledged_transfers_under_skew`: the same
//! bank with the shards owned round robin (seam S1a) and readers on the
//! home reading the shards owned elsewhere at their view's timestamp on the
//! owners (seam S3), with the uncertainty window and restarts (M12 steps 3
//! and 5, SE1612, SE1613), clocks kept inside the bound.
//!
//! `bank_stays_whole_through_a_merge_and_a_split` (SE2140): today's paths
//! while the home merges two shards and splits another under the
//! transfers.
//!
//! `a_reference_table_is_read_through_copies_and_written_across_units`
//! (SE2466 step 3, SE2569): the same bank with a reference table, moved
//! into the tenant's reference unit by a single-target split, written in
//! transfers across units and read through every node's copy path.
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

/// SE2140: the same bank while the home merges shards 2 and 3 and then
/// splits shard 5, under the same faults. A transfer locks both rows,
/// pauses, then writes them; one whose lock and write straddle a cutover
/// ends with 39424 rather than writing its old read over a newer commit in
/// the rows' new shard (found live: M17 step 8's bank summed 64,003 after
/// a merge). Every invariant holds, and in each account's write order no
/// two acknowledged transfers share a sequence.
#[test]
fn bank_stays_whole_through_a_merge_and_a_split() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        reshard: true,
        // Few accounts and a pause between a transfer's read and its write:
        // cutovers land inside transfers that others race on the same rows.
        accounts: 8,
        writers: 5,
        write_pause_ms: 20,
        workload: Duration::from_secs(12),
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new("snapshot_reshard")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot_reshard: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_cross > 0 && s.reads > 0 && s.reads_overlapped > 0 && s.lock_audits > 0,
            "a part of the workload never ran: {s:?}"
        );
        // Most runs carry both jobs through despite the faults. (Commits
        // across units here are queued whole on the one ordered log, so a
        // cutover never meets a prepare record: `cutover_waits` stays 0;
        // the replicated path's wait is the live bank's.)
        assert!(
            s.reshards >= t.0,
            "jobs cut over {} in {} runs",
            s.reshards,
            t.0
        );
    }
}

/// The modes that need seams S1a and S3 refuse to start until they land.
/// Seams S1a and S3 with M12 steps 3 and 5 (SE1612, SE1613): shards owned
/// round robin by the three nodes, readers on the home reading the shards
/// owned elsewhere at their view's timestamp with its uncertainty window,
/// under skewed and drifting clocks kept inside the bound (the plan's clock
/// steps within 100 ms either way, at most 200 ms between two nodes against
/// a 250 ms bound). Every invariant holds, including that a read started
/// after a transfer was acknowledged sees it, which needs the window: the
/// owners' clocks run ahead of the home's.
#[test]
fn global_snapshot_reads_see_acknowledged_transfers_under_skew() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        skew_ms: 100,
        drift_ppm: 500,
        beyond_bound: 0.0,
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = SnapshotSimConfig {
        max_offset_ms: 200,
        ..cfg.clone()
    };
    let t = Arc::clone(&totals);
    Sim::new("snapshot_global")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot global: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_cross > 0 && s.reads > 0 && s.reads_overlapped > 0,
            "a part of the workload never ran: {s:?}"
        );
        assert!(s.restarts > 0, "no node was ever killed: {s:?}");
        assert!(
            s.uncertainty_restarts > 0,
            "no read met a version inside its window: {s:?}"
        );
    }
}

/// SE2230: the global-snapshot bank with every read run as a reader
/// session's statement (a read policy in scope, exact or bounded) and the
/// home's copies of the shards owned elsewhere offered as ready copies, so
/// the engine's copy path decides every remote read (with scans readying
/// the copies side by side). Those copies were written at setup only and
/// units here aren't replicated, so the copy must never answer from them:
/// every invariant holds as without copies (a stale copy read breaks the
/// total, or misses an acknowledged transfer).
#[test]
fn copy_reads_never_answer_from_a_stale_copy() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        copy_reads: true,
        skew_ms: 100,
        drift_ppm: 500,
        beyond_bound: 0.0,
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = SnapshotSimConfig {
        max_offset_ms: 200,
        ..cfg.clone()
    };
    let t = Arc::clone(&totals);
    Sim::new("snapshot_copies")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot copies: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_cross > 0 && s.reads > 0 && s.reads_overlapped > 0,
            "a part of the workload never ran: {s:?}"
        );
        assert!(s.copy_offers > 0, "no read was offered a copy: {s:?}");
    }
}

/// Seam S2 (N2 M13 step 3, SE1621 to SE1626): the same bank with spread
/// owners and the global snapshot, and transfers between shards owned by
/// different nodes coordinated on the home through the remote participant
/// (locks on the owners' proxies, prepares in the owners' logs, the commit
/// point on the home, resolutions pushed or asked for). Kills, pauses and
/// partitions hit coordinators and participants; every invariant holds and
/// nothing is left prepared or locked once healed.
#[test]
fn remote_participant_transfers_across_owners_stay_whole() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        remote_participant: true,
        skew_ms: 100,
        drift_ppm: 500,
        beyond_bound: 0.0,
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = SnapshotSimConfig {
        max_offset_ms: 200,
        ..cfg.clone()
    };
    let t = Arc::clone(&totals);
    Sim::new("snapshot_s2")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot s2: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_remote > 0 && s.reads > 0 && s.reads_overlapped > 0,
            "a part of the workload never ran: {s:?}"
        );
        assert!(s.restarts > 0, "no node was ever killed: {s:?}");
    }
}

/// S2 with two shards owned by one remote node (owners n1, n2, n2, n3): a
/// transfer between them, coordinated on the home, prepares both units on
/// n2, which keeps one participant entry for the two (each unit's proxy
/// holding its locks). Before SE1628's fix the second prepare was refused.
#[test]
fn remote_participant_two_shards_on_one_owner_stay_whole() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        remote_participant: true,
        two_on_one: true,
        skew_ms: 100,
        drift_ppm: 500,
        beyond_bound: 0.0,
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = SnapshotSimConfig {
        max_offset_ms: 200,
        ..cfg.clone()
    };
    let t = Arc::clone(&totals);
    Sim::new("snapshot_s2_two")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot s2 two-on-one: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_remote > 0 && s.reads > 0,
            "a part of the workload never ran: {s:?}"
        );
    }
}

/// Sessions on any node (N2P-10, SE1628): S2's transfers and the reads run
/// on the client's own node, which may own none of the shards it touches;
/// the owner of the busiest shard then coordinates the commit from there,
/// preparing the other on its owner. Kills, pauses and partitions as in
/// S2's suite; every invariant holds.
#[test]
fn sessions_anywhere_transfers_from_every_node_stay_whole() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        remote_participant: true,
        sessions_anywhere: true,
        skew_ms: 100,
        drift_ppm: 500,
        beyond_bound: 0.0,
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = SnapshotSimConfig {
        max_offset_ms: 200,
        ..cfg.clone()
    };
    let t = Arc::clone(&totals);
    Sim::new("snapshot_anywhere")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot anywhere: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_remote > 0 && s.reads > 0 && s.reads_overlapped > 0,
            "a part of the workload never ran: {s:?}"
        );
        assert!(s.restarts > 0, "no node was ever killed: {s:?}");
    }
}

/// SE2466 step 3 (SE2569, Q6): a reference table in the bank's world. Its
/// accounts move at setup into the tenant's reference unit by an ordinary
/// single-target split of shard 0 (which validates), owned by n2 with the
/// shards spread and sessions on every node: transfers between it and the
/// split table commit across units (often across nodes), and every
/// statement on a node that doesn't own it reads it through the engine's
/// copy path for reference units, its stale setup copy offered as ready.
/// No such read is answered from the copy (units here aren't replicated,
/// so it must fall back to the owner, and says so), and every invariant
/// holds. The gate runs it at 1,000 seeds (`SPRIG_SIM_SEEDS=1000`).
#[test]
fn a_reference_table_is_read_through_copies_and_written_across_units() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        remote_participant: true,
        sessions_anywhere: true,
        reference: true,
        skew_ms: 100,
        drift_ppm: 500,
        beyond_bound: 0.0,
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = SnapshotSimConfig {
        max_offset_ms: 200,
        ..cfg.clone()
    };
    let t = Arc::clone(&totals);
    Sim::new("snapshot_reference")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot reference: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_reference > 0 && s.acked_remote > 0 && s.reads > 0 && s.reads_overlapped > 0,
            "a part of the workload never ran: {s:?}"
        );
        assert!(
            s.reference_offers > 0 && s.reference_fallbacks > 0,
            "reads of the reference unit never took its copy path: {s:?}"
        );
        assert_eq!(
            s.reference_copy_served, 0,
            "a stale setup copy answered: {s:?}"
        );
        assert!(s.restarts > 0, "no node was ever killed: {s:?}");
    }
}

/// SE2569: without the global snapshot a reference table isn't set up
/// (its reads go through copies at one timestamp).
#[test]
fn a_reference_table_needs_the_global_snapshot() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let r = rt.block_on(async {
        let w = sprig_testkit::sim::World::new(1);
        let cfg = SnapshotSimConfig {
            reference: true,
            ..SnapshotSimConfig::default()
        };
        body(w, FaultPlan::default(), cfg, None).await
    });
    let e = r.unwrap_err().to_string();
    assert!(
        e.contains("a reference table is read through copies"),
        "{e}"
    );
}

/// SE2035: transfers that also share-lock a third account they don't write
/// (a foreign key's parent row), with sessions on every node. A coordinator
/// that holds such a lock in its own table while every unit it writes is
/// led elsewhere (a one-phase commit there, or a commit the busiest unit's
/// leader coordinates) gives the lock back with the commit: after healing
/// no node holds a lock. Every invariant of the bank holds too.
#[test]
fn parent_locks_go_with_their_transactions() {
    let totals = Arc::new(Mutex::new((0u64, SnapshotRunStats::default())));
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        remote_participant: true,
        sessions_anywhere: true,
        parent_locks: true,
        skew_ms: 100,
        drift_ppm: 500,
        beyond_bound: 0.0,
        ..SnapshotSimConfig::default()
    };
    let plan_cfg = SnapshotSimConfig {
        max_offset_ms: 200,
        ..cfg.clone()
    };
    let t = Arc::clone(&totals);
    Sim::new("snapshot_parent_locks")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .run_with_faults(
            move |rng| SnapshotCluster::plan(rng, &plan_cfg),
            move |world, plan| body(world, plan, cfg.clone(), Some(Arc::clone(&t))),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim snapshot parent locks: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 10 {
        let s = &t.1;
        assert!(
            s.acked_remote > 0 && s.parent_locks > 0 && s.reads > 0,
            "a part of the workload never ran: {s:?}"
        );
    }
}

/// The window has teeth: with no bound (`max_offset_ms` 0, so a view's
/// limit is the home's own clock) a read on the home misses transfers that
/// owners with clocks ahead acknowledged before it started.
#[test]
fn without_the_window_stale_reads_are_caught() {
    let cfg = SnapshotSimConfig {
        spread: true,
        global_snapshot: true,
        skew_ms: 100,
        drift_ppm: 0,
        max_offset_ms: 0,
        workload: Duration::from_secs(4),
        faults: 0,
        ..SnapshotSimConfig::default()
    };
    let sim = Sim::new("snapshot_nowindow").max_time(Duration::from_secs(600));
    let body = |world, plan| body(world, plan, cfg.clone(), None);
    let failed: Vec<String> = (1..=10)
        .filter_map(|seed| {
            sim.run_once(seed, &FaultPlan::default(), &body)
                .result
                .err()
        })
        .collect();
    assert!(!failed.is_empty(), "no stale read was caught in 10 seeds");
    // A stale read shows as a missed acknowledged write, or, early on, as
    // accounts missing (the opening balances an owner ahead wrote above the
    // view).
    assert!(
        failed
            .iter()
            .all(|f| f.contains("a stale read") || f.contains("accounts missing")),
        "{failed:?}"
    );
}

#[test]
fn spread_needs_the_global_snapshot() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let r = rt.block_on(async {
        let w = sprig_testkit::sim::World::new(1);
        let cfg = SnapshotSimConfig {
            spread: true,
            ..SnapshotSimConfig::default()
        };
        body(w, FaultPlan::default(), cfg, None).await
    });
    let e = r.unwrap_err().to_string();
    assert!(e.contains("need reads at one timestamp"), "{e}");
}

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
