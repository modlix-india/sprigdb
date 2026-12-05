//! The Raft driver's simulation gates: N nodes running the real
//! `sprig-raft` driver under crashes (lost unsynced writes, torn tails),
//! partitions (both ways and one way), slow and lossy links, pauses, clock
//! rate skew, slow disks, membership changes and leader transfers.
//!
//! Checked per seed: at most one leader per term, no overlapping leases,
//! linearizable register histories, every acknowledged write kept, replicas
//! equal. `SPRIG_SIM_SEEDS` sets how many seeds (default 200).

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_testkit::sim::Sim;
use sprig_testkit::sim::raft::{RaftCluster, RaftSimConfig, RunStats};

fn add(t: &mut RunStats, s: &RunStats) {
    t.acked_writes += s.acked_writes;
    t.unknown_writes += s.unknown_writes;
    t.failed_writes += s.failed_writes;
    t.reads += s.reads;
    t.lease_reads += s.lease_reads;
    t.leaders += s.leaders;
    t.membership_changes += s.membership_changes;
    t.stale_snapshots_refused += s.stale_snapshots_refused;
    t.snapshots_resumed += s.snapshots_resumed;
    t.snapshot_bytes_resumed += s.snapshot_bytes_resumed;
    t.snapshot_bytes_sent += s.snapshot_bytes_sent;
}

fn suite(name: &str, cfg: RaftSimConfig) -> RunStats {
    let totals = Arc::new(Mutex::new((0u64, RunStats::default())));
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new(name)
        .seeds(200)
        .max_time(Duration::from_secs(900))
        .run_with_faults(
            move |rng| RaftCluster::plan(rng, &plan_cfg),
            move |world, plan| {
                let cfg = cfg.clone();
                let t = Arc::clone(&t);
                async move {
                    let c = RaftCluster::start(&world, cfg);
                    let w = Arc::clone(&c);
                    tokio::join!(world.run_plan(&plan), w.run_workload());
                    let s = c.check().await?;
                    world.record(format!("stats {s:?}"));
                    let mut t = t.lock().unwrap();
                    t.0 += 1;
                    add(&mut t.1, &s);
                    Ok(())
                }
            },
        );
    let t = totals.lock().unwrap();
    eprintln!("sim {name}: {} runs, totals {:?}", t.0, t.1);
    t.1
}

#[test]
fn raft_gates() {
    suite("raft_gates", RaftSimConfig::default());
}

/// Snapshots travel as files in chunks of 64 bytes, a few per driver turn
/// (as the engine's do in chunks of 1 MiB), so the plan's lossy links,
/// partitions, pauses and crashes break transfers midway: each resumes
/// from the bytes its follower holds instead of starting over (SE1308),
/// the follower checks the file's hash before it restores it, and the
/// gates hold. Some seed must resume a transfer.
#[test]
fn raft_gates_with_chunked_snapshots() {
    let t = suite(
        "raft_files",
        RaftSimConfig {
            file_snapshots: true,
            ..RaftSimConfig::default()
        },
    );
    assert!(
        t.snapshot_bytes_sent > 0,
        "no snapshot went in chunks: {t:?}"
    );
    assert!(t.snapshots_resumed > 0, "no transfer resumed: {t:?}");
}

/// Many groups, mostly idle: quiescence and store liveness under faults.
/// A frozen VM: a node held with its monotonic clock stopped, thawing
/// behind true time (pausefailover, SE1843). No two leases of different
/// terms may overlap in true time and no read may be stale after a thaw.
///
/// Fails today (SE1843): a leader thawing with its clock behind serves a
/// read under its old lease before it steps the new term's messages (seed
/// 561890326: n2 frozen 12.48–15.11 s, n5 led from 13.51 s). Runs again
/// once the lease handles a stopped clock.
#[test]
#[ignore = "SE1843: a frozen leader's stopped clock outlives its lease; open with the lease code"]
fn raft_gates_with_frozen_clocks() {
    suite(
        "raft_frozen",
        RaftSimConfig {
            freezes: true,
            faults: 14,
            ..RaftSimConfig::default()
        },
    );
}

#[test]
fn raft_many_idle_groups() {
    suite(
        "raft_idle",
        RaftSimConfig {
            groups: 24,
            keys: 1,
            clients: 2,
            membership: false,
            ..RaftSimConfig::default()
        },
    );
}

/// The gates catch a broken driver: with a lease longer than the election
/// timeout, a deposed leader keeps answering reads under its old lease, and
/// some seed must fail (overlapping leases or a stale read).
#[test]
fn raft_gates_catch_an_unsafe_lease() {
    use sprig_testkit::sim::SimRng;
    let mut cfg = RaftSimConfig::default();
    cfg.raft.lease = Duration::from_secs(6);
    cfg.raft.lease_margin = Duration::ZERO;
    let sim = Sim::new("raft_unsafe_lease").check_determinism(false);
    let mut failed = Vec::new();
    for seed in 1..=40u64 {
        let plan = RaftCluster::plan(&SimRng::new(seed), &cfg);
        let c2 = cfg.clone();
        let out = sim.run_once(seed, &plan, &move |world, plan| {
            let cfg = c2.clone();
            async move {
                let c = RaftCluster::start(&world, cfg);
                let w = Arc::clone(&c);
                tokio::join!(world.run_plan(&plan), w.run_workload());
                c.check().await.map(drop)
            }
        });
        if let Err(e) = out.result {
            failed.push((seed, e));
            if failed.len() >= 3 {
                break;
            }
        }
    }
    eprintln!("unsafe lease: {} failing seed(s): {failed:?}", failed.len());
    assert!(!failed.is_empty(), "no seed caught an unsafe lease");
}

/// Snapshots from before a replica's removal reach it after it was added
/// back (SE1104): every message is delivered a second time 8 s after it
/// was sent (an echo), so old snapshots arrive at replicas created again
/// since. These seeds' plans (each seed's own plus the echo) each delivered
/// at least one: the replicas refuse them, and the gates hold. The same
/// fault, on seed 61, is a stored `raft_gates` regression case.
#[test]
fn raft_gates_refuse_snapshots_from_before_a_removal() {
    use sprig_testkit::faults::Node;
    use sprig_testkit::sim::{FaultKind, PlannedFault, SimRng};
    let cfg = RaftSimConfig::default();
    let nodes: Vec<Node> = (1..=cfg.nodes)
        .map(|i| Node::from(format!("n{i}").as_str()))
        .collect();
    let sim = Sim::new("raft_stale_snapshots").check_determinism(false);
    let mut refused = Vec::new();
    for seed in [9u64, 61, 64, 70, 142, 179, 182] {
        let mut plan = RaftCluster::plan(&SimRng::new(seed), &cfg);
        plan.faults.push(PlannedFault {
            at_ms: 500,
            fault: FaultKind::Echo {
                from: nodes.clone(),
                to: nodes.clone(),
                delay_ms: 8000,
                min_bytes: 0,
                for_ms: 28_000,
            },
        });
        plan.faults.sort_by_key(|f| f.at_ms);
        let stats = Arc::new(Mutex::new(RunStats::default()));
        let (c2, s2) = (cfg.clone(), Arc::clone(&stats));
        let out = sim.run_once(seed, &plan, &move |world, plan| {
            let cfg = c2.clone();
            let s2 = Arc::clone(&s2);
            async move {
                let c = RaftCluster::start(&world, cfg);
                let w = Arc::clone(&c);
                tokio::join!(world.run_plan(&plan), w.run_workload());
                *s2.lock().unwrap() = c.check().await?;
                Ok(())
            }
        });
        assert!(out.result.is_ok(), "seed {seed}: {:?}", out.result);
        refused.push((seed, stats.lock().unwrap().stale_snapshots_refused));
    }
    eprintln!("stale snapshots refused per seed: {refused:?}");
    assert!(
        refused.iter().any(|(_, n)| *n > 0),
        "no snapshot from before a removal reached a replica added back: {refused:?}"
    );
}
