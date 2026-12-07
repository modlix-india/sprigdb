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
    t.open_window_lease_reads += s.open_window_lease_reads;
    t.open_window_reads_skipped += s.open_window_reads_skipped;
    t.thaws += s.thaws;
    for i in 0..5 {
        t.lease_drops[i] += s.lease_drops[i];
    }
    t.false_clock_drops += s.false_clock_drops;
    t.thaw_fence_ms_max = t.thaw_fence_ms_max.max(s.thaw_fence_ms_max);
    t.thaws_unfenced += s.thaws_unfenced;
    t.leases_after_transfers += s.leases_after_transfers;
}

/// Whether one seed was asked for (`SPRIG_SIM_SEED`): a suite's totals
/// then needn't show every fault kind.
fn one_seed() -> bool {
    std::env::var_os("SPRIG_SIM_SEED").is_some()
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

/// Leader transfers asked while their target hears no one else (they run
/// out after an election timeout), or over a jittery or echoing link to it
/// (its `MsgTimeoutNow` overtaken or repeated late). The leader's lease
/// comes back in the same term once the target accepted a later entry
/// (SE1990), never overlaps the next leader's, and every leader holds its
/// lease again after healing (`lease_returns`, checked in every suite with
/// lease reads). Failed before SE1990: the lease stayed off for the rest
/// of the term (`sim_ddl` seed 47,994,375, where the engine refused reads).
#[test]
fn raft_gates_with_transfers_to_cut_off_targets() {
    let t = suite(
        "raft_cut_transfers",
        RaftSimConfig {
            cut_transfers: true,
            ..RaftSimConfig::default()
        },
    );
    assert!(
        t.leases_after_transfers > 0 || one_seed(),
        "no lease came back after a transfer: {t:?}"
    );
}

/// A frozen VM: a node held with its monotonic clock stopped, thawing
/// behind true time (pausefailover, SE1843). No two leases of different
/// terms may overlap in true time and no read may be stale after a thaw.
///
/// Failed before SE1821–SE1823 (seed 561890326: n2 frozen 12.48–15.11 s, n5
/// led from 13.51 s, n2 served a read under its term-8 lease at the thaw).
/// Now the first frame a thawed node gets drops its leases (its sender's
/// stamp shows the stop), as does a message of a newer term. What stays
/// open, and only that, is counted (`open_window_lease_reads`): a lease
/// read of a lease started before the freeze, by the thawed node, after
/// the thaw and before it found the stop (its first stopped-clock lease
/// drop), within a lease. How long that took is reported
/// (`thaw_fence_ms_max`, `thaws_unfenced`).
#[test]
fn raft_gates_with_frozen_clocks() {
    let t = suite(
        "raft_frozen",
        RaftSimConfig {
            freezes: true,
            faults: 14,
            ..RaftSimConfig::default()
        },
    );
    assert!(t.thaws > 0 || one_seed(), "no node froze: {t:?}");
}

/// Frozen nodes cut off from every other node until 0.8 to 2 s after the
/// thaw (SE1821): nothing reaches them to show the stop, so a thawed
/// leader may answer from its old lease until it runs out on its clock.
/// Those reads, and only those, are counted; anything else fails.
#[test]
fn raft_gates_with_frozen_clocks_cut_off() {
    let t = suite(
        "raft_frozen_cut",
        RaftSimConfig {
            freezes: true,
            freeze_cuts: true,
            faults: 14,
            ..RaftSimConfig::default()
        },
    );
    assert!(t.thaws > 0 || one_seed(), "no node froze: {t:?}");
    eprintln!(
        "open window (SE1821): {} lease reads past their end, {} client reads skipped",
        t.open_window_lease_reads, t.open_window_reads_skipped
    );
}

/// Frozen and cut off, with no counting clock (arm64, a live migration)
/// and `replication.lease_ms_uncounted` at 300 ms, then 200 ms (SE1821's
/// middle option): the open window is that long at most.
#[test]
fn raft_gates_with_frozen_clocks_cut_off_and_a_short_lease() {
    for ms in [300u64, 200] {
        let mut cfg = RaftSimConfig {
            freezes: true,
            freeze_cuts: true,
            faults: 14,
            ..RaftSimConfig::default()
        };
        cfg.raft.lease_uncounted = Some(Duration::from_millis(ms));
        let t = suite(&format!("raft_frozen_cut_{ms}ms"), cfg);
        assert!(t.thaws > 0 || one_seed(), "no node froze: {t:?}");
        eprintln!(
            "open window with a {ms} ms lease (SE1821): {} lease reads past their end, {} client reads skipped",
            t.open_window_lease_reads, t.open_window_reads_skipped
        );
    }
}

/// The same with a cycle counter that keeps counting while frozen (an x86
/// TSC on a plain KVM stop and resume): the thawed node sees the stop on
/// its own, so no window is open and every check is strict (SE1821),
/// except for a freeze within 300 ms of the node's start, before the
/// counter is calibrated.
#[test]
fn raft_gates_with_frozen_clocks_and_a_counting_clock() {
    let t = suite(
        "raft_frozen_counter",
        RaftSimConfig {
            freezes: true,
            freeze_cuts: true,
            counting_clock: true,
            faults: 14,
            ..RaftSimConfig::default()
        },
    );
    assert!(t.thaws > 0 || one_seed(), "no node froze: {t:?}");
    eprintln!(
        "counting clock: {} lease reads past their end, all within 300 ms of a node's start",
        t.open_window_lease_reads
    );
}

/// `replication.lease_reads` off: no read uses a lease, every check is
/// strict, freezes and cuts included (SE1821).
#[test]
fn raft_gates_with_frozen_clocks_and_no_lease_reads() {
    let mut cfg = RaftSimConfig {
        freezes: true,
        freeze_cuts: true,
        faults: 14,
        ..RaftSimConfig::default()
    };
    cfg.raft.lease_reads = false;
    let t = suite("raft_frozen_no_lease", cfg);
    assert!(t.thaws > 0 || one_seed(), "no node froze: {t:?}");
    assert_eq!(t.lease_reads, 0, "{t:?}");
    assert_eq!(t.open_window_lease_reads, 0, "{t:?}");
    assert!(t.reads > 0, "{t:?}");
}

/// Many groups, mostly idle: quiescence and store liveness under faults.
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
