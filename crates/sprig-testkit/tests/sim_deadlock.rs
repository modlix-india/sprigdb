//! Deadlocks across nodes under deterministic simulation (N2 M14, SE43):
//! three simulated nodes, transactions locking random keys of every node in
//! random order (locks on other nodes through proxies, as S2 places them),
//! and the per-tenant detector on the home node. See
//! `sprig_testkit::sim::deadlock` for the invariants.
//!
//! `SPRIG_SIM_SEEDS` sets how many seeds (default 200); the gate runs
//! 10,000.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use sprig_testkit::sim::Sim;
use sprig_testkit::sim::deadlock::{DeadlockSimConfig, body, run};

fn cfg(faults: bool) -> DeadlockSimConfig {
    DeadlockSimConfig {
        nodes: 3,
        txns: 40,
        keys: 4,
        max_locks: 4,
        faults,
        loss: 0.2,
    }
}

/// Healthy links: every cycle across nodes is broken within 200 ms of
/// simulated time, every loser gets 1213, nobody times out, and no victim
/// is outside a real cycle.
#[test]
fn cycles_across_nodes_break_within_200_ms() {
    Sim::new("deadlock_healthy")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .check_determinism(true)
        .run(|world| body(world, cfg(false)));
}

/// Lost messages, one-way cuts, pauses and a home move: still no victim
/// outside a real cycle, no wait past the 10 s backstop, every transaction
/// finishes and no lock is left.
#[test]
fn with_faults_no_victim_is_outside_a_real_cycle() {
    Sim::new("deadlock_faults")
        .seeds(200)
        .max_time(Duration::from_secs(600))
        .check_determinism(true)
        .run(|world| body(world, cfg(true)));
}

/// The workload does make cycles across nodes, and the detector breaks
/// them (a check on the simulation itself, over a few seeds).
#[test]
fn the_workload_makes_cycles_across_nodes() {
    let mut cross = 0;
    for seed in 1..=10 {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let st = rt.block_on(async {
            let w = sprig_testkit::sim::World::new(seed);
            run(&w, &cfg(false)).await.unwrap()
        });
        cross += st.cross_deadlocks;
        assert!(st.longest_cycle_ms <= 250, "seed {seed}: {st:?}");
        assert_eq!(st.timeouts, 0, "seed {seed}: {st:?}");
    }
    assert!(cross > 0, "no cycle across nodes in 10 seeds");
}
