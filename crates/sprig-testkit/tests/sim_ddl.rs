//! N2 M16's simulation gate: online schema changes of a table split four
//! ways, with its shards led on different nodes (`sprig_testkit::sim::ddl`).
//!
//! `online_index_changes_on_a_split_table`: per seed an `ADD INDEX`, an
//! `ADD UNIQUE` (over duplicate values on some seeds: it must roll back),
//! a `DROP INDEX` and a rewriting column change (SE1665: the next row
//! generation built through the same states, rolled back on seeds where a
//! value doesn't convert), each moving through F1's states one catalog version
//! at a time behind the two-version barrier, while clients write through
//! two coordinators and the fault plan kills, partitions, slows and pauses
//! the three nodes; the job driver crashes at random mid-backfill, and a
//! split asked for mid-job is refused. The invariants of `sim::ddl` (never
//! more than two adjacent versions in use; every public index a fresh build
//! of the final rows, entry for entry; nothing left by a drop or a roll
//! back; no public unique index over duplicates) hold on every seed.
//!
//! `SPRIG_SIM_SEEDS=10000 cargo test -p sprig-testkit --test sim_ddl` runs
//! the gate's seeds; CI runs the default.

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_testkit::sim::Sim;
use sprig_testkit::sim::ddl::{DdlCluster, DdlRunStats, DdlSimConfig};

#[test]
fn online_index_changes_on_a_split_table() {
    let totals = Arc::new(Mutex::new((0u64, DdlRunStats::default())));
    let cfg = DdlSimConfig::default();
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new("ddl")
        .seeds(30)
        .max_time(Duration::from_secs(900))
        .shrink_runs(
            std::env::var("SPRIG_DDL_SIM_SHRINK")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(200),
        )
        .run_with_faults(
            move |rng| DdlCluster::plan(rng, &plan_cfg),
            move |world, plan| {
                let cfg = cfg.clone();
                let t = Arc::clone(&t);
                async move {
                    let c = DdlCluster::start(&world, cfg);
                    let w = Arc::clone(&c);
                    tokio::join!(world.run_plan(&plan), w.run_workload());
                    let s = c.check().await?;
                    c.cleanup();
                    world.record(format!("stats {s:?}"));
                    let mut t = t.lock().unwrap();
                    t.0 += 1;
                    t.1.add(&s);
                    Ok(())
                }
            },
        );
    let t = totals.lock().unwrap();
    eprintln!("sim ddl: {} runs, totals {:?}", t.0, t.1);
    // Most runs carry the three jobs through despite the faults, and the
    // backfill, the crashes and the refused splits all happen.
    assert!(
        t.1.unfinished * 5 <= t.0,
        "{} of {} runs left a job unfinished",
        t.1.unfinished,
        t.0
    );
    assert!(
        t.1.public >= t.0,
        "builds public {} in {} runs",
        t.1.public,
        t.0
    );
    assert!(t.1.batches > 0 && t.1.statements > 0, "{:?}", t.1);
    assert!(
        t.1.rewritten + t.1.rewrites_rolled_back > 0,
        "no rewrite ended: {:?}",
        t.1
    );
}
