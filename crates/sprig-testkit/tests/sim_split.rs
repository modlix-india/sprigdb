//! Split and merge under deterministic simulation.
//!
//! `shards_split_and_merge_on_engine_units`: a table leaves its tenant's
//! unit by a split, one new shard splits again and the halves merge back,
//! on three replicated engine nodes under kills, partitions, slow links,
//! pauses and skew, with the split driver crashing at random; the
//! invariants of `sprig_testkit::sim::shards` hold on every seed.
//!
//! `a_shard_splits_and_merges_under_load_and_faults`: the mover's job
//! framework on its MariaDB model (shard schemas, a GTID binlog), with
//! workers crashed at every job state; the invariants of
//! `sprig_testkit::sim::split` hold on every seed.
//!
//! `SPRIG_SIM_SEEDS=10000 cargo test -p sprig-testkit --test sim_split`
//! runs many seeds; CI runs the default.

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_testkit::sim::Sim;
use sprig_testkit::sim::shards::{ShardCluster, ShardRunStats, ShardSimConfig};
use sprig_testkit::sim::split::run_split_merge;

#[test]
fn shards_split_and_merge_on_engine_units() {
    let totals = Arc::new(Mutex::new((0u64, ShardRunStats::default())));
    let cfg = ShardSimConfig::default();
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new("shards")
        .seeds(30)
        .max_time(Duration::from_secs(900))
        .run_with_faults(
            move |rng| ShardCluster::plan(rng, &plan_cfg),
            move |world, plan| {
                let cfg = cfg.clone();
                let t = Arc::clone(&t);
                async move {
                    let c = ShardCluster::start(&world, cfg);
                    let w = Arc::clone(&c);
                    tokio::join!(world.run_plan(&plan), w.run_workload());
                    let s = c.check().await?;
                    world.record(format!("stats {s:?}"));
                    let mut t = t.lock().unwrap();
                    t.0 += 1;
                    t.1.acked += s.acked;
                    t.1.failed += s.failed;
                    t.1.rerouted += s.rerouted;
                    t.1.jobs_done += s.jobs_done;
                    t.1.chunks += s.chunks;
                    t.1.driver_crashes += s.driver_crashes;
                    Ok(())
                }
            },
        );
    let t = totals.lock().unwrap();
    eprintln!("sim shards: {} runs, totals {:?}", t.0, t.1);
    // Most runs carry all three jobs through despite the faults.
    assert!(
        t.1.jobs_done * 2 >= t.0 * 3,
        "jobs done {} in {} runs",
        t.1.jobs_done,
        t.0
    );
}

#[test]
fn a_shard_splits_and_merges_under_load_and_faults() {
    Sim::new("split")
        .seeds(100)
        .max_time(Duration::from_secs(7200))
        .run(|w| async move { run_split_merge(w).await.map_err(Into::into) });
}
