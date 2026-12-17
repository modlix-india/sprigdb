//! M11's simulation gate: shards as engine units, split and merged under
//! faults (`sprig_testkit::sim::shards`).
//!
//! `shards_split_and_merge_on_engine_units`: a table leaves its tenant's
//! unit by a split, one new shard splits again and the halves merge back,
//! on three replicated engine nodes under kills, partitions, one-way cuts,
//! slow and lossy links, pauses and clock skew, leadership transfers, and
//! the split driver crashing at random. Clients write rows by their own
//! shard map and by logical key (placed by the engine, SE586) and claim
//! values of a unique index (placed by its own key's hash, SE582); readers
//! scan the table and the index while cutovers happen. The invariants of
//! `sim::shards` (no row lost or doubled, one owner per entry for readers,
//! unique values claimed once, entries where SE582 puts them, equal
//! checksums) hold on every seed.
//!
//! Some of its row writes are XA branches (SE2195): prepared, paused,
//! then committed on whichever node leads the row's unit by then; every
//! prepared branch commits, since a cutover waits for a branch holding
//! rows of its span (before, the cutover moved the row and XA COMMIT was
//! refused on every try).
//!
//! `redis_slots_split_and_merge`: the same with a Redis database as the
//! moving object (SE1646): it leaves shard 0 under the hash-slot rule, its
//! rows are Redis keys (some sharing a hash tag) and its unique values
//! elements of collections whose uids carry their slot; every entry ends in
//! the shard its slot routes to, and a collection's own range reads from
//! one shard what the whole scan sees.
//!
//! `graph_slots_split_and_merge`: the same with a graph's data as the moving
//! object (SE1651): it leaves shard 1 (graph data, in the tenant's unit)
//! under the graph-slot rule; its rows are nodes and its unique values
//! relationship records whose ids carry a slot; every entry ends in the
//! shard its slot routes to, scans give keys back under shard 1, a node's
//! own range reads from one shard what the whole scan sees, and the graph's
//! names in shard 0 never move.
//!
//! `SPRIG_SIM_SEEDS=10000 cargo test -p sprig-testkit --test sim_split`
//! runs many seeds; CI runs the default (its `SPRIG_SIM_SEEDS`). The
//! regression cases in `tests/regressions/shards/` run first.

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_testkit::sim::Sim;
use sprig_testkit::sim::shards::{ShardCluster, ShardRunStats, ShardSimConfig};

#[test]
fn shards_split_and_merge_on_engine_units() {
    run(
        "shards",
        ShardSimConfig {
            xa: 0.15,
            ..ShardSimConfig::default()
        },
    );
}

#[test]
fn redis_slots_split_and_merge() {
    run(
        "shards_redis",
        ShardSimConfig {
            redis: true,
            ..ShardSimConfig::default()
        },
    );
}

#[test]
fn graph_slots_split_and_merge() {
    run(
        "shards_graph",
        ShardSimConfig {
            graph: true,
            ..ShardSimConfig::default()
        },
    );
}

fn run(suite: &str, cfg: ShardSimConfig) {
    let totals = Arc::new(Mutex::new((0u64, ShardRunStats::default())));
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new(suite)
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
    eprintln!("sim {suite}: {} runs, totals {:?}", t.0, t.1);
    // Most runs carry all three jobs through despite the faults.
    assert!(
        t.1.jobs_done * 2 >= t.0 * 3,
        "jobs done {} in {} runs",
        t.1.jobs_done,
        t.0
    );
    // Every part of the workload ran: writes by logical key, unique
    // claims and releases, reads that checked every row, reads during a cutover, and
    // leadership transfers.
    if t.0 >= 10 {
        let s = &t.1;
        if suite == "shards" {
            assert!(
                s.xa_committed > 0 && s.xa_moved > 0 && s.xa_waits > 0,
                "XA branches never committed, moved or held a cutover: {s:?}"
            );
        }
        assert!(
            s.logical_writes > 0
                && s.claims > 0
                && s.releases > 0
                && s.full_reads > 0
                && s.reads_at_cutover > 0
                && s.transfers > 0,
            "a part of the workload never ran: {s:?}"
        );
    }
}
