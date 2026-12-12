//! N2 M17's simulation gate (step 7, SE1945): a tenant's merged change
//! feed while its table splits, a shard splits again and the halves
//! merge back, on three replicated engine nodes under kills, partitions,
//! slow and lossy links, pauses, clock skew and leadership transfers
//! (`sprig_testkit::sim::feed`). On every seed: the feed equals the
//! committed history (each version once, logical keys, in merge-key
//! order), a resume from any place on any node gives exactly the rest, and
//! a tailer that read the feed across node switches and splits saw the
//! same feed.
//!
//! `SPRIG_SIM_SEEDS=10000 cargo test -p sprig-testkit --test sim_feed`
//! runs many seeds; CI runs the default (its `SPRIG_SIM_SEEDS`).

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_testkit::sim::Sim;
use sprig_testkit::sim::feed::{FeedCluster, FeedRunStats, FeedSimConfig};

/// The suites run one at a time: a process's seed base is the same for
/// both, and a run's node directories are named by process and seed.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// One run of the suite's body: the cluster, the workload under the plan,
/// then the checks; its numbers go into `totals`.
async fn run(
    world: sprig_testkit::sim::World,
    plan: sprig_testkit::sim::FaultPlan,
    cfg: FeedSimConfig,
    totals: Arc<Mutex<(u64, FeedRunStats)>>,
) -> sprig_testkit::sim::SimResult {
    let c = FeedCluster::start(&world, cfg);
    let w = Arc::clone(&c);
    tokio::join!(world.run_plan(&plan), w.run_workload());
    let s = c.check().await?;
    c.cleanup();
    world.record(format!("stats {s:?}"));
    let mut t = totals.lock().unwrap();
    t.0 += 1;
    t.1.add(&s);
    Ok(())
}

/// SE1950 (finding 4): a tailer missed one change after a shard unit's
/// leadership moved to a node whose clock was behind the frontier the
/// previous leader's merge had raised it to. Fixed by closed timestamps
/// per unit (SE2006). This suite (`FeedSimConfig::leader_moves`) adds clock
/// offsets of 50 to 400 ms to the plans and runs SE1950's probe after the
/// workload; its stored cases, in `tests/regressions/feed-m12/`, failed so
/// before the fix.
#[test]
fn a_leadership_move_never_hides_a_change_from_a_tailer() {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let totals = Arc::new(Mutex::new((0u64, FeedRunStats::default())));
    let cfg = FeedSimConfig::leader_moves();
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new("feed-m12")
        .seeds(5)
        .max_time(Duration::from_secs(900))
        .run_with_faults(
            move |rng| FeedCluster::plan(rng, &plan_cfg),
            move |world, plan| run(world, plan, cfg.clone(), Arc::clone(&t)),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim feed-m12: {} runs, totals {:?}", t.0, t.1);
}

/// SE2161 (feedfix2): every node keeps its change log across its restarts
/// (`FeedSimConfig::reopened`), and half of the restarts' first opens fail
/// part-way and are tried again while the node runs and its store
/// replays, as a gateway does. Its stored cases, in
/// `tests/regressions/feed-reopen/`, failed on the code before the fix (the
/// retried open took the old manifest's place over files the failed open
/// had cut: the node's feed missed changes).
#[test]
fn a_kept_change_log_gives_every_change_after_a_failed_open() {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let totals = Arc::new(Mutex::new((0u64, FeedRunStats::default())));
    let cfg = FeedSimConfig::reopened();
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new("feed-reopen")
        .seeds(10)
        .max_time(Duration::from_secs(900))
        .run_with_faults(
            move |rng| FeedCluster::plan(rng, &plan_cfg),
            move |world, plan| run(world, plan, cfg.clone(), Arc::clone(&t)),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim feed-reopen: {} runs, totals {:?}", t.0, t.1);
    if t.0 >= 5 {
        let s = &t.1;
        assert!(
            s.reopens > 0 && s.failed_opens > 0 && s.retried_opens > 0,
            "a part of the run never happened: {s:?}"
        );
    }
}

#[test]
fn the_merged_feed_equals_the_history_across_splits_and_merges() {
    let _one = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let totals = Arc::new(Mutex::new((0u64, FeedRunStats::default())));
    let cfg = FeedSimConfig::default();
    let plan_cfg = cfg.clone();
    let t = Arc::clone(&totals);
    Sim::new("feed")
        .seeds(20)
        .max_time(Duration::from_secs(900))
        .run_with_faults(
            move |rng| FeedCluster::plan(rng, &plan_cfg),
            move |world, plan| run(world, plan, cfg.clone(), Arc::clone(&t)),
        );
    let t = totals.lock().unwrap();
    eprintln!("sim feed: {} runs, totals {:?}", t.0, t.1);
    // Most runs split (the feed is merged), every run resumed, and the
    // tailer moved between nodes.
    if t.0 >= 5 {
        let s = &t.1;
        assert!(
            s.merged * 2 >= t.0 && s.resumes > 0 && s.tail_opens > t.0 && s.tail_changes > 0,
            "a part of the run never happened: {s:?}"
        );
    }
}
