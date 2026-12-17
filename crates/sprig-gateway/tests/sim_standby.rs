//! Standby learners across simulated data centres (N3 M18 step 3, SE2102),
//! placed by the controller's real planner (`units::standby_plan`) and
//! added by each unit's leader, over testkit's DC simulation (`sim::dc`).
//!
//! - `standby_coverage`: no faults. Within [`ROUNDS`] planner rounds every
//!   unit of every tenant whose residency allows DC b has exactly one
//!   standby there, in its leader's configuration and caught up; the
//!   tenant whose residency allows only DC a gets none (`StandbyNotAllowed`);
//!   no unit ever has two standbys on one node.
//! - `standby_under_faults`: `sim_dc`'s faults (DC cuts, freezes, kills, WAN
//!   delay). The same invariants every round, and every acknowledged write
//!   reaches each unit's voters and its standby at the end.
//!
//! The planner runs every [`ROUND`] of simulated time, as the controller's
//! loop does (`standby::PASS`). 200 seeds per change, 2,000 to land
//! (`SPRIG_SIM_SEEDS`).

#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_catalog::units::{
    self, ReplicaDc, StandbyChange, StandbyInputs, StandbyNode, UnitDescriptor,
};
use sprig_engine::{Engine, UnitId};
use sprig_testkit::sim::dc::{DcSim, DcSimConfig, DcTopology, Site};
use sprig_testkit::sim::raft::name;
use sprig_testkit::sim::repl::UnitLearners;
use sprig_testkit::sim::{NodeState, Sim};

/// The planner's period (the controller loop's `PASS`).
const ROUND: Duration = Duration::from_secs(10);

/// Rounds within which every allowed unit is covered with no faults.
const ROUNDS: u32 = 3;

/// Tenants in the run (`ReplCluster`'s: 7000, 7001, ...); the last allows
/// only DC a.
const TENANTS: u64 = 4;

fn tenant(i: u64) -> u64 {
    7_000 + i
}

/// The tenant whose residency allows only DC a.
const BLOCKED: u64 = 7_000 + TENANTS - 1;

/// What the planner placed, by unit (shared with the sim's learner hook).
type Placed = Arc<Mutex<BTreeMap<u64, Vec<ReplicaDc>>>>;

fn config(faults: usize, placed: &Placed) -> DcSimConfig {
    let mut cfg = DcSimConfig {
        sites: vec![
            Site::new("a", 3, 0),
            Site::new("b", 0, 3),
            Site::new("w", 0, 0),
        ],
        faults,
        freezes: faults > 0,
        ..DcSimConfig::default()
    };
    cfg.repl.tenants = TENANTS;
    cfg.repl.workload = Duration::from_secs(45);
    let p = Arc::clone(placed);
    cfg.repl.unit_learners = Some(UnitLearners(Arc::new(move |u: UnitId| {
        p.lock()
            .unwrap()
            .get(&u.0)
            .map(|s| s.iter().map(|r| r.node).collect())
            .unwrap_or_default()
    })));
    cfg
}

/// One planner round, as the controller's loop does it: the descriptors
/// (voters in a, standbys as placed), DC b's running nodes, residency; the
/// changes applied. Returns them.
fn round(
    topo: &DcTopology,
    d: &DcSim,
    placed: &Placed,
    cooling: &BTreeSet<u64>,
) -> Vec<StandbyChange> {
    let b = topo.engine_ids(1).to_vec();
    let mut p = placed.lock().unwrap();
    let descs: Vec<UnitDescriptor> = (0..TENANTS)
        .map(|i| {
            let t = tenant(i);
            UnitDescriptor {
                tenant: t,
                unit: Engine::unit_of_tenant(t).0,
                voters: topo.voters().to_vec(),
                home: topo.voters()[0],
                standby: p.get(&t).cloned().unwrap_or_default(),
                ..UnitDescriptor::default()
            }
        })
        .collect();
    let mut load: BTreeMap<u64, usize> = BTreeMap::new();
    for s in p.values().flatten() {
        *load.entry(s.node).or_default() += 1;
    }
    let inp = StandbyInputs {
        dcs: (0..TENANTS)
            .map(tenant)
            .filter(|t| *t != BLOCKED)
            .map(|t| (t, vec!["dc-b".to_owned()]))
            .collect(),
        not_allowed: BTreeSet::from([BLOCKED]),
        nodes: BTreeMap::from([(
            "dc-b".to_owned(),
            b.iter()
                .filter(|id| d.world().net().state(&name(**id)) == NodeState::Running)
                .map(|id| StandbyNode {
                    id: *id,
                    units: load.get(id).copied().unwrap_or(0),
                    bytes: 0,
                })
                .collect(),
        )]),
        cooling: cooling.clone(),
        max: 32,
    };
    let changes = units::standby_plan(&descs, &inp);
    for c in &changes {
        let (_, u) = c.unit();
        let desc = descs.iter().find(|x| x.unit == u).unwrap();
        p.insert(u, c.apply(desc));
    }
    changes
}

/// The invariants every round: at most one standby of a unit per node and
/// per DC, only in dc-b, none for the blocked tenant.
fn invariants(placed: &Placed) -> Result<(), String> {
    for (u, s) in placed.lock().unwrap().iter() {
        let nodes: BTreeSet<u64> = s.iter().map(|r| r.node).collect();
        if nodes.len() != s.len() || s.len() > 1 {
            return Err(format!("unit {u} has standbys {s:?}"));
        }
        if s.iter().any(|r| r.dc != "dc-b") {
            return Err(format!("unit {u} has a standby outside dc-b: {s:?}"));
        }
        if *u == BLOCKED && !s.is_empty() {
            return Err(format!("the blocked tenant's unit has standbys {s:?}"));
        }
    }
    Ok(())
}

/// Whether every allowed unit has its one standby in its leader's
/// configuration, caught up to `prev` (the leader's commit a round ago).
fn covered(d: &DcSim, placed: &Placed, prev: &BTreeMap<u64, u64>) -> bool {
    let p = placed.lock().unwrap();
    (0..TENANTS).map(tenant).filter(|t| *t != BLOCKED).all(|t| {
        let u = Engine::unit_of_tenant(t);
        let Some(s) = p.get(&u.0).and_then(|s| s.first()) else {
            return false;
        };
        let Some((_, learners, _)) = d.repl().unit_members(u) else {
            return false;
        };
        learners.contains(&s.node)
            && d.repl()
                .applied_on(s.node, u)
                .is_some_and(|a| a >= prev.get(&u.0).copied().unwrap_or(u64::MAX))
    })
}

/// SE2300: a split of a unit whose only learners are its standbys can cut
/// over. Checked with the cutover's own rule
/// (`units::membership_settled`) on each unit's membership in the sim, for
/// units whose learners are exactly their placed standbys; before SE2300 the
/// rule waited while any learner was there, so such a unit could never split.
fn cutover_ready(d: &DcSim, placed: &Placed) -> Result<usize, String> {
    let p = placed.lock().unwrap();
    let mut checked = 0;
    for t in (0..TENANTS).map(tenant) {
        let u = Engine::unit_of_tenant(t);
        let Some((_, learners, _)) = d.repl().unit_members(u) else {
            continue;
        };
        let s = p.get(&u.0).cloned().unwrap_or_default();
        let mut want: Vec<u64> = s.iter().map(|r| r.node).collect();
        let mut have = learners.clone();
        want.sort_unstable();
        have.sort_unstable();
        if have.is_empty() || have != want {
            continue;
        }
        let desc = UnitDescriptor {
            tenant: t,
            unit: u.0,
            standby: s,
            ..UnitDescriptor::default()
        };
        if !units::membership_settled(&learners, &[], Some(&desc)) {
            return Err(format!(
                "a split of unit {} could never cut over: its learners {learners:?} are its standbys",
                u.0
            ));
        }
        checked += 1;
    }
    Ok(checked)
}

fn commits(d: &DcSim) -> BTreeMap<u64, u64> {
    (0..TENANTS)
        .map(tenant)
        .filter_map(|t| {
            let u = Engine::unit_of_tenant(t);
            d.repl().unit_members(u).map(|(_, _, c)| (u.0, c))
        })
        .collect()
}

fn suite(name_: &str, faults: usize, seeds: u64) {
    let rounds_seen = Arc::new(Mutex::new(Vec::<u32>::new()));
    let r = Arc::clone(&rounds_seen);
    Sim::new(name_)
        .seeds(seeds)
        .max_time(Duration::from_secs(900))
        .run_with_faults(
            move |rng| DcSim::plan(rng, &config(faults, &Placed::default())),
            move |world, plan| {
                let r = Arc::clone(&r);
                async move {
                    let placed = Placed::default();
                    let cfg = config(faults, &placed);
                    let topo = DcTopology::new(&cfg);
                    let d = DcSim::start(&world, cfg).await;
                    let (d2, p2) = (Arc::clone(&d), Arc::clone(&placed));
                    let planner = world.spawn("standby planner", async move {
                        let mut changed: BTreeMap<u64, tokio::time::Instant> = BTreeMap::new();
                        let mut prev = BTreeMap::new();
                        let mut first: Option<u32> = None;
                        let mut cut_checked = 0usize;
                        // Rounds at 0 s, 10 s, ... through the 45 s workload.
                        for n in 0..=4u32 {
                            let now = tokio::time::Instant::now();
                            changed.retain(|_, at| now.duration_since(*at) < Duration::from_secs(60));
                            let cooling: BTreeSet<u64> = changed.keys().copied().collect();
                            for c in round(&topo, &d2, &p2, &cooling) {
                                changed.insert(c.unit().1, now);
                            }
                            invariants(&p2)?;
                            cut_checked += cutover_ready(&d2, &p2)?;
                            if first.is_none() && covered(&d2, &p2, &prev) {
                                first = Some(n);
                            }
                            prev = commits(&d2);
                            tokio::time::sleep(ROUND).await;
                        }
                        Ok::<(Option<u32>, usize), String>((first, cut_checked))
                    });
                    d.run(&plan).await;
                    let (first, cut_checked) = match planner.await.ok().flatten() {
                        Some(r) => r?,
                        None => (None, 0),
                    };
                    d.check().await?;
                    invariants(&placed)?;
                    world.record(format!("standby: covered at round {first:?}"));
                    if faults == 0 && cut_checked == 0 {
                        return Err("no unit's split cutover was checked with its standby".into());
                    }
                    if faults == 0 {
                        // Round n saw the standbys caught up to the commits
                        // of round n - 1: in place within n - 1 rounds.
                        match first {
                            Some(n) if n <= ROUNDS + 1 => r.lock().unwrap().push(n - 1),
                            other => {
                                return Err(format!(
                                    "standbys not all in place and caught up within {ROUNDS} rounds: {other:?}"
                                )
                                .into());
                            }
                        }
                    } else if let Some(n) = first {
                        r.lock().unwrap().push(n - 1);
                    }
                    Ok(())
                }
            },
        );
    let mut seen = rounds_seen.lock().unwrap().clone();
    seen.sort_unstable();
    let p50 = seen.get(seen.len() / 2).copied();
    eprintln!(
        "sim {name_}: {} covered runs, rounds to coverage p50 {p50:?} max {:?}",
        seen.len(),
        seen.last()
    );
}

#[test]
fn standby_coverage() {
    suite("standby_coverage", 0, 20);
}

#[test]
fn standby_under_faults() {
    suite("standby_under_faults", 6, 20);
}
