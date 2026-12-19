#![allow(clippy::unwrap_used, clippy::many_single_char_names)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::*;
use crate::Engine;
use crate::config::{EngineConfig, StoreKind};
use crate::keys::{KeyPrefix, kind, memcmp};
use crate::log::{Durability, SyncMode};
use crate::testutil::TempDir;
use crate::txn::{ReadMode, TxnOptions};

const T: u64 = 42;

fn cfg(dir: &std::path::Path) -> EngineConfig {
    let mut c = EngineConfig::new(dir);
    c.store = StoreKind::Rocks;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 64;
    c
}

fn key(shard: u32, object: u32, id: i32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard,
        object,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    memcmp::put_i32(&mut k, id);
    k
}

fn put(e: &Engine, k: Vec<u8>, v: &str) -> Result<()> {
    let mut t = e.begin(TxnOptions {
        durability: Some(Durability::Local),
        ..TxnOptions::default()
    })?;
    t.put(k, v.as_bytes().to_vec())?;
    let c = t.commit()?;
    c.wait()?;
    // Mirrored writes appear at apply.
    match c.log_ticket() {
        Some(l) => l.wait_applied(),
        None => Ok(()),
    }
}

fn del(e: &Engine, k: Vec<u8>) {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.delete(k).unwrap();
    t.commit().unwrap().wait().unwrap();
}

fn get(e: &Engine, k: &[u8]) -> Option<String> {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.get(k, ReadMode::Snapshot)
        .unwrap()
        .expect_ready()
        .unwrap()
        .map(|b| String::from_utf8(b.to_vec()).unwrap())
}

/// Waits until `unit` applied everything proposed so far.
fn settle(e: &Engine, t: &crate::log::Ticket) {
    t.wait().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while e.consensus().applied_index(t.unit()) < t.index() {
        assert!(
            std::time::Instant::now() < deadline,
            "apply didn't catch up"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn step(e: &Engine, unit: UnitId, cmd: &SplitCmd) {
    let t = e.propose_split(unit, cmd, Durability::Local).unwrap();
    settle(e, &t);
}

fn copy_all(e: &Engine, unit: UnitId, job: u64, max: usize) -> usize {
    let mut after = Vec::new();
    let mut n = 0;
    while let Some((from, to)) = e.next_split_chunk(unit, &after, max).unwrap() {
        step(
            e,
            unit,
            &SplitCmd::Chunk {
                job,
                from,
                to: to.clone(),
            },
        );
        after = to;
        n += 1;
    }
    n
}

fn cutover(e: &Engine, unit: UnitId, job: u64) {
    let t = e
        .propose_cutover(unit, job, vec![1], 0, Durability::Local)
        .unwrap();
    settle(e, &t);
}

fn target_of(spec: &SplitSpec, k: &[u8]) -> u32 {
    spec.route(entry_hash(k).unwrap())
}

/// SE2466: a tenant's reference unit is the unit of its last shard id,
/// told by its id alone: not the tenant's own unit, not a split's shard,
/// and never a reference unit of another tenant.
#[test]
fn the_reference_unit_is_read_off_its_id() {
    let r = reference_unit(T).expect("a tenant below the shard-unit limit has a reference unit");
    assert!(
        is_reference_unit(r),
        "the reference unit is marked by its id"
    );
    assert_eq!(shard_of_unit(r), Some((T, REFERENCE_SHARD)));
    assert_eq!(unit_tenant(r), T);
    assert_eq!(REFERENCE_SHARD, (1 << SHARD_BITS) - 1);
    assert!(!is_reference_unit(UnitId(T)), "the tenant's own unit");
    assert!(
        !is_reference_unit(shard_unit(T, 2).unwrap()),
        "a split's shard"
    );
    assert!(!is_reference_unit(
        shard_unit(T, REFERENCE_SHARD - 1).unwrap()
    ));
    assert_ne!(reference_unit(T + 1), Some(r), "one per tenant");
    assert_eq!(reference_unit(MAX_SHARDED_TENANT), None);
    // A key under the reference shard belongs to the reference unit.
    assert_eq!(crate::unit_of_key(&key(REFERENCE_SHARD, 9, 1)), r);
}

/// A reference job's copy as the gateway's runner does it (SE2560): each
/// of the source's newest rows written to the target by a transaction that
/// writes keys as given; the last copy's commit timestamp.
fn ref_copy(e: &Engine, from: u32, to: u32, object: u32, n: i32) -> u64 {
    let mut last = 0;
    for i in 0..n {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.set_unplaced();
        let v = t
            .get(&key(from, object, i), ReadMode::Snapshot)
            .unwrap()
            .expect_ready()
            .unwrap();
        match v {
            Some(v) => t.put(key(to, object, i), v.to_vec()).unwrap(),
            None => t.delete(key(to, object, i)).unwrap(),
        }
        let c = t.commit().unwrap();
        last = last.max(c.cts().0);
        c.wait().unwrap();
    }
    last
}

fn ref_cutover(e: &Engine, unit: UnitId, job: u64, copied: u64) {
    let t = e
        .propose_reference_cutover(unit, job, copied, Durability::Local)
        .unwrap();
    settle(e, &t);
}

/// SE2560, SE2561 (R3's engine side): the tenant's first reference table
/// gives birth to its reference unit by a split; a second joins the unit
/// that exists by a reference job in both units' logs (the table frozen on
/// its source until the cutover, reads older than the move 39424); it
/// leaves again (`REFERENCE = OFF`) and joins once more, which an abort
/// gives up, each with every row where it belongs.
#[test]
#[allow(clippy::too_many_lines)]
fn a_reference_table_joins_and_leaves_the_reference_unit() {
    const N: i32 = 300;
    let dir = TempDir::new("shards");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    let ru = reference_unit(T).unwrap();
    for i in 0..N {
        put(&e, key(0, 1, i), &format!("a{i}")).unwrap();
        put(&e, key(0, 2, i), &format!("b{i}")).unwrap();
    }
    // A join before the unit is born is refused at apply: the first
    // reference table makes it by a split.
    let early = SplitSpec::join(1, T, 2);
    let t = e
        .propose_split(tu, &SplitCmd::Build(early.clone()), Durability::Local)
        .unwrap();
    settle(&e, &t);
    assert!(
        e.split_states(tu).iter().all(|s| s.spec.job != early.job),
        "a join before the reference unit is born builds nothing"
    );
    let first = SplitSpec {
        job: 2,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![Target {
            lo: 0,
            shard: REFERENCE_SHARD,
        }],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(first.clone()));
    copy_all(&e, tu, 2, 1 << 20);
    cutover(&e, tu, 2);
    assert_eq!(
        e.object_map(T, 1).unwrap().ranges,
        vec![(0, REFERENCE_SHARD)]
    );
    assert_eq!(get(&e, &key(0, 1, 7)).as_deref(), Some("a7"));
    assert_eq!(get(&e, &key(REFERENCE_SHARD, 1, 7)).as_deref(), Some("a7"));
    // A second split into the reference shard is refused: it exists.
    let mut again = first.clone();
    again.job = 3;
    again.objects = vec![2];
    let t = e
        .propose_split(tu, &SplitCmd::Build(again), Durability::Local)
        .unwrap();
    settle(&e, &t);
    assert!(e.split_states(tu).iter().all(|s| s.spec.job != 3));

    // Table 2 joins.
    let join = SplitSpec::join(10, T, 2);
    assert_eq!(join.mode(), JobMode::Join);
    assert_eq!(join.reference_units(), vec![tu, ru]);
    step(&e, tu, &SplitCmd::Build(join.clone()));
    step(&e, ru, &SplitCmd::Build(join.clone()));
    assert!(
        e.split_states(ru)
            .iter()
            .any(|s| s.spec.job == join.job && s.receives())
    );
    // Frozen on the source: a write is refused (retryable) rather than
    // waited for, with waits off.
    e.shards().set_no_wait(true);
    let err = put(&e, key(0, 2, 1), "frozen").unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err}");
    assert!(err.to_string().contains("into its reference unit"), "{err}");
    e.shards().set_no_wait(false);
    // Table 1 (in the reference unit) and other tables take writes.
    put(&e, key(0, 1, 8), "a8'").unwrap();
    // The barrier: a reference job's chunk copies nothing.
    step(
        &e,
        tu,
        &SplitCmd::Chunk {
            job: join.job,
            from: Vec::new(),
            to: Vec::new(),
        },
    );
    assert_eq!(
        get(&e, &key(REFERENCE_SHARD, 2, 1)),
        None,
        "no copy at apply"
    );
    assert_eq!(e.reference_span_held(tu, join.job), None);
    // A view taken before the copy ended.
    let mut old = e.begin(TxnOptions::default()).unwrap();
    let _ = old.get(&key(0, 3, 0), ReadMode::Snapshot).unwrap();
    let copied = ref_copy(&e, 0, REFERENCE_SHARD, 2, N);
    ref_cutover(&e, tu, join.job, copied);
    ref_cutover(&e, ru, join.job, copied);
    let m = e.object_map(T, 2).unwrap();
    assert_eq!(m.ranges, vec![(0, REFERENCE_SHARD)]);
    assert_eq!(m.epoch, job_time(join.job));
    assert!(m.since_ts > 0);
    for i in [0, 1, 150, N - 1] {
        assert_eq!(get(&e, &key(0, 2, i)), Some(format!("b{i}")), "row {i}");
    }
    put(&e, key(0, 2, 5), "late").unwrap();
    assert_eq!(
        get(&e, &key(REFERENCE_SHARD, 2, 5)).as_deref(),
        Some("late")
    );
    let err = old
        .get(&key(0, 2, 1), ReadMode::Snapshot)
        .and_then(crate::store::Read::expect_ready)
        .unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMapChanged), "{err}");

    // Table 2 leaves (REFERENCE = OFF).
    let leave = SplitSpec::leave(20, T, 2);
    assert_eq!(leave.mode(), JobMode::Leave);
    assert_eq!(leave.reference_units(), vec![ru, tu]);
    step(&e, ru, &SplitCmd::Build(leave.clone()));
    step(&e, tu, &SplitCmd::Build(leave.clone()));
    e.shards().set_no_wait(true);
    let err = put(&e, key(0, 2, 1), "frozen").unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err}");
    assert!(
        err.to_string().contains("out of its reference unit"),
        "{err}"
    );
    e.shards().set_no_wait(false);
    step(
        &e,
        ru,
        &SplitCmd::Chunk {
            job: leave.job,
            from: Vec::new(),
            to: Vec::new(),
        },
    );
    let copied = ref_copy(&e, REFERENCE_SHARD, 0, 2, N);
    ref_cutover(&e, ru, leave.job, copied);
    ref_cutover(&e, tu, leave.job, copied);
    assert!(e.object_map(T, 2).is_none(), "home again");
    let home = e.placement_of(T, 2).unwrap();
    assert!(home.ranges.is_empty());
    assert_eq!(home.epoch, job_time(leave.job));
    assert!(home.since_ts >= m.since_ts);
    assert_eq!(get(&e, &key(0, 2, 5)).as_deref(), Some("late"));
    assert_eq!(get(&e, &key(0, 2, 6)).as_deref(), Some("b6"));
    put(&e, key(0, 2, 6), "home").unwrap();
    assert_eq!(get(&e, &key(0, 2, 6)).as_deref(), Some("home"));
    // Table 1 stays in the reference unit.
    assert_eq!(get(&e, &key(0, 1, 8)).as_deref(), Some("a8'"));

    // It joins once more (a retired state doesn't refuse it), and the job
    // is given up: nothing moved, the table takes writes at home.
    let rejoin = SplitSpec::join(30, T, 2);
    step(&e, tu, &SplitCmd::Build(rejoin.clone()));
    step(&e, ru, &SplitCmd::Build(rejoin.clone()));
    assert!(
        e.split_states(tu)
            .iter()
            .any(|s| s.spec.job == rejoin.job && s.phase == Phase::Building)
    );
    step(&e, ru, &SplitCmd::Abort { job: rejoin.job });
    step(&e, tu, &SplitCmd::Abort { job: rejoin.job });
    assert!(e.object_map(T, 2).is_none());
    put(&e, key(0, 2, 6), "after").unwrap();
    assert_eq!(get(&e, &key(0, 2, 6)).as_deref(), Some("after"));
    // Table 1's keys stayed in the reference unit throughout.
    assert_eq!(get(&e, &key(REFERENCE_SHARD, 1, 8)).as_deref(), Some("a8'"));
}

/// SE2560: a reference job's entries round-trip, under their own tag and
/// state version (unknown to older builds, written only once the cluster
/// version allows); its shape is checked.
#[test]
fn reference_jobs_encode_apart_and_validate() {
    let join = SplitSpec::join(77, T, 4);
    let leave = SplitSpec::leave(78, T, 4);
    for spec in [&join, &leave] {
        assert!(spec.is_reference());
        assert!(spec.validate().is_ok(), "{spec:?}");
        assert!(spec.target_units().is_empty(), "nothing is born");
        let c = SplitCmd::Build((*spec).clone());
        let bytes = c.encode();
        assert_eq!(bytes[0], 6, "a reference job's build has its own tag");
        assert_eq!(SplitCmd::decode(&bytes).unwrap(), c);
        let st = SourceState {
            shard: spec.sources[0],
            spec: (*spec).clone(),
            phase: Phase::Building,
            cut_ts: 0,
        };
        let enc = st.encode();
        assert_eq!(enc[0], 4, "a reference job's state has its own version");
        assert_eq!(SourceState::decode(&enc).unwrap(), st);
    }
    // A split's build keeps tag 1, and a tag that contradicts the job is
    // corrupt.
    let split = SplitSpec {
        job: 5,
        tenant: T,
        sources: vec![0],
        objects: vec![4],
        targets: vec![Target {
            lo: 0,
            shard: REFERENCE_SHARD,
        }],
        dist: Vec::new(),
    };
    assert!(
        split.validate().is_ok(),
        "the first reference table's split"
    );
    let mut b = SplitCmd::Build(split).encode();
    assert_eq!(b[0], 1);
    b[0] = 6;
    assert!(SplitCmd::decode(&b).is_err());
    let mut b = SplitCmd::Build(join.clone()).encode();
    b[0] = 1;
    assert!(SplitCmd::decode(&b).is_err());
    // Shapes refused.
    let mut two = join.clone();
    two.objects = vec![4, 5];
    assert!(two.validate().is_err(), "one table");
    let mut wrong = join.clone();
    wrong.targets[0].shard = 2;
    assert!(
        wrong.validate().is_err(),
        "shard 0 and the reference shard only"
    );
    let mut graph = join.clone();
    graph.objects = vec![rules::GRAPH_OBJECTS.start];
    assert!(graph.validate().is_err(), "SQL tables only");
    let out_of_ref = SplitSpec {
        job: 6,
        tenant: T,
        sources: vec![REFERENCE_SHARD],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 2 }],
        dist: Vec::new(),
    };
    let err = out_of_ref.validate().unwrap_err();
    assert!(
        err.to_string().contains("reference unit doesn't split"),
        "{err}"
    );
}

#[test]
fn ids_and_hash_are_frozen() {
    let u = shard_unit(T, 7).unwrap();
    assert_eq!(shard_of_unit(u), Some((T, 7)));
    assert_eq!(unit_tenant(u), T);
    assert_eq!(unit_tenant(UnitId(T)), T);
    assert_eq!(shard_unit(T, 0), None);
    assert_eq!(shard_unit(T, 1), None);
    assert_eq!(shard_unit(MAX_SHARDED_TENANT, 2), None);
    assert_eq!(shard_of_unit(UnitId(T)), None);
    assert_eq!(shard_of_unit(UnitId((1 << 62) | (T << 8) | 3)), None);
    assert_eq!(crate::unit_of_key(&key(0, 1, 1)), UnitId(T));
    assert_eq!(crate::unit_of_key(&key(1, 1, 1)), UnitId(T));
    assert_eq!(crate::unit_of_key(&key(9, 1, 1)), shard_unit(T, 9).unwrap());
    assert!(unit_data_range(UnitId(T)).contains(&key(1, 5, 5)));
    assert!(!unit_data_range(UnitId(T)).contains(&key(2, 5, 5)));
    assert!(unit_data_range(u).contains(&key(7, 5, 5)));
    assert_eq!(route_hash(b""), 0xf52a_15e9_a9b5_e89b);
    assert_eq!(route_hash(b"a"), 0x02c0_bdbf_4814_20f8);
    assert_eq!(route_hash(&42u32.to_be_bytes()), 0x8c04_0587_435b_2f1b);
    assert_eq!(route_hash(b"sprigdb"), 0xc041_6340_4c3b_1411);
    // The version suffix doesn't change a key's hash.
    let k = key(0, 1, 5);
    let v = keys::versioned(&k, keys::Ts(77));
    assert_eq!(entry_hash(&k), entry_hash(&v));
}

#[test]
fn commands_round_trip() {
    let spec = SplitSpec {
        job: 9,
        tenant: T,
        sources: vec![0],
        objects: vec![1, 3],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    for c in [
        SplitCmd::Build(spec.clone()),
        SplitCmd::Chunk {
            job: 9,
            from: vec![1, 2],
            to: vec![3],
        },
        SplitCmd::Cutover {
            job: 9,
            voters: vec![1, 2, 3],
            init_index: 5,
            cut_ts: 77,
        },
        SplitCmd::Abort { job: 9 },
    ] {
        assert_eq!(SplitCmd::decode(&c.encode()).unwrap(), c);
        assert_eq!(
            command_of(UnitId(T), &c.payload(UnitId(T))),
            Some(c.clone())
        );
        assert_eq!(command_of(UnitId(T + 1), &c.payload(UnitId(T))), None);
    }
    assert!(spec.validate().is_ok());
    let mut bad = spec.clone();
    bad.targets[1].shard = 0;
    assert!(bad.validate().is_err());
    let mut bad = spec;
    bad.targets[1].lo = 0;
    assert!(bad.validate().is_err());
}

/// The first split of a table out of the tenant's unit, under writes
/// before, during and after the build; then a split of one of its shards,
/// and a merge back.
#[test]
#[allow(clippy::too_many_lines)]
fn a_table_splits_out_of_its_tenant_and_merges_back() {
    let dir = TempDir::new("shards");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let born: Arc<Mutex<Vec<Born>>> = Arc::default();
    let b = Arc::clone(&born);
    let listen: BornListener = Arc::new(move |x: &Born| b.lock().unwrap().push(x.clone()));
    e.on_unit_born(&listen);
    let tu = UnitId(T);
    // Object 1 moves; object 2 stays in shard 0.
    for i in 0..400 {
        put(&e, key(0, 1, i), &format!("a{i}")).unwrap();
        put(&e, key(0, 2, i), &format!("b{i}")).unwrap();
    }
    let spec = SplitSpec {
        job: 1,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec.clone()));
    assert_eq!(e.split_state(tu).unwrap().phase, Phase::Building);
    // Writes during the build are mirrored: updates, deletes, new rows.
    for i in 0..100 {
        put(&e, key(0, 1, i), &format!("u{i}")).unwrap();
    }
    for i in 100..150 {
        del(&e, key(0, 1, i));
    }
    let chunks = copy_all(&e, tu, 1, 2_000);
    assert!(chunks > 3, "{chunks} chunks");
    for i in 400..450 {
        put(&e, key(0, 1, i), &format!("n{i}")).unwrap();
    }
    // The source's snapshot carries the targets' keys while it builds.
    let (ranges, _) = e.unit_ranges(tu).unwrap();
    assert_eq!(ranges.len(), 3);
    cutover(&e, tu, 1);
    assert_eq!(e.split_state(tu).unwrap().phase, Phase::Retired);
    assert_eq!(e.unit_ranges(tu).unwrap().0.len(), 1);
    // Born once, both targets.
    let units: Vec<UnitId> = born.lock().unwrap().iter().map(|b| b.unit).collect();
    assert_eq!(
        units,
        vec![shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap()]
    );
    // Every row is in the target its hash routes to, with its latest value,
    // and in no other.
    let (mut n2, mut n3) = (0, 0);
    for i in 0..450 {
        let src = key(0, 1, i);
        let want = get(&e, &src);
        let to = target_of(&spec, &src);
        let other = if to == 2 { 3 } else { 2 };
        assert_eq!(get(&e, &key(to, 1, i)), want, "row {i}");
        assert_eq!(get(&e, &key(other, 1, i)), None, "row {i} in both");
        if want.is_some() {
            if to == 2 { n2 += 1 } else { n3 += 1 }
        }
        assert_eq!(want.is_some(), !(100..150).contains(&i));
    }
    assert!(n2 > 100 && n3 > 100, "{n2} {n3}");
    // Object 2 stayed; nothing of it was copied.
    assert_eq!(get(&e, &key(0, 2, 7)).as_deref(), Some("b7"));
    assert_eq!(get(&e, &key(2, 2, 7)), None);
    assert_eq!(get(&e, &key(3, 2, 7)), None);
    // Writes into the retired span are refused (retryable, naming the
    // targets); writes to the targets and to object 2 go on.
    // A transaction writes the table's logical keys: they go to the new
    // shards now.
    put(&e, key(0, 1, 5), "late").unwrap();
    assert_eq!(get(&e, &key(0, 1, 5)).as_deref(), Some("late"));
    assert_eq!(
        get(&e, &key(target_of(&spec, &key(0, 1, 5)), 1, 5)).as_deref(),
        Some("late")
    );
    // A proposal that still writes the retired span itself is refused.
    let mut p = crate::log::payload::Payload::new();
    p.put(
        Cf::Data,
        &keys::versioned(&key(0, 1, 5), keys::Ts(u64::MAX >> 1)),
        b"\0stale",
    );
    let err = e
        .consensus()
        .propose(tu, p.into_bytes(), Durability::Local)
        .unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved));
    assert!(err.to_string().contains("was split"), "{err}");
    put(&e, key(target_of(&spec, &key(0, 1, 5)), 1, 5), "after").unwrap();
    put(&e, key(0, 2, 5), "stays").unwrap();

    // Split shard 2 (its own unit now) in two.
    let s2 = shard_unit(T, 2).unwrap();
    let spec2 = SplitSpec {
        job: 2,
        tenant: T,
        sources: vec![2],
        objects: vec![],
        targets: vec![
            Target { lo: 0, shard: 4 },
            Target {
                lo: 1 << 62,
                shard: 5,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, s2, &SplitCmd::Build(spec2.clone()));
    copy_all(&e, s2, 2, 1 << 20);
    cutover(&e, s2, 2);
    for i in 0..450 {
        let src = key(0, 1, i);
        if target_of(&spec, &src) != 2 {
            continue;
        }
        let want = get(&e, &key(2, 1, i));
        assert_eq!(
            get(&e, &key(target_of(&spec2, &src), 1, i)),
            want,
            "row {i}"
        );
    }

    // Merge 4 and 5 back into 6: both sources build, then cut over; 6 is
    // born at the second cutover.
    let (s4, s5) = (shard_unit(T, 4).unwrap(), shard_unit(T, 5).unwrap());
    let spec3 = SplitSpec {
        job: 3,
        tenant: T,
        sources: vec![4, 5],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: Vec::new(),
    };
    for u in [s4, s5] {
        step(&e, u, &SplitCmd::Build(spec3.clone()));
        copy_all(&e, u, 3, 4_000);
    }
    let before = born.lock().unwrap().len();
    cutover(&e, s4, 3);
    assert_eq!(
        born.lock().unwrap().len(),
        before,
        "born before both cut over"
    );
    cutover(&e, s5, 3);
    assert_eq!(
        born.lock().unwrap().last().unwrap().unit,
        shard_unit(T, 6).unwrap()
    );
    for i in 0..450 {
        let src = key(0, 1, i);
        if target_of(&spec, &src) != 2 {
            continue;
        }
        assert_eq!(get(&e, &key(6, 1, i)), get(&e, &key(2, 1, i)), "row {i}");
    }
}

#[test]
fn an_aborted_split_leaves_nothing_and_a_reopen_keeps_building() {
    let dir = TempDir::new("shards-abort");
    let tu = UnitId(T);
    let spec = SplitSpec {
        job: 7,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    {
        let e = Engine::open(cfg(dir.path())).unwrap();
        for i in 0..50 {
            put(&e, key(0, 1, i), "x").unwrap();
        }
        step(&e, tu, &SplitCmd::Build(spec.clone()));
        copy_all(&e, tu, 7, 300);
    }
    // Reopened: the build is known again, and writes are still mirrored.
    let e = Engine::open(cfg(dir.path())).unwrap();
    assert_eq!(e.split_state(tu).unwrap().phase, Phase::Building);
    put(&e, key(0, 1, 3), "y").unwrap();
    let k = key(0, 1, 3);
    assert_eq!(
        get(&e, &key(target_of(&spec, &k), 1, 3)).as_deref(),
        Some("y")
    );
    step(&e, tu, &SplitCmd::Abort { job: 7 });
    assert!(e.split_state(tu).is_none());
    for i in 0..50 {
        assert_eq!(get(&e, &key(2, 1, i)), None);
        assert_eq!(get(&e, &key(3, 1, i)), None);
        assert!(get(&e, &key(0, 1, i)).is_some());
    }
    // The source takes writes again.
    put(&e, key(0, 1, 3), "z").unwrap();
    assert_eq!(get(&e, &key(0, 1, 3)).as_deref(), Some("z"));
}

/// SE2330: an abort that comes before the job's build (a start that gave
/// up while its build was still on its way) marks the job, so the late
/// build is skipped, after a reopen too; a second abort changes nothing,
/// and another job still builds.
#[test]
fn a_build_that_arrives_after_its_jobs_abort_is_skipped() {
    let dir = TempDir::new("shards-late-build");
    let tu = UnitId(T);
    let spec = |job| SplitSpec {
        job,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    {
        let e = Engine::open(cfg(dir.path())).unwrap();
        for i in 0..20 {
            put(&e, key(0, 1, i), "x").unwrap();
        }
        step(&e, tu, &SplitCmd::Abort { job: 7 });
        step(&e, tu, &SplitCmd::Build(spec(7)));
        assert!(
            e.split_state(tu).is_none(),
            "a late build of an aborted job"
        );
        step(&e, tu, &SplitCmd::Abort { job: 7 });
        assert!(e.split_state(tu).is_none());
    }
    let e = Engine::open(cfg(dir.path())).unwrap();
    step(&e, tu, &SplitCmd::Build(spec(7)));
    assert!(e.split_state(tu).is_none(), "after a reopen");
    put(&e, key(0, 1, 3), "y").unwrap();
    assert_eq!(get(&e, &key(0, 1, 3)).as_deref(), Some("y"));
    // Another job builds as before.
    step(&e, tu, &SplitCmd::Build(spec(8)));
    assert_eq!(e.split_state(tu).unwrap().spec.job, 8);
    assert_eq!(e.split_state(tu).unwrap().phase, Phase::Building);
}

/// A write into the span that arrives while the cutover is on its way
/// waits for it, then is refused.
#[test]
fn a_write_during_the_cutover_waits_then_is_refused() {
    let dir = TempDir::new("shards-fence");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    put(&e, key(0, 1, 1), "x").unwrap();
    let spec = SplitSpec {
        job: 4,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![Target { lo: 0, shard: 2 }],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, 4, 1 << 20);
    // Hold the fence closed (as if the cutover's commit were slow): a
    // writer blocks until the fence lifts.
    let r = e
        .shards()
        .fenced_propose(tu, 4, &|| false, &|| None, || Ok(()));
    assert!(r.is_ok());
    assert!(e.cutover_pending(tu));
    let e2 = e.clone();
    let h = std::thread::spawn(move || {
        let t0 = std::time::Instant::now();
        let r = put(&e2, key(0, 1, 2), "w");
        (r.is_ok(), t0.elapsed())
    });
    std::thread::sleep(Duration::from_millis(150));
    assert!(!h.is_finished(), "the write didn't wait for the fence");
    // Writes outside the span aren't held, in another unit or the same
    // one: the held write waits before it takes its unit's latch or a
    // commit timestamp.
    put(&e, key(5, 1, 1), "elsewhere").unwrap();
    put(&e, key(0, 2, 1), "other").unwrap();
    assert!(!h.is_finished());
    e.lift_cutover_fence(tu);
    let (ok, waited) = h.join().unwrap();
    assert!(ok, "the write after a lifted fence goes through");
    assert!(waited >= Duration::from_millis(100));
}

/// SE1663: an index backfill's entries land as versions at the backfill's
/// timestamp: visible when nothing newer is there, under a newer version
/// or delete of the same key, idempotent, refused when the unit's split
/// An ingest at a snapshot taken on a node whose clock is ahead of this
/// one's (step 4: the source shard's leader): once it applies, a read view
/// opened here sees its entries, a later commit here is above them, and the
/// unit's highest applied timestamp counts them (found by `sim_ddl`: a roll
/// back's delete read below the entries and left them behind).
#[test]
fn an_ingest_ahead_of_this_nodes_clock_moves_the_clock_past_it() {
    let d = TempDir::new("ingest-ahead");
    let e = Engine::open(cfg(d.path())).unwrap();
    let unit = Engine::unit_of_tenant(T);
    let now = e.txn_shared().visible_ts();
    // Ten seconds ahead of this node.
    let at = crate::keys::Ts::from_parts(now.physical_ms() + 10_000, 0).0;
    let t = e
        .propose_ingest(
            unit,
            78,
            at,
            0,
            vec![(key(0, 6, 9), b"ahead".to_vec())],
            Durability::Local,
        )
        .unwrap();
    settle(&e, &t);
    assert!(e.txn_shared().visible_ts().0 >= at, "views see the entries");
    assert_eq!(get(&e, &key(0, 6, 9)).as_deref(), Some("ahead"));
    assert!(e.applied_max_ts().0 >= at, "the unit's highest timestamp");
    let mut w = e
        .begin(TxnOptions {
            durability: Some(Durability::Local),
            ..TxnOptions::default()
        })
        .unwrap();
    w.delete(key(0, 6, 9)).unwrap();
    let c = w.commit().unwrap();
    c.wait().unwrap();
    assert!(c.cts().0 > at, "a later commit is above the entries");
    assert_eq!(get(&e, &key(0, 6, 9)), None, "and its delete hides them");
}

/// epoch moved.
#[test]
fn an_ingest_writes_versions_at_its_timestamp_under_newer_ones() {
    let d = TempDir::new("ingest");
    let e = Engine::open(cfg(d.path())).unwrap();
    let unit = Engine::unit_of_tenant(T);
    let commit = |k: Vec<u8>, v: Option<&str>| {
        let mut t = e
            .begin(TxnOptions {
                durability: Some(Durability::Local),
                ..TxnOptions::default()
            })
            .unwrap();
        match v {
            Some(v) => t.put(k, v.as_bytes().to_vec()).unwrap(),
            None => t.delete(k).unwrap(),
        }
        let c = t.commit().unwrap();
        c.wait().unwrap();
        c.cts().0
    };
    let at = commit(key(0, 5, 1), Some("row"));
    // Written after the backfill's timestamp: a live entry and a delete.
    commit(key(0, 6, 2), Some("live"));
    commit(key(0, 6, 3), Some("gone"));
    commit(key(0, 6, 3), None);
    assert_eq!(e.split_epoch(unit), 0);
    let entries = vec![
        (key(0, 6, 1), b"one".to_vec()),
        (key(0, 6, 2), b"old".to_vec()),
        (key(0, 6, 3), b"old".to_vec()),
    ];
    for _ in 0..2 {
        // Twice: idempotent.
        let t = e
            .propose_ingest(unit, 77, at, 0, entries.clone(), Durability::Local)
            .unwrap();
        settle(&e, &t);
    }
    assert_eq!(get(&e, &key(0, 6, 1)).as_deref(), Some("one"));
    assert_eq!(
        get(&e, &key(0, 6, 2)).as_deref(),
        Some("live"),
        "under the newer version"
    );
    assert_eq!(get(&e, &key(0, 6, 3)), None, "under the newer delete");
    let err = e
        .propose_ingest(unit, 77, at, 9, entries, Durability::Local)
        .unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardBusy));
    // The command's bytes.
    let c = SplitCmd::Ingest {
        job: 77,
        at_ts: at,
        split_epoch: 3,
        entries: vec![(vec![1, 2], vec![3]), (vec![], vec![4, 5])],
    };
    assert_eq!(SplitCmd::decode(&c.encode()).unwrap(), c);
    assert_eq!(c.job(), 77);
    // Step 4: entries grouped by the unit each lands in, units in id order,
    // keys of an unsharded object staying in the tenant's unit.
    let groups = e.ingest_groups(
        T,
        vec![
            (key(3, 6, 1), b"a".to_vec()),
            (key(0, 6, 2), b"b".to_vec()),
            (key(3, 6, 4), b"c".to_vec()),
            (key(1, 6, 5), b"d".to_vec()),
        ],
    );
    let units: Vec<(UnitId, usize)> = groups.iter().map(|g| (g.unit, g.entries.len())).collect();
    assert_eq!(units, vec![(unit, 2), (shard_unit(T, 3).unwrap(), 2)]);
    assert!(groups.iter().all(|g| g.split_epoch == 0));
    assert_eq!(groups[1].entries[1], (key(3, 6, 4), b"c".to_vec()));
}

#[test]
fn a_restore_into_another_tenant_moves_split_values() {
    let spec = SplitSpec {
        job: 4,
        tenant: T,
        sources: vec![0],
        objects: vec![21],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    let st = SourceState {
        spec: spec.clone(),
        shard: 0,
        phase: Phase::Retired,
        cut_ts: 99,
    };
    let moved = retenant_value(b"split/4", &st.encode(), T, 9).unwrap();
    let back = SourceState::decode(&moved).unwrap();
    assert_eq!(back.spec.tenant, 9);
    assert_eq!(
        back.spec.target_units(),
        vec![shard_unit(9, 2).unwrap(), shard_unit(9, 3).unwrap()]
    );
    assert_eq!(
        (back.shard, back.phase, back.cut_ts),
        (0, Phase::Retired, 99)
    );
    let build = retenant_value(SPLIT_CMD, &SplitCmd::Build(spec).encode(), T, 9).unwrap();
    let SplitCmd::Build(s) = SplitCmd::decode(&build).unwrap() else {
        panic!("not a build");
    };
    assert_eq!(s.tenant, 9);
    let chunk = SplitCmd::Chunk {
        job: 4,
        from: key(0, 21, 1),
        to: key(0, 21, 9),
    };
    let moved = retenant_value(SPLIT_CMD, &chunk.encode(), T, 9).unwrap();
    let SplitCmd::Chunk { from, to, .. } = SplitCmd::decode(&moved).unwrap() else {
        panic!("not a chunk");
    };
    assert_eq!(&from[..8], &9u64.to_be_bytes());
    assert_eq!(&to[..8], &9u64.to_be_bytes());
    assert_eq!(&from[8..], &key(0, 21, 1)[8..]);
    // An index backfill's entries (SE1663) move with their keys.
    let ingest = SplitCmd::Ingest {
        job: 6,
        at_ts: 50,
        split_epoch: 4,
        entries: vec![(key(0, 21, 3), b"v".to_vec())],
    };
    let moved = retenant_value(SPLIT_CMD, &ingest.encode(), T, 9).unwrap();
    let SplitCmd::Ingest { entries, .. } = SplitCmd::decode(&moved).unwrap() else {
        panic!("not an ingest");
    };
    assert_eq!(&entries[0].0[..8], &9u64.to_be_bytes());
    assert_eq!(&entries[0].0[8..], &key(0, 21, 3)[8..]);
    assert_eq!(entries[0].1, b"v");
    // Other fields, and the same tenant, are left alone.
    assert!(retenant_value(b"born", b"x", T, 9).is_none());
    assert!(retenant_value(b"split/4", &st.encode(), T, T).is_none());
}

/// A restore through the log (SE1685): a retired split's state, moved to
/// another tenant and written as a plain key through that tenant's unit's
/// log, becomes the unit's split state on apply, so the sharded table's
/// keys route to the new tenant's shard units; removing the states (a
/// restore's first entry) forgets them. Only a retired state is carried.
#[test]
fn a_split_state_written_through_the_log_routes_the_table() {
    let dir = TempDir::new("shards-restore");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..50 {
        put(&e, key(0, 1, i), &format!("a{i}")).unwrap();
    }
    let spec = SplitSpec {
        job: 1,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec.clone()));
    let building = e.split_state(tu).unwrap().encode();
    assert!(!restore_carries(tu, &split_key(tu, 1), &building));
    copy_all(&e, tu, 1, 2_000);
    cutover(&e, tu, 1);
    let retired = e.split_state(tu).unwrap();
    assert_eq!(retired.phase, Phase::Retired);
    assert!(restore_carries(tu, &split_key(tu, 1), &retired.encode()));
    assert!(!restore_carries(
        tu,
        &keys::unit_meta_key(T, BORN),
        &retired.encode()
    ));
    // Tenant 9 gets the state as a plain write, as a restore writes it.
    let (to, nu) = (9u64, UnitId(9));
    let moved = retenant_value(b"split/x", &retired.encode(), T, to).unwrap();
    let logical = |i: i32| {
        let mut k = key(0, 1, i);
        k[..8].copy_from_slice(&to.to_be_bytes());
        k
    };
    assert!(e.shards().place(&logical(7)).is_none());
    let mut p = crate::log::Payload::new();
    p.put(Cf::Data, &split_key(nu, 1), &moved);
    let t = e
        .consensus()
        .propose(nu, p.into_bytes(), Durability::Local)
        .unwrap();
    settle(&e, &t);
    assert_eq!(e.split_state(nu).unwrap().spec.tenant, to);
    for i in 0..50 {
        let k = logical(i);
        let shard = target_of(&spec, &key(0, 1, i));
        assert_eq!(e.shards().place(&k), Some(with_shard(&k, shard)), "row {i}");
    }
    // The states removed: the table isn't sharded there any more.
    let r = split_states_range(nu);
    let mut p = crate::log::Payload::new();
    p.delete_range(Cf::Data, &r.start, r.end.as_deref().unwrap_or_default());
    let t = e
        .consensus()
        .propose(nu, p.into_bytes(), Durability::Local)
        .unwrap();
    settle(&e, &t);
    assert!(e.split_state(nu).is_none());
    assert!(e.shards().place(&logical(7)).is_none());
}

// ----- distribution keys and table groups (N2P-12, SE1617) -----------------

fn key2(shard: u32, object: u32, w: i32, id: i32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard,
        object,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    memcmp::put_i32(&mut k, w);
    memcmp::put_i32(&mut k, id);
    k
}

fn by_w() -> DistKey {
    DistKey {
        cols: vec![crate::keys::typed::KeyColumn::new(
            crate::row::ColumnType::Int {
                bytes: 4,
                unsigned: false,
            },
        )],
    }
}

#[test]
fn distribution_keys_round_trip_and_old_records_still_read() {
    use crate::keys::collation::Collation;
    use crate::keys::typed::KeyColumn;
    use crate::row::ColumnType;
    let mut text = KeyColumn::new(ColumnType::VarChar {
        chars: 40,
        collation: Collation::all()[Collation::all().len() - 1],
    });
    text.nullable = true;
    text.desc = true;
    text.prefix = Some(10);
    let spec = SplitSpec {
        job: 11,
        tenant: T,
        sources: vec![0],
        objects: vec![1, 3],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: vec![
            (1, Placement::Dist(by_w())),
            (
                3,
                Placement::Dist(DistKey {
                    cols: vec![by_w().cols[0], text],
                }),
            ),
        ],
    };
    let c = SplitCmd::Build(spec.clone());
    assert_eq!(SplitCmd::decode(&c.encode()).unwrap(), c);
    // A command without distribution keys is the same bytes as before.
    let mut plain = spec.clone();
    plain.dist.clear();
    let old = SplitCmd::Build(plain.clone()).encode();
    let mut e = Enc(Vec::new());
    e.u8(1);
    e.spec(&plain);
    assert_eq!(old, e.0);
    // Source states: version 1 without keys (as before), 2 with them.
    for sp in [plain, spec] {
        let st = SourceState {
            spec: sp.clone(),
            shard: 0,
            phase: Phase::Retired,
            cut_ts: 9,
        };
        let b = st.encode();
        assert_eq!(b[0], if sp.dist.is_empty() { 1 } else { 2 });
        assert_eq!(SourceState::decode(&b).unwrap(), st);
    }
    // Every collation round-trips by name: names are unique.
    let names: std::collections::HashSet<&str> =
        Collation::all().iter().map(|c| c.name()).collect();
    assert_eq!(names.len(), Collation::all().len());
}

#[test]
fn a_distribution_key_hashes_its_leading_columns_only() {
    let d = by_w();
    // Stored keys carry a version suffix; writes are placed by their
    // logical keys, which hash the same.
    let stored = |k: Vec<u8>| keys::versioned(&k, keys::Ts(77));
    let a = stored(key2(0, 1, 7, 1));
    let b = stored(key2(0, 1, 7, 99));
    let c = stored(key2(0, 1, 8, 1));
    assert_eq!(entry_hash_by(&a, Some(&d)), entry_hash_by(&b, Some(&d)));
    assert_ne!(entry_hash_by(&a, Some(&d)), entry_hash_by(&c, Some(&d)));
    for (l, s) in [(key2(0, 1, 7, 1), &a), (key2(0, 1, 8, 1), &c)] {
        assert_eq!(logical_hash_by(&l, Some(&d)), entry_hash_by(s, Some(&d)));
        assert_eq!(logical_hash_by(&l, None), entry_hash(s));
    }
    // Without one (or for an index entry) the whole key places it.
    assert_eq!(entry_hash_by(&a, None), entry_hash(&a));
    let mut ix = a.clone();
    ix[16] = kind::SECONDARY;
    assert_eq!(entry_hash_by(&ix, Some(&d)), entry_hash(&ix));
    // A key too short for its columns falls back to the whole key.
    let short = key(0, 1, 7);
    assert_eq!(
        entry_hash_by(
            &short,
            Some(&DistKey {
                cols: vec![d.cols[0], d.cols[0], d.cols[0]]
            })
        ),
        entry_hash(&short)
    );
    assert!(d.same_domain(&by_w()));
    assert!(!d.same_domain(&DistKey { cols: Vec::new() }));
}

/// Two tables split together by the same distribution key (a table group):
/// every row of one key value, in both tables, lands in one shard; writes
/// after the cutover go there too.
#[test]
fn a_table_group_splits_by_its_distribution_key() {
    let dir = TempDir::new("shards-dist");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for w in 0..16 {
        for id in 0..12 {
            put(&e, key2(0, 1, w, id), &format!("o{w}.{id}")).unwrap();
            put(&e, key2(0, 3, w, id), &format!("l{w}.{id}")).unwrap();
        }
    }
    let spec = SplitSpec {
        job: 21,
        tenant: T,
        sources: vec![0],
        objects: vec![1, 3],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 62,
                shard: 3,
            },
            Target {
                lo: 1 << 63,
                shard: 4,
            },
        ],
        dist: vec![(1, Placement::Dist(by_w())), (3, Placement::Dist(by_w()))],
    };
    step(&e, tu, &SplitCmd::Build(spec.clone()));
    // A write during the build is mirrored by the same rule.
    put(&e, key2(0, 3, 5, 500), "during").unwrap();
    copy_all(&e, tu, 21, 2_000);
    cutover(&e, tu, 21);
    let map1 = e.object_map(T, 1).unwrap();
    assert_eq!(map1.dist(), Some(&by_w()));
    assert_eq!(e.object_map(T, 3).unwrap().dist(), Some(&by_w()));
    let shard_of = |object: u32, w: i32, id: i32| -> u32 {
        let hits: Vec<u32> = [2, 3, 4]
            .into_iter()
            .filter(|s| get(&e, &key2(*s, object, w, id)).is_some())
            .collect();
        assert_eq!(hits.len(), 1, "object {object} row ({w},{id}) in {hits:?}");
        hits[0]
    };
    let mut used = std::collections::BTreeSet::new();
    for w in 0..16 {
        let s = shard_of(1, w, 0);
        used.insert(s);
        for id in 0..12 {
            assert_eq!(shard_of(1, w, id), s, "orders of w={w}");
            assert_eq!(shard_of(3, w, id), s, "lines of w={w} with their orders");
        }
    }
    assert_eq!(shard_of(3, 5, 500), shard_of(1, 5, 0));
    assert!(used.len() > 1, "the group spread over shards: {used:?}");
    // After the cutover, a transaction's logical writes go by the same key.
    put(&e, key2(0, 1, 9, 77), "new").unwrap();
    put(&e, key2(0, 3, 9, 78), "new").unwrap();
    assert_eq!(shard_of(1, 9, 77), shard_of(1, 9, 0));
    assert_eq!(shard_of(3, 9, 78), shard_of(1, 9, 0));
    assert_eq!(get(&e, &key2(0, 1, 9, 77)).as_deref(), Some("new"));
    // Every warehouse's new rows, not only one: a write is placed by its
    // logical key, which has no version suffix to strip.
    for w in 0..16 {
        put(&e, key2(0, 1, w, 900), "late").unwrap();
        assert_eq!(
            shard_of(1, w, 900),
            shard_of(1, w, 0),
            "a late order of w={w}"
        );
    }
}

// ----- placement rules (SE1645) and Redis hash slots (SE1646) ---------------

const REDIS_DB0: u32 = keys::REDIS_OBJECTS.start;

/// A Redis database's entry: `prefix(kind, index) | user`.
fn rkey(kind: u8, index: u16, user: &[u8]) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard: 0,
        object: REDIS_DB0,
        kind,
        index,
    }
    .to_vec();
    k.extend_from_slice(user);
    k
}

fn rstr(s: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    memcmp::put_bytes(&mut v, s);
    v
}

/// The metadata entry of Redis key `key`.
fn rmeta(key: &[u8]) -> Vec<u8> {
    rkey(b'M', 0, &rstr(key))
}

/// An element entry of collection `uid`.
fn relem(uid: u64, field: &[u8]) -> Vec<u8> {
    let mut u = uid.to_be_bytes().to_vec();
    u.extend_from_slice(&rstr(field));
    rkey(b'E', 0, &u)
}

#[test]
fn redis_slots_match_redis_cluster() {
    // Values `CLUSTER KEYSLOT` answers (Redis Cluster's documented CRC16).
    assert_eq!(redis_slot(b"foo"), 12_182);
    assert_eq!(redis_slot(b"bar"), 5_061);
    assert_eq!(redis_slot(b"hello"), 866);
    assert_eq!(redis_slot(b""), 0);
    // A hash tag places keys together; an empty tag is no tag.
    assert_eq!(
        redis_slot(b"{user1000}.following"),
        redis_slot(b"{user1000}.followers")
    );
    assert_eq!(redis_slot(b"{user1000}.x"), redis_slot(b"user1000"));
    assert_eq!(redis_slot(b"foo{}{bar}"), redis_slot(b"foo{}{bar}"));
    assert_ne!(redis_slot(b"foo{}{bar}"), redis_slot(b"bar"));
    assert_eq!(redis_slot(b"foo{{bar}}zap"), redis_slot(b"{bar"));
    assert_eq!(redis_slot(b"foo{bar}{zap}"), redis_slot(b"bar"));
    for s in [0u16, 1, 866, 16_383] {
        assert_eq!(rules::slot_of_hash(rules::slot_hash(s)), s);
        assert_eq!(rules::slot_of_hash(rules::slot_hash(s) + (1 << 49)), s);
    }
}

#[test]
fn a_redis_entry_is_placed_by_its_keys_slot() {
    let r = Placement::RedisSlot;
    let h = |k: &[u8]| r.hash(k).unwrap();
    let slot = |k: &[u8]| rules::slot_hash(redis_slot(k));
    // Metadata, scan index, expiry and hash-due entries: the key's slot.
    assert_eq!(h(&rmeta(b"foo")), slot(b"foo"));
    let mut scan = 0xdead_beef_u64.to_be_bytes().to_vec();
    scan.extend_from_slice(&rstr(b"{u1}.a"));
    assert_eq!(h(&rkey(b'M', 1, &scan)), slot(b"u1"));
    for index in [0, 1] {
        let mut x = 1_700_000_000_000_u64.to_be_bytes().to_vec();
        x.extend_from_slice(&rstr(b"bar"));
        assert_eq!(h(&rkey(b'X', index, &x)), slot(b"bar"));
    }
    // A key with a zero byte reads back whole.
    assert_eq!(h(&rmeta(b"a\0b")), slot(b"a\0b"));
    // Elements, score entries and dead uids: the uid's slot.
    let uid = rules::slotted_uid(77, redis_slot(b"foo"));
    assert_eq!(h(&relem(uid, b"f1")), slot(b"foo"));
    assert_eq!(h(&rkey(b'Z', 0, &uid.to_be_bytes())), slot(b"foo"));
    assert_eq!(h(&rkey(b'M', 3, &uid.to_be_bytes())), slot(b"foo"));
    // A uid from before slots: by its own hash, the same every time.
    assert_eq!(h(&relem(5, b"a")), h(&relem(5, b"zzz")));
    assert_eq!(h(&relem(5, b"a")), route_hash(&5u64.to_be_bytes()));
    // The counter, scripts and anything unreadable: slot 0.
    assert_eq!(h(&rkey(b'C', 0, &[3])), 0);
    assert_eq!(h(&rkey(b'A', 0, &rstr(b"sha"))), 0);
    assert_eq!(h(&rkey(b'M', 0, b"\x01\x02")), 0);
    // One collection's range is whole; a wider one isn't.
    let one = (
        rkey(b'E', 0, &uid.to_be_bytes()),
        rkey(b'E', 0, &(uid + 1).to_be_bytes()),
    );
    assert_eq!(r.range_hash(&one.0, &one.1), Some(slot(b"foo")));
    assert_eq!(r.range_hash(&relem(uid, b"m"), &one.1), Some(slot(b"foo")));
    assert_eq!(
        r.range_hash(&one.0, &rkey(b'E', 0, &(uid + 2).to_be_bytes())),
        None
    );
    assert_eq!(r.range_hash(&rmeta(b"a"), &rmeta(b"b")), None);
    // The rule only fits Redis databases, and they need it.
    assert!(rules::fits(REDIS_DB0, Some(&r)));
    assert!(!rules::fits(REDIS_DB0, None));
    assert!(!rules::fits(1, Some(&r)));
    assert!(rules::fits(1, None));
    assert_eq!(
        rules::default_rule(REDIS_DB0 + 3),
        Some(Placement::RedisSlot)
    );
    assert_eq!(rules::default_rule(1), None);
}

fn redis_spec(job: u64) -> SplitSpec {
    SplitSpec {
        job,
        tenant: T,
        sources: vec![0],
        objects: vec![REDIS_DB0],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: rules::slot_hash(8_192),
                shard: 3,
            },
        ],
        dist: vec![(REDIS_DB0, Placement::RedisSlot)],
    }
}

#[test]
fn rules_round_trip_and_need_the_newer_records() {
    let spec = redis_spec(5);
    spec.validate().unwrap();
    let c = SplitCmd::Build(spec.clone());
    assert_eq!(SplitCmd::decode(&c.encode()).unwrap(), c);
    let st = SourceState {
        spec: spec.clone(),
        shard: 0,
        phase: Phase::Building,
        cut_ts: 0,
    };
    let b = st.encode();
    assert_eq!(b[0], 3);
    assert_eq!(SourceState::decode(&b).unwrap(), st);
    // A distribution key and a model rule in one record.
    let mut both = spec.clone();
    both.objects.push(1);
    both.dist.insert(0, (1, Placement::Dist(by_w())));
    let c = SplitCmd::Build(both.clone());
    assert_eq!(SplitCmd::decode(&c.encode()).unwrap(), c);
    // A Redis database without its rule, or a table with it, is refused.
    let mut bare = spec.clone();
    bare.dist.clear();
    assert!(bare.validate().is_err());
    let mut wrong = spec;
    wrong.objects = vec![1];
    wrong.dist = vec![(1, Placement::RedisSlot)];
    assert!(wrong.validate().is_err());
    // A restore into another tenant keeps the rule.
    let moved = retenant_value(b"split/5", &b, T, T + 1).unwrap();
    let st2 = SourceState::decode(&moved).unwrap();
    assert_eq!(st2.spec.tenant, T + 1);
    assert_eq!(st2.spec.dist, vec![(REDIS_DB0, Placement::RedisSlot)]);
}

/// A Redis database split by slot: each key's entries, and its collection's
/// elements, land in the shard holding its slot; a collection's range reads
/// from that shard alone; writes after the cutover follow the same rule.
#[test]
fn a_shard_job_places_a_redis_entry_by_slot_without_the_map() {
    // A replica that applies a shard's job before the tenant unit's log
    // gave it the database's map (each unit replays on its own after a
    // restart) still places every entry by its slot: the job's copy and
    // mirror agree on every replica.
    let dir = TempDir::new("shards-redis-nomap");
    let e = Engine::open(cfg(dir.path())).unwrap();
    assert!(e.object_map(T, REDIS_DB0).is_none());
    let spec = SplitSpec {
        job: 41,
        tenant: T,
        sources: vec![2],
        objects: Vec::new(),
        targets: vec![
            Target { lo: 0, shard: 4 },
            Target {
                lo: 1 << 62,
                shard: 5,
            },
        ],
        dist: Vec::new(),
    };
    for i in 0..64 {
        let name = format!("k{i}").into_bytes();
        let slot = redis_slot(&name);
        let k = keys::versioned(&with_shard(&rmeta(&name), 2), keys::Ts(7));
        assert_eq!(
            e.shards().hash_in(&spec, &k),
            Some(rules::slot_hash(slot)),
            "metadata of {name:?}"
        );
        let uid = rules::slotted_uid(i + 1, slot);
        let el = keys::versioned(&with_shard(&relem(uid, b"f"), 2), keys::Ts(7));
        assert_eq!(e.shards().hash_in(&spec, &el), Some(rules::slot_hash(slot)));
    }
}

#[test]
fn a_redis_database_splits_by_hash_slot() {
    let dir = TempDir::new("shards-redis");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    let names: Vec<Vec<u8>> = (0..64).map(|i| format!("k{i}").into_bytes()).collect();
    for (i, n) in names.iter().enumerate() {
        put(&e, rmeta(n), "m").unwrap();
        let uid = rules::slotted_uid(i as u64 + 1, redis_slot(n));
        for f in 0..3 {
            put(&e, relem(uid, format!("f{f}").as_bytes()), "v").unwrap();
        }
    }
    let spec = redis_spec(31);
    step(&e, tu, &SplitCmd::Build(spec.clone()));
    put(&e, rmeta(b"{k1}.during"), "d").unwrap();
    copy_all(&e, tu, 31, 2_000);
    cutover(&e, tu, 31);
    let map = e.object_map(T, REDIS_DB0).unwrap();
    assert_eq!(map.rule, Some(Placement::RedisSlot));
    put(&e, rmeta(b"{k2}.after"), "a").unwrap();
    let shard_of_slot = |s: u16| if s < 8_192 { 2 } else { 3 };
    let in_shard = |k: &[u8], s: u32| {
        let st = e.store();
        let p = with_shard(k, s);
        let mut it = st.iter(Cf::Data, IterOpts::default());
        it.seek(&p);
        it.valid() && it.key().starts_with(&p)
    };
    let mut both = [0u32; 2];
    for (i, n) in names.iter().enumerate() {
        let s = shard_of_slot(redis_slot(n));
        both[usize::try_from(s - 2).unwrap()] += 1;
        assert!(in_shard(&rmeta(n), s), "meta of {n:?}");
        assert!(!in_shard(&rmeta(n), 5 - s));
        let uid = rules::slotted_uid(i as u64 + 1, redis_slot(n));
        assert!(in_shard(&relem(uid, b"f0"), s));
        assert_eq!(get(&e, &relem(uid, b"f2")).as_deref(), Some("v"));
        // One collection's elements: one shard's range, every element.
        let (lo, hi) = (
            rkey(b'E', 0, &uid.to_be_bytes()),
            rkey(b'E', 0, &(uid + 1).to_be_bytes()),
        );
        let r = KeyRange::new(lo, hi);
        assert_eq!(e.shards().place_range(&r).unwrap().len(), 1);
        let mut t = e.begin(TxnOptions::default()).unwrap();
        let got = t
            .scan(&r, crate::txn::Dir::Forward, 10, ReadMode::Snapshot)
            .unwrap();
        assert_eq!(got.len(), 3);
    }
    assert!(
        both[0] > 0 && both[1] > 0,
        "both shards hold keys: {both:?}"
    );
    for k in [&b"{k1}.during"[..], b"{k2}.after"] {
        assert!(in_shard(&rmeta(k), shard_of_slot(redis_slot(k))));
        assert!(get(&e, &rmeta(k)).is_some());
    }
    // A scan of every key's metadata reads every shard, in key order.
    let all = KeyRange::new(rkey(b'M', 0, &[]), rkey(b'M', 1, &[]));
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let got = t
        .scan(&all, crate::txn::Dir::Forward, 1_000, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(got.len(), names.len() + 2);
    assert!(got.windows(2).all(|w| w[0].0 < w[1].0));
}

/// A META key of table `object` (an index or layout record), under `shard`.
fn mkey(shard: u32, object: u32, name: &[u8]) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard,
        object,
        kind: kind::META,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(name);
    k
}

/// SE1672 (a): a split leaves a table's META keys in the tenant's unit. The
/// copy skips them, a write to them after the cutover isn't refused (they
/// are no part of the retired span), and reads and scans of the table find
/// them there.
#[test]
fn a_tables_meta_keys_stay_in_the_tenants_unit() {
    let dir = TempDir::new("shards-meta");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..200 {
        put(&e, key(0, 1, i), &format!("a{i}")).unwrap();
    }
    put(&e, mkey(0, 1, b"layout"), "v1").unwrap();
    put(&e, mkey(0, 1, b"indexes"), "i1").unwrap();
    let spec = SplitSpec {
        job: 1,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    assert!(!spec.in_span(0, &mkey(0, 1, b"layout")));
    assert!(spec.in_span(0, &key(0, 1, 7)));
    step(&e, tu, &SplitCmd::Build(spec));
    // A META write while the split builds isn't mirrored into a target.
    put(&e, mkey(0, 1, b"layout"), "v2").unwrap();
    copy_all(&e, tu, 1, 2_000);
    cutover(&e, tu, 1);
    assert_eq!(e.split_state(tu).unwrap().phase, Phase::Retired);
    // Rows moved; META keys didn't.
    assert!(e.shards().place(&key(0, 1, 7)).is_some());
    assert_eq!(e.shards().place(&mkey(0, 1, b"layout")), None);
    for s in [2, 3] {
        assert_eq!(get(&e, &mkey(s, 1, b"layout")), None, "shard {s}");
        assert_eq!(get(&e, &mkey(s, 1, b"indexes")), None, "shard {s}");
    }
    assert_eq!(get(&e, &mkey(0, 1, b"layout")).as_deref(), Some("v2"));
    // A schema change's write after the cutover goes to the tenant's unit.
    put(&e, mkey(0, 1, b"layout"), "v3").unwrap();
    assert_eq!(get(&e, &mkey(0, 1, b"layout")).as_deref(), Some("v3"));
    // A range of META keys alone stays whole; the whole table's range has
    // their part in shard 0 beside each shard's.
    let mut meta = KeyPrefix {
        tenant: T,
        shard: 0,
        object: 1,
        kind: kind::META,
        index: 0,
    }
    .to_vec();
    meta.truncate(17);
    let meta_range = KeyRange::prefix(&meta);
    assert!(e.shards().place_range(&meta_range).is_none());
    let whole = keys::object_range(T, 0, 1);
    let parts = e.shards().place_range(&whole).unwrap();
    assert_eq!(parts.len(), 3, "{parts:?}");
    assert!(
        parts
            .iter()
            .any(|r| r.start.get(8..12) == Some(&[0; 4][..]))
    );
    // A scan of the whole table finds the rows and the META keys.
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let got = t
        .scan(&whole, crate::txn::Dir::Forward, 10_000, ReadMode::Snapshot)
        .unwrap();
    let metas = got
        .iter()
        .filter(|(k, _)| k.get(16) == Some(&kind::META))
        .count();
    assert_eq!(metas, 2);
    assert_eq!(got.len(), 202);
    // A Redis database's META keys are its keys' metadata: placed by slot.
    let r = keys::REDIS_OBJECTS.start;
    assert!(!meta_stays_home(&mkey(0, r, b"k")));
    assert!(meta_stays_home(&mkey(0, 1, b"layout")));
}

// ----- graphs by graph slot (SE1651) ----------------------------------------

const GRAPH1: u32 = rules::GRAPH_OBJECTS.start + 1;

/// A graph data key (logical shard 1) of `kind`/`index`, then `user`.
fn gkey(kind: u8, index: u16, user: &[u8]) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard: rules::GRAPH_DATA_SHARD,
        object: GRAPH1,
        kind,
        index,
    }
    .to_vec();
    k.extend_from_slice(user);
    k
}

fn gnode(id: u64) -> Vec<u8> {
    gkey(kind::PRIMARY, 0, &id.to_be_bytes())
}

/// Out-adjacency of `src` to `dst` by edge `edge` (type 4, no sort key).
fn gout(src: u64, dst: u64, edge: u64) -> Vec<u8> {
    let mut u = src.to_be_bytes().to_vec();
    u.extend_from_slice(&4u32.to_be_bytes());
    u.push(0);
    u.extend_from_slice(&dst.to_be_bytes());
    u.extend_from_slice(&edge.to_be_bytes());
    gkey(kind::ADJACENCY, 0, &u)
}

fn graph_spec(job: u64) -> SplitSpec {
    SplitSpec {
        job,
        tenant: T,
        sources: vec![rules::GRAPH_DATA_SHARD],
        objects: vec![GRAPH1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: rules::graph_slot_hash(512),
                shard: 3,
            },
        ],
        dist: vec![(GRAPH1, Placement::GraphVertex)],
    }
}

#[test]
fn a_graph_entry_is_placed_by_its_elements_slot() {
    let r = Placement::GraphVertex;
    let h = |k: &[u8]| r.hash(k).unwrap();
    let slot = |id: u64| rules::graph_slot_hash(rules::graph_slot(id));
    assert_eq!(rules::graph_slot(1027), 3);
    assert_eq!(
        rules::graph_slot_of_hash(rules::graph_slot_hash(1023)),
        1023
    );
    assert_eq!(rules::graph_slotted_id(7, 1029 % 1024), (7 << 10) | 5);
    // A node's record and label entry by the node.
    assert_eq!(h(&gnode(1027)), slot(1027));
    let mut l = 9u32.to_be_bytes().to_vec();
    l.extend_from_slice(&1027u64.to_be_bytes());
    assert_eq!(h(&gkey(kind::LABELS, 0, &l)), slot(1027));
    // Out-adjacency by its source, in-adjacency by its destination.
    assert_eq!(h(&gout(5, 6, 7)), slot(5));
    let mut i = gout(6, 5, 7);
    i[17..19].copy_from_slice(&1u16.to_be_bytes());
    assert_eq!(h(&i), slot(6));
    // An edge's record and type-scan entry by the edge id's slot: a
    // slotted id carries its source's.
    let e = rules::graph_slotted_id(40, rules::graph_slot(5));
    assert_eq!(h(&gkey(kind::PRIMARY, 1, &e.to_be_bytes())), slot(5));
    let mut ts = 4u32.to_be_bytes().to_vec();
    ts.extend_from_slice(&e.to_be_bytes());
    assert_eq!(h(&gkey(kind::LABELS, 1, &ts)), slot(5));
    // An index entry by its element (its last 8 bytes).
    let mut s = b"\x02abc\x00\x00".to_vec();
    s.extend_from_slice(&1027u64.to_be_bytes());
    assert_eq!(h(&gkey(kind::SECONDARY, 3, &s)), slot(1027));
    // Anything else, or a key that doesn't read: slot 0.
    assert_eq!(h(&gkey(kind::META, 5, b"x")), 0);
    assert_eq!(h(&gkey(kind::PRIMARY, 0, b"abc")), 0);
    // One vertex's adjacency (all types, or one) and one record: whole.
    let p = gkey(kind::ADJACENCY, 0, &5u64.to_be_bytes());
    let pe = keys::prefix_end(&p).unwrap();
    assert_eq!(r.range_hash(&p, &pe), Some(slot(5)));
    let mut pt = p.clone();
    pt.extend_from_slice(&4u32.to_be_bytes());
    let pte = keys::prefix_end(&pt).unwrap();
    assert_eq!(r.range_hash(&pt, &pte), Some(slot(5)));
    let n = gnode(77);
    assert_eq!(
        r.range_hash(&n, &keys::prefix_end(&n).unwrap()),
        Some(slot(77))
    );
    // Two vertices, or the label scan: may span shards.
    assert_eq!(r.range_hash(&gnode(5), &gnode(7)), None);
    let all = gkey(kind::LABELS, 0, &[]);
    assert_eq!(r.range_hash(&all, &keys::prefix_end(&all).unwrap()), None);
}

#[test]
fn graph_rules_fit_only_graphs_out_of_shard_one() {
    let spec = graph_spec(6);
    spec.validate().unwrap();
    let c = SplitCmd::Build(spec.clone());
    assert_eq!(SplitCmd::decode(&c.encode()).unwrap(), c);
    let st = SourceState {
        spec: spec.clone(),
        shard: rules::GRAPH_DATA_SHARD,
        phase: Phase::Building,
        cut_ts: 0,
    };
    assert_eq!(SourceState::decode(&st.encode()).unwrap(), st);
    assert_eq!(rules::default_rule(GRAPH1), Some(Placement::GraphVertex));
    assert!(spec.in_span(1, &gnode(3)));
    assert!(!spec.in_span(1, &with_shard(&gnode(3), 0)));
    let mut other = gnode(3);
    other[12..16].copy_from_slice(&(GRAPH1 + 1).to_be_bytes());
    assert!(!spec.in_span(1, &other));
    assert_eq!(spec.span_ranges(1), vec![keys::object_range(T, 1, GRAPH1)]);
    // Shard 1 names graphs, under their rule; shard 0 gives up none; a
    // table doesn't take the graph rule; shard 1 doesn't merge.
    let mut bare = spec.clone();
    bare.objects.clear();
    bare.dist.clear();
    assert!(bare.validate().is_err());
    let mut norule = spec.clone();
    norule.dist.clear();
    assert!(norule.validate().is_err());
    let mut table = spec.clone();
    table.objects = vec![1];
    table.dist = vec![(1, Placement::GraphVertex)];
    assert!(table.validate().is_err());
    let mut zero = spec.clone();
    zero.sources = vec![0];
    assert!(zero.validate().is_err());
    let mut merge = spec;
    merge.sources = vec![1, 2];
    merge.targets.truncate(1);
    assert!(merge.validate().is_err());
}

/// A graph's data split out of shard 1 by graph slot: each entry lands in
/// the shard of its element's slot, a vertex's adjacency reads from that
/// one shard, scans read every shard and give keys back under shard 1, and
/// the graph's shard-0 keys (names, counters) stay in the tenant's unit.
#[test]
fn a_graphs_data_splits_out_of_shard_one_by_graph_slot() {
    let dir = TempDir::new("shards-graph");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    let ids: Vec<u64> = (1..=64).map(|i| i * 37).collect();
    for &n in &ids {
        put(&e, gnode(n), "node").unwrap();
        put(&e, gout(n, n + 1, n * 1000), "out").unwrap();
    }
    let dict = with_shard(&gkey(kind::META, 1, b"lPerson"), 0);
    put(&e, dict.clone(), "1").unwrap();
    let spec = graph_spec(51);
    step(&e, tu, &SplitCmd::Build(spec.clone()));
    put(&e, gnode(9_001), "during").unwrap();
    copy_all(&e, tu, 51, 2_000);
    cutover(&e, tu, 51);
    let map = e.object_map(T, GRAPH1).unwrap();
    assert_eq!(map.rule, Some(Placement::GraphVertex));
    assert_eq!(map.logical_shard(), 1);
    put(&e, gnode(9_002), "after").unwrap();
    let shard_of = |id: u64| if rules::graph_slot(id) < 512 { 2 } else { 3 };
    let in_shard = |k: &[u8], s: u32| {
        let p = with_shard(k, s);
        let mut it = e.store().iter(Cf::Data, IterOpts::default());
        it.seek(&p);
        it.valid() && it.key().starts_with(&p)
    };
    let mut both = [0u32; 2];
    for &n in ids.iter().chain(&[9_001, 9_002]) {
        let s = shard_of(n);
        both[usize::try_from(s - 2).unwrap()] += 1;
        assert!(in_shard(&gnode(n), s), "node {n}");
        assert!(!in_shard(&gnode(n), 5 - s), "node {n} twice");
        assert!(get(&e, &gnode(n)).is_some());
        assert_eq!(e.shards().place(&gnode(n)), Some(with_shard(&gnode(n), s)));
    }
    assert!(
        both[0] > 0 && both[1] > 0,
        "both shards hold nodes: {both:?}"
    );
    for &n in &ids {
        // One vertex's out-adjacency: one shard, its entry.
        let p = gkey(kind::ADJACENCY, 0, &n.to_be_bytes());
        let r = KeyRange::prefix(&p);
        let parts = e.shards().place_range(&r).unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].start[8..12], shard_of(n).to_be_bytes());
        let mut t = e.begin(TxnOptions::default()).unwrap();
        let got = t
            .scan(&r, crate::txn::Dir::Forward, 10, ReadMode::Snapshot)
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(&got[0].0[..], gout(n, n + 1, n * 1000).as_slice());
    }
    // Every node: every shard, merged in key order, under shard 1.
    let all = KeyRange::prefix(&gkey(kind::PRIMARY, 0, &[]));
    assert_eq!(e.shards().place_range(&all).unwrap().len(), 2);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let got = t
        .scan(&all, crate::txn::Dir::Forward, 1_000, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(got.len(), ids.len() + 2);
    assert!(got.windows(2).all(|w| w[0].0 < w[1].0));
    assert!(got.iter().all(|(k, _)| k[8..12] == 1u32.to_be_bytes()));
    // The graph's shard-0 keys stay in the tenant's unit.
    assert!(e.shards().place(&dict).is_none());
    assert_eq!(get(&e, &dict).as_deref(), Some("1"));
    let d0 = KeyRange::prefix(&with_shard(&gkey(kind::META, 1, &[]), 0));
    assert!(e.shards().place_range(&d0).is_none());
}

/// One bank transfer's account, locked and read by `t1` before a cutover
/// moved its row and written by it after; `t2` moves money through the row
/// in between, in the row's new shard. Locks are on physical keys, so the
/// two locks didn't meet: `t1` wrote its old read over `t2`'s commit, and a
/// transfer was half lost (found live: M17 step 8's bank summed 64,003
/// after a merge). `t1` must not commit; `t2`'s commit stays (SE2140).
fn lost_update_across(e: &Engine, x: &[u8], cut: impl FnOnce()) {
    use crate::txn::{LockRequest, Locked};
    let read = |t: &mut crate::txn::Txn| match t
        .lock_get_blocking(
            &bytes::Bytes::copy_from_slice(x),
            // An autocommit statement's row lock (the gateway's `CURRENT`).
            LockRequest {
                check_snapshot: false,
                ..LockRequest::for_update()
            },
        )
        .unwrap()
    {
        Locked::Row(Some(v)) => String::from_utf8(v.to_vec())
            .unwrap()
            .parse::<i64>()
            .unwrap(),
        other => panic!("{other:?}"),
    };
    let before = read(&mut e.begin(TxnOptions::default()).unwrap());
    let mut t1 = e.begin(TxnOptions::default()).unwrap();
    assert_eq!(read(&mut t1), before);
    cut();
    // t2, after the cutover: +5.
    let mut t2 = e.begin(TxnOptions::default()).unwrap();
    let v2 = read(&mut t2);
    assert_eq!(v2, before);
    t2.put(x.to_vec(), (v2 + 5).to_string().into_bytes())
        .unwrap();
    let c = t2.commit().unwrap();
    c.wait().unwrap();
    if let Some(l) = c.log_ticket() {
        l.wait_applied().unwrap();
    }
    // t1: -3 on its read from before the cutover.
    let w1 = t1
        .put(x.to_vec(), (before - 3).to_string().into_bytes())
        .and_then(|()| t1.commit())
        .and_then(|c| {
            c.wait()?;
            if let Some(l) = c.log_ticket() {
                l.wait_applied()?;
            }
            Ok(())
        });
    let after = get(e, x).unwrap().parse::<i64>().unwrap();
    match w1 {
        Ok(()) => panic!(
            "a write on a read from before the cutover committed: {before} -> {after} (t2's +5 lost)"
        ),
        Err(err) => {
            assert!(err.retryable, "{err}");
            assert_eq!(after, before + 5, "t2's commit stays");
        }
    }
}

#[test]
fn a_row_locked_before_a_split_cutover_is_not_written_after_it() {
    let dir = TempDir::new("shards-lost-split");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..16 {
        put(&e, key(0, 1, i), "1000").unwrap();
    }
    let spec = SplitSpec {
        job: 11,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, 11, 1 << 20);
    lost_update_across(&e, &key(0, 1, 7), || cutover(&e, tu, 11));
}

#[test]
fn a_row_locked_before_a_merge_cutover_is_not_written_after_it() {
    let dir = TempDir::new("shards-lost-merge");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..16 {
        put(&e, key(0, 1, i), "1000").unwrap();
    }
    let spec = SplitSpec {
        job: 12,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, 12, 1 << 20);
    cutover(&e, tu, 12);
    let (s2, s3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
    let merge = SplitSpec {
        job: 13,
        tenant: T,
        sources: vec![2, 3],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: Vec::new(),
    };
    for u in [s2, s3] {
        step(&e, u, &SplitCmd::Build(merge.clone()));
        copy_all(&e, u, 13, 1 << 20);
    }
    lost_update_across(&e, &key(0, 1, 7), || {
        cutover(&e, s2, 13);
        cutover(&e, s3, 13);
    });
}

/// SE2360: a replica behind on one source of a merge (its build of the
/// merge not applied yet) applies the other source's cutover. The target
/// is half born there: it takes no writes and isn't whole, also after a
/// reopen, until the late source cuts over here too; then a write commits
/// above every version of both sources. Before, such a replica (leading
/// the target in the simulation, with its clock 318 ms behind the late
/// source's leader) took writes below the late source's versions.
#[test]
fn a_merge_target_takes_no_writes_until_every_source_cut_over_here() {
    let dir = TempDir::new("shards-half-born");
    let mut e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..16 {
        put(&e, key(0, 1, i), "1000").unwrap();
    }
    let spec = SplitSpec {
        job: 12,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, 12, 1 << 20);
    cutover(&e, tu, 12);
    let (s2, s3, s6) = (
        shard_unit(T, 2).unwrap(),
        shard_unit(T, 3).unwrap(),
        shard_unit(T, 6).unwrap(),
    );
    let merge = SplitSpec {
        job: 13,
        tenant: T,
        sources: vec![2, 3],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: Vec::new(),
    };
    // Only shard 3 builds and cuts over here.
    step(&e, s3, &SplitCmd::Build(merge.clone()));
    copy_all(&e, s3, 13, 1 << 20);
    cutover(&e, s3, 13);
    let refused = |e: &Engine| {
        let err = put(e, key(6, 1, 1000), "early").unwrap_err();
        assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err:?}");
        assert!(!e.unit_whole(s6));
    };
    refused(&e);
    drop(e);
    e = Engine::open(cfg(dir.path())).unwrap();
    refused(&e);
    // Shard 2 catches up here: the target is born.
    step(&e, s2, &SplitCmd::Build(merge.clone()));
    copy_all(&e, s2, 13, 1 << 20);
    cutover(&e, s2, 13);
    assert!(e.unit_whole(s6));
    let cuts: Vec<u64> = [s2, s3]
        .iter()
        .map(|u| {
            e.split_states(*u)
                .into_iter()
                .find(|st| st.spec.job == 13)
                .unwrap()
                .cut_ts
        })
        .collect();
    // The birth moved the clock above both sources' cuts, before any write.
    let now = e.txn_shared().now().0;
    assert!(cuts.iter().all(|c| now > *c), "clock {now}, cuts {cuts:?}");
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(key(6, 1, 1000), b"late".to_vec()).unwrap();
    let c = t.commit().unwrap();
    let first = c.cts().0;
    c.wait().unwrap();
    assert!(
        cuts.iter().all(|c| first > *c),
        "commit {first}, cuts {cuts:?}"
    );
}

/// SE2360: a merge given up after one of its sources cut over here (only
/// an operator's abort of the other source can do it) leaves no target half
/// born: the abort applies on a source that never built here too. Also
/// after a reopen: the abort's mark on the source that never cut over here
/// keeps the target's birth record from counting as half born again.
#[test]
fn an_abort_of_a_merge_clears_its_half_born_target() {
    let dir = TempDir::new("shards-half-born-abort");
    let mut e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..8 {
        put(&e, key(0, 1, i), "1000").unwrap();
    }
    let spec = SplitSpec {
        job: 14,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, 14, 1 << 20);
    cutover(&e, tu, 14);
    let (s2, s3, s6) = (
        shard_unit(T, 2).unwrap(),
        shard_unit(T, 3).unwrap(),
        shard_unit(T, 6).unwrap(),
    );
    let merge = SplitSpec {
        job: 15,
        tenant: T,
        sources: vec![2, 3],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: Vec::new(),
    };
    step(&e, s3, &SplitCmd::Build(merge));
    copy_all(&e, s3, 15, 1 << 20);
    cutover(&e, s3, 15);
    assert!(e.shards().half_born(s6));
    step(&e, s2, &SplitCmd::Abort { job: 15 });
    assert!(!e.shards().half_born(s6));
    drop(e);
    e = Engine::open(cfg(dir.path())).unwrap();
    assert!(
        !e.shards().half_born(s6),
        "an aborted merge's target is half born again after a reopen"
    );
}

/// SE2362: a commit to a target born here whose timestamp is at or below
/// the birth's (taken on another thread before the birth moved this node's
/// clock) is refused, retryable; one above it goes in. Before, the first
/// was admitted once the cutover's apply had let writes into the target,
/// below the source's versions.
#[test]
fn a_commit_timed_before_its_targets_birth_is_refused() {
    let dir = TempDir::new("shards-born-at");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..8 {
        put(&e, key(0, 1, i), "1000").unwrap();
    }
    let spec = SplitSpec {
        job: 16,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, 16, 1 << 20);
    cutover(&e, tu, 16);
    let s2 = shard_unit(T, 2).unwrap();
    let cut = e
        .split_states(tu)
        .into_iter()
        .find(|st| st.spec.job == 16)
        .unwrap()
        .cut_ts;
    let payload = |ts: u64| {
        let mut p = crate::log::payload::Payload::new();
        p.put(
            Cf::Data,
            &keys::versioned(&key(2, 1, 1000), keys::Ts(ts)),
            b"x",
        );
        p.into_bytes()
    };
    let err = e.shards().admit(s2, &payload(cut)).err().unwrap();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err:?}");
    let now = e.txn_shared().now().0;
    assert!(now > cut, "the birth moved the clock: {now} vs {cut}");
    assert!(e.shards().admit(s2, &payload(now)).is_ok());
    // A payload without versioned writes isn't timed: it goes in.
    let mut p = crate::log::payload::Payload::new();
    p.note(b"n");
    assert!(e.shards().admit(s2, &p.into_bytes()).is_ok());
    // An ordinary commit after the birth goes in.
    put(&e, key(2, 1, 1001), "late").unwrap();
}

/// SE2362's test pause: the births of job [`PAUSE_JOB`] wait this many
/// milliseconds before they are told (after their batch is in the store),
/// so a test can run commits between a cutover's in-memory change and the
/// birth's tell. Other tests' jobs never wait.
static BIRTH_PAUSE: AtomicU64 = AtomicU64::new(0);
const PAUSE_JOB: u64 = 2362;

pub(super) fn birth_pause(born: &[Born]) {
    let ms = BIRTH_PAUSE.load(Ordering::Acquire);
    if ms > 0 && born.iter().any(|b| b.job == PAUSE_JOB) {
        std::thread::sleep(Duration::from_millis(ms));
    }
}

/// SE2362, on threads: a committer writes a split's target in a loop while
/// the split cuts over on another thread. The source holds versions 60 s
/// ahead of this node's clock (as a source led elsewhere, by a node whose
/// clock runs ahead, would), and the birth's tell waits 300 ms. Every
/// commit the target takes is above those versions. Before, the commits
/// between the cutover's in-memory change and the birth's clock move (in
/// the tell) took this node's clock, below the sources' versions.
#[test]
fn commits_racing_a_birth_land_above_the_sources_versions() {
    let dir = TempDir::new("shards-birth-race");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..8 {
        put(&e, key(0, 1, i), "1000").unwrap();
    }
    // Straight into the source's log, as a leader elsewhere writes: this
    // node's clock doesn't move.
    let ahead = keys::Ts::from_parts(e.txn_shared().now().physical_ms() + 60_000, 0);
    let mut p = crate::log::payload::Payload::new();
    for i in 0..8 {
        let mut v = Vec::new();
        crate::txn::mvcc::encode_value_into(&mut v, Some(b"ahead"));
        p.put(Cf::Data, &keys::versioned(&key(0, 1, i), ahead), &v);
    }
    let t = e
        .consensus()
        .propose(tu, p.into_bytes(), Durability::Local)
        .unwrap();
    settle(&e, &t);
    assert!(e.txn_shared().now() < ahead, "the clock stayed behind");
    let spec = SplitSpec {
        job: PAUSE_JOB,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, PAUSE_JOB, 1 << 20);
    BIRTH_PAUSE.store(300, Ordering::Release);
    let stop = std::sync::atomic::AtomicBool::new(false);
    let (taken, refused) = std::thread::scope(|sc| {
        let committer = sc.spawn(|| {
            let mut taken = Vec::new();
            let mut refused = 0usize;
            let mut i = 0;
            while !stop.load(Ordering::Acquire) {
                i += 1;
                let mut t = e
                    .begin(TxnOptions {
                        durability: Some(Durability::Local),
                        ..TxnOptions::default()
                    })
                    .unwrap();
                let r = t
                    .put(key(2, 1, 10_000 + i), b"x".to_vec())
                    .and_then(|()| t.commit());
                match r {
                    Ok(c) => taken.push(c.cts()),
                    Err(_) => refused += 1,
                }
            }
            (taken, refused)
        });
        std::thread::sleep(Duration::from_millis(20));
        cutover(&e, tu, PAUSE_JOB);
        std::thread::sleep(Duration::from_millis(20));
        stop.store(true, Ordering::Release);
        committer.join().unwrap()
    });
    BIRTH_PAUSE.store(0, Ordering::Release);
    assert!(refused > 0, "the committer ran before the birth");
    assert!(!taken.is_empty(), "the target took commits after its birth");
    let low: Vec<_> = taken.iter().filter(|ts| **ts <= ahead).collect();
    assert!(
        low.is_empty(),
        "{} of {} commits into the born target at or below the sources' versions {ahead:?} \
         ({refused} refused): {:?}",
        low.len(),
        taken.len(),
        &low[..low.len().min(5)]
    );
}

/// SE2140 refuses only locks and writes that straddle a cutover: snapshot
/// reads on either side of it go on, a transaction that only read before
/// it writes after it, and one whose locks and writes all came after it
/// commits.
#[test]
fn snapshot_reads_across_a_cutover_are_not_refused() {
    let dir = TempDir::new("shards-snap-cut");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    for i in 0..16 {
        put(&e, key(0, 1, i), "1000").unwrap();
    }
    let spec = SplitSpec {
        job: 14,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(&e, tu, &SplitCmd::Build(spec));
    copy_all(&e, tu, 14, 1 << 20);
    let (x, y) = (key(0, 1, 3), key(0, 1, 9));
    let mut reader = e.begin(TxnOptions::default()).unwrap();
    let mut writer = e.begin(TxnOptions::default()).unwrap();
    for t in [&mut reader, &mut writer] {
        assert!(
            t.get(&x, ReadMode::Snapshot)
                .unwrap()
                .expect_ready()
                .unwrap()
                .is_some()
        );
    }
    cutover(&e, tu, 14);
    assert!(
        reader
            .get(&y, ReadMode::Snapshot)
            .unwrap()
            .expect_ready()
            .unwrap()
            .is_some()
    );
    reader.commit().unwrap();
    writer.put(x.clone(), b"1001".to_vec()).unwrap();
    let c = writer.commit().unwrap();
    c.wait().unwrap();
    if let Some(l) = c.log_ticket() {
        l.wait_applied().unwrap();
    }
    assert_eq!(get(&e, &x).as_deref(), Some("1001"));
}

/// SE2141: a job whose targets don't cover exactly its sources' part of
/// the routing hash is refused when it is proposed (39471): it would
/// overlap other shards in the map once it cut over.
#[test]
fn a_job_whose_targets_leave_its_sources_range_is_refused() {
    let dir = TempDir::new("shards-fits");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    put(&e, key(0, 1, 1), "x").unwrap();
    let spec = |job, sources: Vec<u32>, objects: Vec<u32>, targets: Vec<(u64, u32)>| SplitSpec {
        job,
        tenant: T,
        sources,
        objects,
        targets: targets
            .into_iter()
            .map(|(lo, shard)| Target { lo, shard })
            .collect(),
        dist: Vec::new(),
    };
    let refused = |s: &SplitSpec| {
        let u = shard_unit(T, s.sources[0]).unwrap_or(tu);
        e.propose_split(u, &SplitCmd::Build(s.clone()), Durability::Local)
            .unwrap_err()
            .code()
    };
    // Out of shard 0: the first target starts at 0.
    let off = spec(20, vec![0], vec![1], vec![(1 << 60, 2), (1 << 63, 3)]);
    assert_eq!(refused(&off), Some(SprigCode::SplitNotAllowed));
    // Three shards: 2 [0, 1/4), 3 [1/4, 1/2), 4 [1/2, top).
    let first = spec(
        21,
        vec![0],
        vec![1],
        vec![(0, 2), (1 << 62, 3), (1 << 63, 4)],
    );
    step(&e, tu, &SplitCmd::Build(first));
    copy_all(&e, tu, 21, 1 << 20);
    cutover(&e, tu, 21);
    // A split of shard 4 whose first target starts at 0 (the sim's slip).
    let low = spec(22, vec![4], vec![], vec![(0, 5), (3 << 62, 6)]);
    assert_eq!(refused(&low), Some(SprigCode::SplitNotAllowed));
    // A split of shard 3 with a target past its end.
    let past = spec(23, vec![3], vec![], vec![(1 << 62, 5), (1 << 63, 6)]);
    assert_eq!(refused(&past), Some(SprigCode::SplitNotAllowed));
    // A merge of shards that aren't neighbours.
    let apart = spec(24, vec![2, 4], vec![], vec![(0, 5)]);
    assert_eq!(
        e.shards().fits_map(&apart).unwrap_err().code(),
        Some(SprigCode::SplitNotAllowed)
    );
    // What fits: shard 4 in halves, and neighbours 2 and 3 merged.
    let halves = spec(25, vec![4], vec![], vec![(1 << 63, 5), (3 << 62, 6)]);
    assert!(e.shards().fits_map(&halves).is_ok());
    let merge = spec(26, vec![2, 3], vec![], vec![(0, 7)]);
    assert!(e.shards().fits_map(&merge).is_ok());
}

// ----- queues (SE1653) ----------------------------------------------------

/// A queues-object key of `queue` in vhost database 7: `kind,index | db |
/// queue | rest` (`sprig-queues`' `enginestore.rs` layout), under shard 0.
fn qkey(kind: u8, index: u16, queue: u64, rest: &[u8]) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard: 0,
        object: keys::QUEUES_OBJECT,
        kind,
        index,
    }
    .to_vec();
    k.extend_from_slice(&7u32.to_be_bytes());
    k.extend_from_slice(&queue.to_be_bytes());
    k.extend_from_slice(rest);
    k
}

/// A message of `queue` (lane 0, class 0, sequence `seq`).
fn qmsg(queue: u64, seq: u64) -> Vec<u8> {
    let mut r = vec![0, 0, 0];
    r.extend_from_slice(&seq.to_be_bytes());
    qkey(kind::ELEMENTS, 0, queue, &r)
}

/// A vhost outbox row (`E,2 | db | out_id`): it stays in the tenant's unit.
fn qout(id: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard: 0,
        object: keys::QUEUES_OBJECT,
        kind: kind::ELEMENTS,
        index: 2,
    }
    .to_vec();
    k.extend_from_slice(&7u32.to_be_bytes());
    k.extend_from_slice(&id.to_be_bytes());
    k.extend_from_slice(&[0; 8]);
    k
}

fn queue_spec(job: u64) -> SplitSpec {
    SplitSpec {
        job,
        tenant: T,
        sources: vec![0],
        objects: vec![keys::QUEUES_OBJECT],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: rules::queue_slot_hash(512),
                shard: 3,
            },
        ],
        dist: vec![(keys::QUEUES_OBJECT, Placement::QueueName)],
    }
}

/// A plain (unversioned) write proposed straight to `unit`'s log, as the
/// queue store writes, applied before it returns.
fn plain(e: &Engine, unit: UnitId, puts: &[(Vec<u8>, &str)], dels: &[Vec<u8>]) -> Result<()> {
    let mut p = crate::log::Payload::new();
    for (k, v) in puts {
        p.put(Cf::Data, k, v.as_bytes());
    }
    for k in dels {
        p.delete(Cf::Data, k);
    }
    let t = e
        .consensus()
        .propose(unit, p.into_bytes(), Durability::Local)?;
    settle(e, &t);
    Ok(())
}

fn raw(e: &Engine, k: &[u8]) -> Option<String> {
    e.store()
        .get(Cf::Data, k, crate::store::ReadTier::All)
        .unwrap()
        .expect_ready()
        .unwrap()
        .map(|b| String::from_utf8(b.to_vec()).unwrap())
}

#[test]
fn a_queue_entry_is_placed_by_its_queue_slot() {
    let r = Placement::QueueName;
    for q in [1u64, 2, 77, 1 << 40, u64::MAX] {
        let h = rules::queue_slot_hash(rules::queue_slot(q));
        // Every per-queue entry of one queue: its slot.
        for k in [
            qmsg(q, 1),
            qmsg(q, 99),
            qkey(kind::SECONDARY, 0, q, &[9; 16]),
            qkey(kind::META, 0, q, &[0, 0]),
            qkey(kind::ELEMENTS, 3, q, &[5; 16]),
        ] {
            assert_eq!(r.hash(&k), Some(h), "{k:?}");
            assert!(!meta_stays_home(&k));
        }
        // One queue's messages are one range, in its slot.
        let p = qkey(kind::ELEMENTS, 0, q, &[]);
        let end = keys::prefix_end(&p).unwrap();
        if end.len() == p.len() {
            assert_eq!(r.range_hash(&p, &end), Some(h));
        }
    }
    // The vhost's outbox and delayed messages stay home.
    let delayed = qkey(kind::ELEMENTS, 1, 5, &[1; 16]);
    for k in [qout(3), delayed] {
        assert_eq!(r.hash(&k), None);
        assert!(meta_stays_home(&k));
        assert!(rules::queue_stays_home(&k));
    }
    // Slots spread: 4096 queue ids touch most of the 1024 slots.
    let mut seen = std::collections::HashSet::new();
    for q in 1..=4096u64 {
        seen.insert(rules::queue_slot(q));
    }
    assert!(seen.len() > 900, "{} slots", seen.len());
    // Only the queues object takes the rule, and it needs it.
    assert_eq!(
        rules::default_rule(keys::QUEUES_OBJECT),
        Some(Placement::QueueName)
    );
    assert!(rules::fits(keys::QUEUES_OBJECT, Some(&r)));
    assert!(!rules::fits(keys::QUEUES_OBJECT, None));
    assert!(!rules::fits(1, Some(&r)));
    let spec = queue_spec(8);
    spec.validate().unwrap();
    let c = SplitCmd::Build(spec.clone());
    assert_eq!(SplitCmd::decode(&c.encode()).unwrap(), c);
    let st = SourceState {
        spec: spec.clone(),
        shard: 0,
        phase: Phase::Building,
        cut_ts: 0,
    };
    assert_eq!(SourceState::decode(&st.encode()).unwrap(), st);
    assert!(spec.in_span(0, &qmsg(4, 1)));
    assert!(!spec.in_span(0, &qout(4)));
    let mut norule = spec;
    norule.dist.clear();
    assert!(norule.validate().is_err());
}

/// The queues split out of the tenant's unit by queue slot: each queue's
/// entries (written before, during and after the build) land in its
/// slot's shard and nowhere else; the outbox stays in the tenant's unit;
/// a plain write of a moved queue into the tenant's unit is refused as
/// moved, and the same write placed by `placed_key` lands in its shard.
#[test]
fn the_queues_split_by_queue_slot_and_the_outbox_stays_home() {
    let dir = TempDir::new("shards-queues");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    let queues: Vec<u64> = (1..=48).collect();
    for &q in &queues {
        plain(&e, tu, &[(qmsg(q, 1), "m1"), (qmsg(q, 2), "m2")], &[]).unwrap();
    }
    plain(&e, tu, &[(qout(1), "o1")], &[]).unwrap();
    let spec = queue_spec(61);
    step(&e, tu, &SplitCmd::Build(spec.clone()));
    // Written and deleted while it builds: mirrored.
    for &q in &queues {
        plain(&e, tu, &[(qmsg(q, 3), "m3")], &[qmsg(q, 1)]).unwrap();
    }
    copy_all(&e, tu, 61, 1_000);
    cutover(&e, tu, 61);
    let map = e.object_map(T, keys::QUEUES_OBJECT).unwrap();
    assert_eq!(map.rule, Some(Placement::QueueName));
    assert_eq!(map.logical_shard(), 0);
    let shard_of = |q: u64| if rules::queue_slot(q) < 512 { 2 } else { 3 };
    let mut both = [0u32; 2];
    for &q in &queues {
        let s = shard_of(q);
        both[usize::try_from(s - 2).unwrap()] += 1;
        for (seq, want) in [(1, None), (2, Some("m2")), (3, Some("m3"))] {
            let k = qmsg(q, seq);
            assert_eq!(e.placed_key(&k), with_shard(&k, s));
            assert_eq!(raw(&e, &with_shard(&k, s)).as_deref(), want, "q{q} #{seq}");
            assert_eq!(raw(&e, &with_shard(&k, 5 - s)), None, "q{q} #{seq} twice");
        }
        assert_eq!(e.placed_unit(&qmsg(q, 1)), shard_unit(T, s).unwrap());
    }
    assert!(
        both[0] > 0 && both[1] > 0,
        "both shards hold queues: {both:?}"
    );
    // The outbox stays home, writable in the tenant's unit.
    assert_eq!(e.placed_key(&qout(1)), qout(1));
    assert_eq!(raw(&e, &qout(1)).as_deref(), Some("o1"));
    assert!(raw(&e, &with_shard(&qout(1), 2)).is_none());
    assert!(raw(&e, &with_shard(&qout(1), 3)).is_none());
    plain(&e, tu, &[(qout(2), "o2")], &[qout(1)]).unwrap();
    assert_eq!(raw(&e, &qout(2)).as_deref(), Some("o2"));
    let home = KeyRange::prefix(&qout(0)[..23]);
    assert!(e.shards().place_range(&home).is_none());
    // A moved queue's write into the tenant's unit: refused as moved.
    let q = queues[0];
    let err = plain(&e, tu, &[(qmsg(q, 4), "m4")], &[]).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err}");
    // Placed: in its shard's unit.
    let k = e.placed_key(&qmsg(q, 4));
    let su = shard_unit(T, shard_of(q)).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match plain(&e, su, &[(k.clone(), "m4")], &[]) {
            Ok(()) => break,
            Err(err) if std::time::Instant::now() < deadline => {
                assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err}");
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(err) => panic!("{err}"),
        }
    }
    assert_eq!(raw(&e, &k).as_deref(), Some("m4"));
    // One queue's messages: one shard.
    let p = qkey(kind::ELEMENTS, 0, q, &[]);
    let r = KeyRange::new(p.clone(), keys::prefix_end(&p).unwrap());
    let parts = e.shards().place_range(&r).unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].start[8..12], shard_of(q).to_be_bytes());
}

// ----- SE2190: locks from before a cutover, reads and commits after it ------

/// Object 1 (16 rows) split out of shard 0 into shards 2 and 3, every row
/// copied, the cutover not yet proposed; object 2's row `key(0, 2, 1)`
/// stays in shard 0. Every row holds 1000.
fn split_ready(e: &Engine, job: u64) {
    for i in 0..16 {
        put(e, key(0, 1, i), "1000").unwrap();
    }
    put(e, key(0, 2, 1), "1000").unwrap();
    let spec = SplitSpec {
        job,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(e, UnitId(T), &SplitCmd::Build(spec));
    copy_all(e, UnitId(T), job, 1 << 20);
}

/// A locking read of a row that exists, as a number.
fn lock_num(t: &mut crate::txn::Txn, k: &[u8], req: crate::txn::LockRequest) -> Result<i64> {
    match t.lock_get_blocking(&bytes::Bytes::copy_from_slice(k), req)? {
        crate::txn::Locked::Row(Some(v)) => Ok(String::from_utf8(v.to_vec())
            .unwrap()
            .parse::<i64>()
            .unwrap()),
        other => panic!("{other:?}"),
    }
}

/// Commits `t` and waits until it is applied; its commit timestamp.
fn commit_applied(t: crate::txn::Txn) -> Result<crate::txn::Ts> {
    let c = t.commit()?;
    c.wait()?;
    if let Some(l) = c.log_ticket() {
        l.wait_applied()?;
    }
    Ok(c.cts())
}

/// A transfer of 5 from `x` to `z`, both locked FOR UPDATE, committed.
fn transfer(e: &Engine, x: &[u8], z: &[u8]) -> crate::txn::Ts {
    use crate::txn::LockRequest;
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let a = lock_num(&mut t, x, LockRequest::for_update()).unwrap();
    let b = lock_num(&mut t, z, LockRequest::for_update()).unwrap();
    t.put(x.to_vec(), (a - 5).to_string().into_bytes()).unwrap();
    t.put(z.to_vec(), (b + 5).to_string().into_bytes()).unwrap();
    commit_applied(t).unwrap()
}

/// What a read that may meet a cutover between two locks gives: the sum
/// of the two rows, or 39424 (retryable).
fn whole_or_map_changed(first: i64, second: Result<i64>) {
    match second {
        Ok(b) => assert_eq!(
            first + b,
            2000,
            "it read x = {first} under a lock from before the cutover and then {b}: half of a transfer that committed after the cutover while that lock was held"
        ),
        Err(err) => {
            assert!(err.retryable, "{err}");
            assert_eq!(err.code(), Some(SprigCode::ShardMapChanged), "{err}");
        }
    }
}

/// SE2190: a transaction that share-locked row x before a cutover moved x
/// holds a lock a writer of x in its new shard doesn't meet. A transfer
/// from x to z (another table) commits after the cutover; a later locking
/// read of z must not hand back its half.
#[test]
fn a_share_lock_from_before_a_cutover_never_reads_half_a_transfer_after_it() {
    use crate::txn::LockRequest;
    let dir = TempDir::new("shards-share-half");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 31);
    let (x, z) = (key(0, 1, 7), key(0, 2, 1));
    let mut t1 = e.begin(TxnOptions::default()).unwrap();
    let a = lock_num(&mut t1, &x, LockRequest::for_share()).unwrap();
    assert_eq!(a, 1000);
    cutover(&e, UnitId(T), 31);
    transfer(&e, &x, &z);
    whole_or_map_changed(a, lock_num(&mut t1, &z, LockRequest::for_share()));
}

/// SE2190: as above, with a plain read of z: its read view opens after the
/// transfer committed.
#[test]
fn a_view_opened_after_a_cutover_never_shows_half_a_transfer_to_a_lock_holder() {
    use crate::txn::LockRequest;
    let dir = TempDir::new("shards-view-half");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 32);
    let (x, z) = (key(0, 1, 7), key(0, 2, 1));
    let mut t1 = e.begin(TxnOptions::default()).unwrap();
    let a = lock_num(&mut t1, &x, LockRequest::for_share()).unwrap();
    cutover(&e, UnitId(T), 32);
    transfer(&e, &x, &z);
    let b = t1.get(&z, ReadMode::Snapshot).and_then(|r| {
        r.expect_ready().map(|v| {
            String::from_utf8(v.unwrap().to_vec())
                .unwrap()
                .parse::<i64>()
                .unwrap()
        })
    });
    whole_or_map_changed(a, b);
}

/// SE2190 refuses nothing that can't see past the cutover: a read view
/// opened before it keeps reading (the transfer is above it), and the
/// transaction commits.
#[test]
fn a_view_from_before_a_cutover_reads_on_under_its_locks() {
    use crate::txn::LockRequest;
    let dir = TempDir::new("shards-view-before");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 33);
    let (w, x, z) = (key(0, 1, 3), key(0, 1, 7), key(0, 2, 1));
    let mut t1 = e.begin(TxnOptions::default()).unwrap();
    assert!(get_in(&mut t1, &w).is_some());
    let a = lock_num(&mut t1, &x, LockRequest::for_share()).unwrap();
    cutover(&e, UnitId(T), 33);
    transfer(&e, &x, &z);
    assert_eq!(get_in(&mut t1, &z).as_deref(), Some("1000"));
    assert_eq!(a, 1000);
    commit_applied(t1).unwrap();
    assert_eq!(get(&e, &z).as_deref(), Some("1005"));
}

fn get_in(t: &mut crate::txn::Txn, k: &[u8]) -> Option<String> {
    t.get(k, ReadMode::Snapshot)
        .unwrap()
        .expect_ready()
        .unwrap()
        .map(|b| String::from_utf8(b.to_vec()).unwrap())
}

/// SE2190: t1 share-locks x, then writes y (shard 0) from what it read, and
/// commits. If the cutover lands between its commit's check of its maps
/// and its commit timestamp, a writer of x in its new shard commits in
/// between, below t1, though t1 read x before that writer changed it: a
/// read view between the two would see the writer's x and not t1's y. The
/// commit holds the cutover back instead (or t1 rolls back with 39424).
/// The test holds shard 0's commit latch to stop t1's commit right there.
#[test]
fn a_commit_that_share_locked_a_moving_row_takes_its_timestamp_before_the_cutover() {
    use crate::txn::LockRequest;
    let dir = TempDir::new("shards-share-window");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 34);
    let (x, y) = (key(0, 1, 7), key(0, 2, 1));
    let mut t1 = e.begin(TxnOptions::default()).unwrap();
    let a = lock_num(&mut t1, &x, LockRequest::for_share()).unwrap();
    let b = lock_num(&mut t1, &y, LockRequest::for_update()).unwrap();
    t1.put(y.clone(), (a + b).to_string().into_bytes()).unwrap();
    // A cutover held back is refused at once instead of waiting.
    e.shards().set_no_wait(true);
    let latch = e.txn_shared().latch(T);
    let held = latch.lock().unwrap();
    let committing = std::thread::spawn(move || commit_applied(t1));
    std::thread::sleep(Duration::from_millis(500));
    let cut_now = match e.propose_cutover(UnitId(T), 34, vec![1], 0, Durability::Local) {
        Ok(t) => {
            settle(&e, &t);
            true
        }
        Err(err) => {
            assert!(err.retryable, "{err}");
            false
        }
    };
    // A writer of x in its new shard while t1's commit waits (when the
    // cutover went through).
    let write_x = |e: &Engine| {
        let mut t2 = e.begin(TxnOptions::default()).unwrap();
        let v = lock_num(&mut t2, &x, LockRequest::for_update()).unwrap();
        t2.put(x.clone(), (v - 5).to_string().into_bytes()).unwrap();
        commit_applied(t2).unwrap()
    };
    let early = cut_now.then(|| write_x(&e));
    drop(held);
    let t1_done = committing.join().unwrap();
    let t2_cts = early.unwrap_or_else(|| {
        cutover(&e, UnitId(T), 34);
        write_x(&e)
    });
    match t1_done {
        Ok(t1_cts) => assert!(
            t1_cts < t2_cts,
            "t1 read x before t2 changed it, yet committed above t2 ({t1_cts:?} > {t2_cts:?}): a view at t2's timestamp sees t2's x without t1's y"
        ),
        Err(err) => {
            assert!(err.retryable, "{err}");
            assert_eq!(err.code(), Some(SprigCode::ShardMapChanged), "{err}");
        }
    }
}

/// SE2191: a map derived before a cutover and cached after it would place
/// keys by the old map until the next change; the cache refuses it.
#[test]
fn a_map_derived_before_a_cutover_is_not_cached_after_it() {
    let dir = TempDir::new("shards-map-cache");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 35);
    let sh = e.shards();
    let changes = sh.map_gen();
    let before = sh.derive_map(T, 1).map(Arc::new);
    assert!(before.is_none(), "not sharded before the cutover");
    cutover(&e, UnitId(T), 35);
    sh.cache_map(changes, T, 1, before);
    assert!(
        e.object_map(T, 1).is_some(),
        "the map derived before the cutover was cached after it"
    );
}

/// SE2193: an XA branch whose writes were placed under a map a cutover
/// replaced is refused at XA PREPARE with 39424 (retryable), not prepared
/// with writes its XA COMMIT could never apply.
#[test]
fn an_xa_prepare_after_a_cutover_moved_its_writes_is_refused() {
    use crate::txn::LockRequest;
    let dir = TempDir::new("shards-xa-cut");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 37);
    let x = key(0, 1, 7);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let a = lock_num(&mut t, &x, LockRequest::for_update()).unwrap();
    t.put(x.clone(), (a - 5).to_string().into_bytes()).unwrap();
    cutover(&e, UnitId(T), 37);
    let err = t
        .xa_prepare(b"atomfix3-xa")
        .map(|_| ())
        .expect_err("prepared writes placed under the map the cutover replaced");
    assert!(err.retryable, "{err}");
    assert_eq!(err.code(), Some(SprigCode::ShardMapChanged), "{err}");
}

/// An XA branch of a transfer of 5 from `x` to `z` (both locked FOR
/// UPDATE), prepared under `xid`; the prepare is durable.
fn xa_transfer(e: &Engine, x: &[u8], z: &[u8], xid: &[u8]) -> Result<()> {
    use crate::txn::LockRequest;
    let mut t = e.begin(TxnOptions::default())?;
    let a = lock_num(&mut t, x, LockRequest::for_update())?;
    let b = lock_num(&mut t, z, LockRequest::for_update())?;
    t.put(x.to_vec(), (a - 5).to_string().into_bytes())?;
    t.put(z.to_vec(), (b + 5).to_string().into_bytes())?;
    t.xa_prepare(xid)?.wait()
}

fn xa_path(e: &Engine) -> Arc<dyn crate::txn::CommitPath> {
    Arc::new(e.clone())
}

/// `XA COMMIT` of `xid`, waited for until it is applied.
fn xa_commit(e: &Engine, xid: &[u8]) -> Result<()> {
    let c = crate::txn::Txn::xa_commit(&xa_path(e), xid)?;
    c.wait()?;
    match c.log_ticket() {
        Some(l) => l.wait_applied(),
        None => Ok(()),
    }
}

/// A cutover proposed now: `true` when it applied, `false` when it was
/// held back by a prepared XA branch (39470, naming `xid`).
fn try_cutover(e: &Engine, job: u64, xid: &str) -> bool {
    match e.propose_cutover(UnitId(T), job, vec![1], 0, Durability::Local) {
        Ok(t) => {
            settle(e, &t);
            e.split_state(UnitId(T))
                .is_some_and(|s| s.spec.job == job && s.phase == Phase::Retired)
        }
        Err(err) => {
            assert_eq!(err.code(), Some(SprigCode::ShardBusy), "{err}");
            assert!(err.retryable, "{err}");
            assert!(err.to_string().contains(xid), "{err}");
            false
        }
    }
}

/// Object 1's 16 rows and object 2's row sum to 17,000, the split cut
/// over, and row `id` of object 1 reads `want` from the shard `spec`
/// routes it to.
fn bank_whole(e: &Engine, spec: &SplitSpec, id: i32, want: &str) {
    let mut sum = 0i64;
    for i in 0..16 {
        sum += get(e, &key(0, 1, i)).unwrap().parse::<i64>().unwrap();
    }
    sum += get(e, &key(0, 2, 1)).unwrap().parse::<i64>().unwrap();
    assert_eq!(sum, 17_000, "the bank's total");
    assert!(e.object_map(T, 1).is_some(), "the split cut over");
    let placed = key(target_of(spec, &key(0, 1, id)), 1, id);
    assert_eq!(
        get(e, &placed).as_deref(),
        Some(want),
        "the row in its new shard"
    );
}

/// `split_ready`'s spec, for routing.
fn ready_spec(job: u64) -> SplitSpec {
    SplitSpec {
        job,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    }
}

/// SE2195 (SE2193's case 2): an XA branch prepared with a write in the
/// moving span holds the cutover back until its XA COMMIT; the commit then
/// lands, and the row is in its new shard after the cutover. Before, the
/// cutover went ahead and left the prepared write in the retired span:
/// XA COMMIT was refused (39110) on every try.
#[test]
fn a_cutover_waits_for_a_prepared_xa_write_in_its_span() {
    let dir = TempDir::new("shards-xa-hold");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 38);
    let (x, z) = (key(0, 1, 7), key(0, 2, 1));
    xa_transfer(&e, &x, &z, b"af4-hold").unwrap();
    let cut = try_cutover(&e, 38, "af4-hold");
    if !cut {
        let (xid, _) = e
            .cutover_xa_hold(UnitId(T), 38)
            .expect("the hold is reported");
        assert_eq!(xid, b"af4-hold");
    }
    xa_commit(&e, b"af4-hold").unwrap_or_else(|err| {
        panic!("XA COMMIT of the branch prepared before the cutover (cut over first: {cut}): {err}")
    });
    assert!(
        cut || try_cutover(&e, 38, "-"),
        "the cutover goes once the branch is committed"
    );
    assert!(e.cutover_xa_hold(UnitId(T), 38).is_none());
    bank_whole(&e, &ready_spec(38), 7, "995");
    assert_eq!(get(&e, &z).as_deref(), Some("1005"));
}

/// SE2195: the hold survives a restart (the branch is read back from its
/// prepare record); XA COMMIT after the restart lands, then the cutover.
#[test]
fn a_prepared_xa_branch_holds_the_cutover_across_a_restart() {
    let dir = TempDir::new("shards-xa-restart");
    let (x, z) = (key(0, 1, 7), key(0, 2, 1));
    {
        let e = Engine::open(cfg(dir.path())).unwrap();
        split_ready(&e, 39);
        xa_transfer(&e, &x, &z, b"af4-restart").unwrap();
    }
    let e = Engine::open(cfg(dir.path())).unwrap();
    assert_eq!(e.split_state(UnitId(T)).unwrap().phase, Phase::Building);
    let cut = try_cutover(&e, 39, "af4-restart");
    assert_eq!(
        crate::txn::Txn::xa_recover(&xa_path(&e)),
        vec![b"af4-restart".to_vec()]
    );
    xa_commit(&e, b"af4-restart")
        .unwrap_or_else(|err| panic!("XA COMMIT after the restart (cut over first: {cut}): {err}"));
    assert!(cut || try_cutover(&e, 39, "-"));
    bank_whole(&e, &ready_spec(39), 7, "995");
}

/// SE2195: XA ROLLBACK releases the hold; a branch that only locked a
/// moving row exclusively holds it too; one with nothing in the span
/// holds nothing.
#[test]
fn xa_rollback_releases_the_cutover_and_only_branches_in_the_span_hold_it() {
    use crate::txn::LockRequest;
    let dir = TempDir::new("shards-xa-release");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 40);
    let (x, z) = (key(0, 1, 7), key(0, 2, 1));
    // Locked FOR UPDATE, not written.
    let mut t = e.begin(TxnOptions::default()).unwrap();
    lock_num(&mut t, &x, LockRequest::for_update()).unwrap();
    let b = lock_num(&mut t, &z, LockRequest::for_update()).unwrap();
    t.put(z.clone(), (b + 1).to_string().into_bytes()).unwrap();
    t.xa_prepare(b"af4-lock").unwrap().wait().unwrap();
    assert!(
        !try_cutover(&e, 40, "af4-lock"),
        "an exclusive lock in the span holds the cutover"
    );
    crate::txn::Txn::xa_rollback(&xa_path(&e), b"af4-lock")
        .unwrap()
        .wait()
        .unwrap();
    // Outside the span (object 2 stays in shard 0): no hold.
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let b = lock_num(&mut t, &z, LockRequest::for_update()).unwrap();
    t.put(z.clone(), (b + 1).to_string().into_bytes()).unwrap();
    t.xa_prepare(b"af4-out").unwrap().wait().unwrap();
    assert!(
        try_cutover(&e, 40, "-"),
        "the cutover goes after the rollback"
    );
    xa_commit(&e, b"af4-out").unwrap();
    assert_eq!(get(&e, &z).as_deref(), Some("1001"));
    assert_eq!(get(&e, &x).as_deref(), Some("1000"));
}

/// SE2195: an XA PREPARE whose branch wrote into a span whose cutover is
/// on its way (the fence closed) ends with 39424, so it never lands
/// between the cutover's look for prepared branches and its apply.
#[test]
fn an_xa_prepare_while_the_fence_is_closed_is_refused() {
    use crate::txn::LockRequest;
    let dir = TempDir::new("shards-xa-fence");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 41);
    let x = key(0, 1, 7);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let a = lock_num(&mut t, &x, LockRequest::for_update()).unwrap();
    t.put(x.clone(), (a - 5).to_string().into_bytes()).unwrap();
    e.shards().set_no_wait(true);
    e.shards()
        .fenced_propose(UnitId(T), 41, &|| false, &|| None, || Ok(()))
        .unwrap();
    let err = t
        .xa_prepare(b"af4-fence")
        .map(|_| ())
        .expect_err("a prepare into a fenced span");
    assert_eq!(err.code(), Some(SprigCode::ShardMapChanged), "{err}");
    e.lift_cutover_fence(UnitId(T));
    assert!(crate::txn::Txn::xa_recover(&xa_path(&e)).is_empty());
}

/// A shard unit's own outbox rows (a dead letter of one of its queues,
/// SE1657: `E,2` under the shard) survive a re-split of the shard, written
/// before and during the build, and go together to its first target; a
/// merge carries them into the merged shard. Before, the copy dropped
/// them (they follow no queue slot).
#[test]
fn a_shard_units_outbox_rows_follow_its_resplit_and_merge() {
    let dir = TempDir::new("shards-queue-outbox");
    let e = Engine::open(cfg(dir.path())).unwrap();
    let tu = UnitId(T);
    let queues: Vec<u64> = (1..=48).collect();
    for &q in &queues {
        plain(&e, tu, &[(qmsg(q, 1), "m1")], &[]).unwrap();
    }
    step(&e, tu, &SplitCmd::Build(queue_spec(71)));
    copy_all(&e, tu, 71, 1_000);
    cutover(&e, tu, 71);
    let s2 = shard_unit(T, 2).unwrap();
    let s3 = shard_unit(T, 3).unwrap();
    let o = |id: u64, shard: u32| with_shard(&qout(id), shard);
    // The shard units are being born: retried until they take writes.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    for (u, k) in [(s2, o(1, 2)), (s3, o(9, 3))] {
        loop {
            match plain(&e, u, &[(k.clone(), "dead")], &[]) {
                Ok(()) => break,
                Err(err) if std::time::Instant::now() < deadline => {
                    assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err}");
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(err) => panic!("{err}"),
            }
        }
    }
    plain(&e, s2, &[(o(2, 2), "dead2")], &[]).unwrap();
    // Shard 2 (queue slots 0..512) in halves; a row written while it builds
    // is mirrored, one deleted is gone.
    let resplit = SplitSpec {
        job: 72,
        tenant: T,
        sources: vec![2],
        objects: vec![],
        targets: vec![
            Target { lo: 0, shard: 4 },
            Target {
                lo: rules::queue_slot_hash(256),
                shard: 5,
            },
        ],
        dist: vec![(keys::QUEUES_OBJECT, Placement::QueueName)],
    };
    step(&e, s2, &SplitCmd::Build(resplit));
    plain(&e, s2, &[(o(3, 2), "dead3")], &[o(2, 2)]).unwrap();
    copy_all(&e, s2, 72, 1_000);
    cutover(&e, s2, 72);
    for (id, want) in [(1, Some("dead")), (2, None), (3, Some("dead3"))] {
        assert_eq!(raw(&e, &o(id, 4)).as_deref(), want, "row {id} in shard 4");
        assert_eq!(raw(&e, &o(id, 5)), None, "row {id} in shard 5");
    }
    // Shards 4 and 5 merge into 6 (both sources build, then cut over).
    let (s4, s5) = (shard_unit(T, 4).unwrap(), shard_unit(T, 5).unwrap());
    let merge = SplitSpec {
        job: 73,
        tenant: T,
        sources: vec![4, 5],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: vec![(keys::QUEUES_OBJECT, Placement::QueueName)],
    };
    for u in [s4, s5] {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match e.propose_split(u, &SplitCmd::Build(merge.clone()), Durability::Local) {
                Ok(t) => {
                    settle(&e, &t);
                    break;
                }
                Err(err) if std::time::Instant::now() < deadline => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(err) => panic!("{err}"),
            }
        }
        copy_all(&e, u, 73, 1_000);
    }
    cutover(&e, s4, 73);
    cutover(&e, s5, 73);
    assert_eq!(raw(&e, &o(1, 6)).as_deref(), Some("dead"));
    assert_eq!(raw(&e, &o(3, 6)).as_deref(), Some("dead3"));
    // Shard 3's row stayed with shard 3, and nothing went home.
    assert_eq!(raw(&e, &o(9, 3)).as_deref(), Some("dead"));
    for id in [1, 3, 9] {
        assert_eq!(raw(&e, &qout(id)), None, "row {id} home");
    }
}

/// SE2290: a branch across units (the tenant's unit and a shard) keeps a
/// share record in the shard's unit. A merge of that shard waits for the
/// branch (39470, naming it) like any cutover of a span it holds rows of,
/// and once `XA COMMIT` applied the share, no share record is left and the
/// merge cuts over with the bank whole.
#[test]
fn a_merge_of_a_unit_holding_an_xa_share_waits_for_it_and_leaves_no_share_record() {
    let dir = TempDir::new("shards-xa-share-merge");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 52);
    cutover(&e, UnitId(T), 52);
    let spec = ready_spec(52);
    let x = key(target_of(&spec, &key(0, 1, 7)), 1, 7);
    let z = key(0, 2, 1);
    let su = UnitId(crate::txn::CommitPath::unit_of(&e, &x));
    assert_ne!(su.0, T, "the row is in a shard's unit");
    xa_transfer(&e, &x, &z, b"af6-share").unwrap();
    // The record is in the unit of the branch's first write (in key
    // order); the share in the other one.
    let other = if x < z { &z } else { &x };
    let share_unit = crate::txn::CommitPath::unit_of(&e, other);
    let share = crate::txn::xa::share_key(share_unit, b"af6-share");
    let has_share = |e: &Engine| {
        crate::txn::CommitPath::store(e)
            .get(crate::store::Cf::Data, &share, crate::store::ReadTier::All)
            .unwrap()
            .expect_ready()
            .unwrap()
            .is_some()
    };
    // The share record is the store's once its entry is applied.
    let until_share = |want: bool| {
        let t0 = std::time::Instant::now();
        while has_share(&e) != want && t0.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(10));
        }
        has_share(&e)
    };
    assert!(
        until_share(true),
        "the branch's other unit holds its share record"
    );
    let (s2, s3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
    let merge = SplitSpec {
        job: 53,
        tenant: T,
        sources: vec![2, 3],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: Vec::new(),
    };
    for u in [s2, s3] {
        step(&e, u, &SplitCmd::Build(merge.clone()));
        copy_all(&e, u, 53, 1 << 20);
    }
    match e.propose_cutover(su, 53, vec![1], 0, Durability::Local) {
        Ok(_) => panic!("the merge cut over under a prepared branch's share"),
        Err(err) => {
            assert_eq!(err.code(), Some(SprigCode::ShardBusy), "{err}");
            assert!(err.to_string().contains("af6-share"), "{err}");
        }
    }
    xa_commit(&e, b"af6-share").unwrap();
    e.resolve_cross_unit();
    assert!(
        !until_share(false),
        "no share record is left after the commit"
    );
    assert_eq!(get(&e, &x).as_deref(), Some("995"));
    assert_eq!(get(&e, &z).as_deref(), Some("1005"));
    for u in [s2, s3] {
        cutover(&e, u, 53);
    }
    let mut sum = get(&e, &z).unwrap().parse::<i64>().unwrap();
    for i in 0..16 {
        sum += get(&e, &key(0, 1, i)).unwrap().parse::<i64>().unwrap();
    }
    assert_eq!(sum, 17_000, "the bank's total after the merge");
}

/// SE2293: while a cutover waits for a prepared XA branch in its span, a
/// new `XA PREPARE` there is refused (39470, retryable), so the branches
/// already prepared drain and the cutover goes. Before, each new branch
/// held the span again: under the M17 bank's XA writers a split waited
/// 300 s behind branch after branch (none prepared for long) and was
/// given up.
#[test]
fn a_cutover_held_by_a_prepared_branch_refuses_new_branches_in_its_span() {
    let dir = TempDir::new("shards-xa-drain");
    let e = Engine::open(cfg(dir.path())).unwrap();
    split_ready(&e, 54);
    let (x, z) = (key(0, 1, 7), key(0, 2, 1));
    xa_transfer(&e, &x, &z, b"af6-first").unwrap();
    assert!(
        !try_cutover(&e, 54, "af6-first"),
        "the first branch holds the cutover"
    );
    // A second branch in the span, on other rows.
    let refused = xa_transfer(&e, &key(0, 1, 8), &key(0, 1, 9), b"af6-second");
    let err = refused.expect_err("a new branch in a span whose cutover waits is refused");
    assert_eq!(err.code(), Some(SprigCode::ShardBusy), "{err}");
    assert!(err.retryable, "{err}");
    xa_commit(&e, b"af6-first").unwrap();
    assert!(
        try_cutover(&e, 54, "-"),
        "the cutover goes once the first branch is committed"
    );
    bank_whole(&e, &ready_spec(54), 7, "995");
}

/// SE2364's test pause: a cutover of job [`CUTOVER_PAUSE_JOB`] waits this
/// many milliseconds after it read each target's birth record, so two
/// sources' cutovers applied at once both read it before either wrote it
/// (as they did without the latch). Other tests' jobs never wait.
static CUTOVER_PAUSE: AtomicU64 = AtomicU64::new(0);
const CUTOVER_PAUSE_JOB: u64 = 2364;

pub(super) fn cutover_pause(job: u64) {
    let ms = CUTOVER_PAUSE.load(Ordering::Acquire);
    if ms > 0 && job == CUTOVER_PAUSE_JOB {
        std::thread::sleep(Duration::from_millis(ms));
    }
}

/// SE2364: tenant `T`'s table split into shards 2 and 3, then a merge of
/// both into shard 6 built and copied on each source, its cutovers not yet
/// applied. Returns the units of shards 2, 3 and 6.
fn a_merge_ready_to_cut_over(e: &Engine) -> (UnitId, UnitId, UnitId) {
    let tu = UnitId(T);
    for i in 0..16 {
        put(e, key(0, 1, i), "1000").unwrap();
    }
    let split = SplitSpec {
        job: 2363,
        tenant: T,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    step(e, tu, &SplitCmd::Build(split));
    copy_all(e, tu, 2363, 1 << 20);
    cutover(e, tu, 2363);
    let (s2, s3, s6) = (
        shard_unit(T, 2).unwrap(),
        shard_unit(T, 3).unwrap(),
        shard_unit(T, 6).unwrap(),
    );
    let merge = SplitSpec {
        job: CUTOVER_PAUSE_JOB,
        tenant: T,
        sources: vec![2, 3],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: Vec::new(),
    };
    for s in [s2, s3] {
        step(e, s, &SplitCmd::Build(merge.clone()));
        copy_all(e, s, CUTOVER_PAUSE_JOB, 1 << 20);
    }
    (s2, s3, s6)
}

/// The merge's cutover of source `s` as its log's next entry.
fn cutover_entry(e: &Engine, s: UnitId) -> crate::log::LogEntry {
    let cmd = SplitCmd::Cutover {
        job: CUTOVER_PAUSE_JOB,
        voters: vec![1],
        init_index: 0,
        cut_ts: 0,
    };
    crate::log::LogEntry::new(1, e.consensus().applied_index(s) + 1, cmd.payload(s))
}

/// SE2364: a merge's two sources cut over at once on two threads, as a
/// restart's replay (or a replica) applies their logs on two apply threads.
/// The target is born, takes writes, and is still whole after a reopen.
/// Before, each cutover read the target's birth record before the other
/// wrote it, so the record named one source: the target stayed half born,
/// and every write into it was refused (39110) for good.
#[test]
fn a_merges_cutovers_applied_at_once_give_birth_to_its_target() {
    let dir = TempDir::new("shards-cutovers-at-once");
    let mut e = Engine::open(cfg(dir.path())).unwrap();
    let (s2, s3, s6) = a_merge_ready_to_cut_over(&e);
    // Both cutovers through the state machine, each on a thread of its
    // own, the second starting while the first waits after its read.
    CUTOVER_PAUSE.store(300, Ordering::Release);
    let sm = e.state_machine();
    let threads: Vec<_> = [s2, s3]
        .into_iter()
        .enumerate()
        .map(|(i, s)| {
            let entry = cutover_entry(&e, s);
            let sm = Arc::clone(&sm);
            std::thread::spawn(move || {
                if i > 0 {
                    std::thread::sleep(Duration::from_millis(100));
                }
                sm.apply(s, &[entry]).unwrap();
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    drop(sm);
    CUTOVER_PAUSE.store(0, Ordering::Release);
    for s in [s2, s3] {
        let phase = e
            .split_states(s)
            .into_iter()
            .find(|st| st.spec.job == CUTOVER_PAUSE_JOB)
            .map(|st| st.phase);
        assert_eq!(phase, Some(Phase::Retired));
    }
    let whole = |e: &Engine, when: &str| {
        assert!(
            e.unit_whole(s6),
            "{when}: both sources cut over, but the target is half born"
        );
    };
    whole(&e, "after the cutovers");
    put(&e, key(6, 1, 1000), "after").unwrap();
    drop(e);
    e = Engine::open(cfg(dir.path())).unwrap();
    whole(&e, "after a reopen");
    put(&e, key(6, 1, 1001), "reopened").unwrap();
    assert_eq!(get(&e, &key(6, 1, 1000)).as_deref(), Some("after"));
    a_replayed_cutover_changes_nothing(&e, [s2, s3], s6);
    whole(&e, "after the cutovers replayed");
    put(&e, key(6, 1, 1002), "replayed").unwrap();
}

/// A crash between a cutover's own write and its group's applied index
/// replays the entry (SE2364): each source's cutover applied again changes
/// nothing: no shard counted twice in the target's birth record, no birth
/// told again, each source's cut kept.
fn a_replayed_cutover_changes_nothing(e: &Engine, sources: [UnitId; 2], target: UnitId) {
    let record = || {
        let b = e
            .store()
            .get(
                Cf::Data,
                &keys::unit_meta_key(target.0, BORN),
                crate::store::ReadTier::All,
            )
            .unwrap()
            .expect_ready()
            .unwrap()
            .unwrap();
        BornRecord::decode(&b).unwrap()
    };
    let cut_ts = || {
        sources.map(|u| {
            e.split_states(u)
                .into_iter()
                .find(|st| st.spec.job == CUTOVER_PAUSE_JOB)
                .unwrap()
                .cut_ts
        })
    };
    let before = record();
    let mut cut = before.cut.clone();
    cut.sort_unstable();
    assert_eq!(cut, vec![2, 3], "the target's birth record");
    let cuts = cut_ts();
    let told = Arc::new(Mutex::new(Vec::new()));
    let heard = Arc::clone(&told);
    let l: BornListener = Arc::new(move |b: &Born| heard.lock().unwrap().push(b.unit));
    e.on_unit_born(&l);
    let sm = e.state_machine();
    for s in sources {
        sm.apply(s, &[cutover_entry(e, s)]).unwrap();
    }
    assert_eq!(record().encode(), before.encode(), "a replayed cutover");
    assert_eq!(cut_ts(), cuts, "a replayed cutover moved a source's cut");
    assert!(
        told.lock().unwrap().is_empty(),
        "a replayed cutover told a birth again: {:?}",
        told.lock().unwrap()
    );
}
