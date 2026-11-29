//! The apply-time vector index over a real engine: a build of the rows
//! already there, changes followed from the log, filters, a restart that
//! loads the saved graph and replays the log after it, a damaged file, and
//! a rebuild without removed vectors. Answers are checked against an exact
//! scan of the same rows.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::ids::{DbId, ObjectId};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{EngineConfig, StoreKind};
use sprig_exec::VectorIndexes as _;

use super::*;
use crate::engine::applyidx::{IndexStore, Phase};
use crate::engine::keys::Space;
use crate::engine::row::{self, Datum};
use crate::engine::table;

const TENANT: u64 = 61_306_000_778;
const DIMS: usize = 16;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-gw-vec-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap_or_else(|e| panic!("{e}"));
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &std::path::Path) -> sprig_engine::Engine {
    let mut cfg = EngineConfig::new(dir);
    cfg.store = StoreKind::Rocks;
    cfg.checkpoint_interval = Duration::ZERO;
    sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"))
}

const T: &str = "CREATE TABLE `chunks` (\n  `id` int(11) NOT NULL,\n  `cat` int(11) DEFAULT NULL,\n  `emb` varbinary(64) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

fn def() -> Arc<TableDef> {
    table::parse(ObjectId(41), 3, DbId(1), T).unwrap_or_else(|e| panic!("{e}"))
}

/// A vector per id, deterministic; `gen` changes it.
fn vec_of(id: i64, generation: u64) -> Vec<f32> {
    let mut x = (id as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(generation.wrapping_mul(0xD1B5_4A32_D192_ED03))
        | 1;
    (0..DIMS)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            ((x >> 40) as f32 / (1u64 << 24) as f32) - 0.5
        })
        .collect()
}

fn bytes_of(v: &[f32]) -> Bytes {
    Bytes::from(v.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<u8>>())
}

async fn put(
    eng: &sprig_engine::Engine,
    def: &TableDef,
    sp: &Space,
    rows: &[(i64, i64, Option<Vec<f32>>)],
) {
    for part in rows.chunks(500) {
        let mut tx = Tx::begin(eng, TxnOptions::default()).unwrap_or_else(|e| panic!("{e}"));
        for (id, cat, v) in part {
            let r = vec![
                Datum::Int(*id),
                Datum::Int(*cat),
                v.as_ref()
                    .map_or(Datum::Null, |v| Datum::Bytes(bytes_of(v))),
            ];
            let k = keys::row_key(sp, def, &r[..1]).unwrap_or_else(|| panic!("key"));
            let val = row::encode(def, sp, &r).unwrap_or_else(|e| panic!("{e}"));
            tx.put(Bytes::from(k), val)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
        }
        tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
    }
}

async fn del(eng: &sprig_engine::Engine, def: &TableDef, sp: &Space, ids: &[i64]) {
    let mut tx = Tx::begin(eng, TxnOptions::default()).unwrap_or_else(|e| panic!("{e}"));
    for id in ids {
        let k = keys::row_key(sp, def, &[Datum::Int(*id)]).unwrap_or_else(|| panic!("key"));
        tx.delete(Bytes::from(k))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
}

/// What the table holds: id -> (cat, vector).
type Model = std::collections::BTreeMap<i64, (i64, Option<Vec<f32>>)>;

fn exact(model: &Model, q: &[f32], k: usize, keep: &dyn Fn(i64) -> bool) -> Vec<i64> {
    let mut all: Vec<(f64, i64)> = model
        .iter()
        .filter(|(id, _)| keep(**id))
        .filter_map(|(id, (_, v))| {
            v.as_ref()
                .map(|v| (sprig_vector::brute::distance(Metric::Euclidean, q, v), *id))
        })
        .collect();
    all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    all.into_iter().take(k).map(|x| x.1).collect()
}

fn ids(n: &Nearest) -> Vec<i64> {
    n.hits
        .iter()
        .map(|h| match h.row.first() {
            Some(Datum::Int(i)) => *i,
            other => panic!("{other:?}"),
        })
        .collect()
}

fn recall(got: &[i64], want: &[i64]) -> f64 {
    if want.is_empty() {
        return 1.0;
    }
    want.iter().filter(|x| got.contains(x)).count() as f64 / want.len() as f64
}

fn search(
    m: &Arc<Manager>,
    def: &TableDef,
    sp: &Space,
    q: &[f32],
    k: usize,
    keep: Option<RowKeep<'_>>,
) -> Option<Nearest> {
    // A graph still applying a burst of writes answers `None` (the caller
    // scans) until it catches up: wait for that here.
    for _ in 0..600 {
        if let Some(n) = m
            .nearest(TENANT, def, sp, 2, Metric::Euclidean, q, k, 64, keep)
            .unwrap_or_else(|e| panic!("{e}"))
        {
            return Some(n);
        }
        m.index_of(TENANT, def, sp, 2, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))?;
        std::thread::sleep(Duration::from_millis(100));
    }
    None
}

fn wait_ready(m: &Arc<Manager>, def: &TableDef, sp: &Space) -> Arc<VecIndex> {
    let ix = m
        .ensure_column(TENANT, def, sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    ix.handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    ix
}

fn check(m: &Arc<Manager>, def: &TableDef, sp: &Space, model: &Model, what: &str) {
    let mut sum = 0.0;
    let n = 20;
    for i in 0..n {
        let q = vec_of(10_000 + i, 7);
        let got = search(m, def, sp, &q, 10, None).unwrap_or_else(|| panic!("{what}: not ready"));
        let want = exact(model, &q, 10, &|_| true);
        // Distances are exact: every hit's is the stored vector's.
        for h in &got.hits {
            let Some(Datum::Int(id)) = h.row.first() else {
                panic!("row")
            };
            let v = model[id]
                .1
                .as_ref()
                .unwrap_or_else(|| panic!("{what}: a row without a vector came back"));
            let d = sprig_vector::brute::distance(Metric::Euclidean, &q, v);
            assert!((d - h.distance).abs() < 1e-9, "{what}: distance");
        }
        sum += recall(&ids(&got), &want);
    }
    let r = sum / f64::from(n as u32);
    assert!(r >= 0.95, "{what}: recall@10 {r}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)] // one scenario: build, follow, filter, restart, damage, rebuild
async fn builds_follows_recovers_and_rebuilds() {
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    let dir = TempDir::new();
    let def = def();
    let mut model = Model::new();
    let rows = |lo: i64, hi: i64, generation: u64| -> Vec<(i64, i64, Option<Vec<f32>>)> {
        (lo..hi)
            .map(|id| (id, id % 10, Some(vec_of(id, generation))))
            .collect()
    };
    let note = |model: &mut Model, rs: &[(i64, i64, Option<Vec<f32>>)]| {
        for (id, c, v) in rs {
            model.insert(*id, (*c, v.clone()));
        }
    };
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(TENANT, 41, Vec::new(), false, &def);
        // No index yet: the caller searches exactly.
        assert!(search(&m, &def, &sp, &vec_of(1, 0), 10, None).is_none());
        // Rows before the index: the build reads them.
        let first = rows(0, 3_000, 0);
        put(&eng, &def, &sp, &first).await;
        note(&mut model, &first);
        let ix = wait_ready(&m, &def, &sp);
        assert_eq!(ix.sizes().0, 3_000);
        check(&m, &def, &sp, &model, "after the build");
        // Rows after: the log brings them; NULL vectors stay out.
        let more = rows(3_000, 5_000, 0);
        put(&eng, &def, &sp, &more).await;
        note(&mut model, &more);
        let nulls: Vec<(i64, i64, Option<Vec<f32>>)> =
            (5_000..5_010).map(|i| (i, 1, None)).collect();
        put(&eng, &def, &sp, &nulls).await;
        note(&mut model, &nulls);
        // Updates (new vectors) and deletes.
        let changed = rows(0, 500, 1);
        put(&eng, &def, &sp, &changed).await;
        note(&mut model, &changed);
        let gone: Vec<i64> = (500..800).collect();
        del(&eng, &def, &sp, &gone).await;
        for g in &gone {
            model.remove(g);
        }
        check(&m, &def, &sp, &model, "following the log");
        assert_eq!(ix.sizes().0, 5_000 - 300);
        // A filter on the rows: only rows it keeps, still the nearest.
        let q = vec_of(77_777, 3);
        let keep = |_: &[u8], r: &[Datum]| matches!(r.get(1), Some(Datum::Int(c)) if *c == 3);
        let got = search(&m, &def, &sp, &q, 10, Some(&keep)).unwrap_or_else(|| panic!("ready"));
        let want = exact(&model, &q, 10, &|id| model[&id].0 == 3);
        assert!(got.hits.iter().all(|h| keep(&h.key, &h.row)));
        assert!(recall(&ids(&got), &want) >= 0.9, "{:?} {want:?}", ids(&got));
        // The planner's call: primary keys, nearest first.
        let sv = StmtVectors::new(
            &m,
            vec![StmtTable {
                schema: "db".into(),
                name: "chunks".into(),
                tenant: TENANT,
                def: Arc::clone(&def),
                sp: sp.clone(),
            }],
        )
        .unwrap_or_else(|| panic!("no searches"));
        let spec = sprig_exec::VecSpec {
            schema: "db".into(),
            table: "chunks".into(),
            column: "emb".into(),
            metric: sprig_exec::VecMetric::Euclidean,
        };
        let hits = sv
            .nearest(&spec, &q, 25, 64)
            .unwrap_or_else(|e| panic!("{e:?}"))
            .unwrap_or_else(|| panic!("ready"));
        assert_eq!(hits.keys.len(), 25);
        let want = exact(&model, &q, 25, &|_| true);
        let got: Vec<i64> = hits
            .keys
            .iter()
            .map(|k| match k.first() {
                Some(Datum::Int(i)) => *i,
                o => panic!("{o:?}"),
            })
            .collect();
        assert!(recall(&got, &want) >= 0.9);
        let cos = sprig_exec::VecSpec {
            metric: sprig_exec::VecMetric::Cosine,
            ..spec.clone()
        };
        assert!(
            sv.nearest(&cos, &q, 5, 64)
                .unwrap_or_else(|e| panic!("{e:?}"))
                .is_none()
        );
        // The build saved the graph; the changes since are only in the log
        // (the file is written once a minute): the floor stays at the file.
        let floor = eng.log_floor_of(ix.def.unit(), &ix.def.floor_name());
        assert!(
            floor.is_some_and(|f| f < eng.last_applied_of(ix.def.unit())),
            "{floor:?}"
        );
        m.shutdown();
    }
    // A restart: the graph loads from its file and the log replays after it.
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(TENANT, 41, Vec::new(), false, &def);
        let ix = m
            .index_of(TENANT, &def, &sp, 2, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("the index didn't reopen"));
        assert_eq!(ix.phase(), Phase::Ready);
        let more = rows(6_000, 6_500, 0);
        put(&eng, &def, &sp, &more).await;
        note(&mut model, &more);
        check(&m, &def, &sp, &model, "after a restart");
        assert_eq!(ix.sizes().0, 5_000 - 300 + 500);
        // Removing past a fifth of the graph: rebuilt without them.
        let gone: Vec<i64> = (0..2_000).collect();
        del(&eng, &def, &sp, &gone).await;
        for g in &gone {
            model.remove(g);
        }
        check(&m, &def, &sp, &model, "after many removals");
        let mut rebuilt = false;
        for _ in 0..100 {
            put(&eng, &def, &sp, &[(9_999, 1, Some(vec_of(9_999, 0)))]).await;
            check(
                &m,
                &def,
                &sp,
                &{
                    let mut x = model.clone();
                    x.insert(9_999, (1, Some(vec_of(9_999, 0))));
                    x
                },
                "during a rebuild",
            );
            let clean = ix.kind.read_graph().as_ref().is_some_and(|g| g.dead() == 0);
            if clean {
                rebuilt = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        model.insert(9_999, (1, Some(vec_of(9_999, 0))));
        assert!(rebuilt, "no rebuild");
        check(&m, &def, &sp, &model, "after the rebuild");
        // The unit took a snapshot (its rows came in without the log):
        // the graph is built again from the rows and answers as before.
        let unit = ix.def.unit();
        m.d.reset_unit(unit, eng.last_applied_of(unit));
        for _ in 0..200 {
            if ix.phase() == Phase::Ready && ix.sizes().0 > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        check(&m, &def, &sp, &model, "after a snapshot's reset");
        m.shutdown();
    }
    // A damaged file: the index is built again from the rows.
    {
        let file = on_disk(&dir.0.join(ROOT))
            .into_iter()
            .next()
            .unwrap_or_else(|| panic!("no index on disk"))
            .1
            .join("graph.bin");
        // The header's node count damaged: refused before any allocation,
        // the node comes up and searches exactly until it is built again.
        let mut b = std::fs::read(&file).unwrap_or_else(|e| panic!("{e}"));
        b[25..33].copy_from_slice(&(1u64 << 31).to_le_bytes());
        std::fs::write(&file, &b).unwrap_or_else(|e| panic!("{e}"));
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(TENANT, 41, Vec::new(), false, &def);
        assert!(
            m.index_of(TENANT, &def, &sp, 2, Metric::Euclidean)
                .unwrap_or_else(|e| panic!("{e}"))
                .is_none()
        );
        wait_ready(&m, &def, &sp);
        check(&m, &def, &sp, &model, "rebuilt after damage");
        // The table goes: the index and its files go.
        m.retain_tables(TENANT, &|_| false);
        assert!(on_disk(&dir.0.join(ROOT)).is_empty());
        m.shutdown();
    }
}

#[test]
fn stored_vectors_decode_only_when_they_are_vectors() {
    assert_eq!(
        floats_of(&Datum::Bytes(bytes_of(&[1.0, -2.5]))),
        Some(vec![1.0, -2.5])
    );
    assert_eq!(floats_of(&Datum::Bytes(Bytes::from_static(b"abc"))), None);
    assert_eq!(floats_of(&Datum::Bytes(Bytes::new())), None);
    assert_eq!(floats_of(&Datum::Null), None);
    assert_eq!(floats_of(&Datum::Bytes(bytes_of(&[f32::NAN]))), None);
}

/// The tests that press the node's memory, one at a time.
fn pressure() -> &'static tokio::sync::Mutex<()> {
    static P: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    P.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// An index whose rows can't be indexed: the framework's failure path.
struct Failing;

impl IndexStore for Failing {
    fn upsert(&self, _key: &[u8], _row: &Bytes, _seq: u64) -> sprig_common::Result<()> {
        Err(SprigError::internal("this index refuses every row"))
    }
    fn delete(&self, _key: &[u8]) -> sprig_common::Result<()> {
        Ok(())
    }
    fn clear(&self) -> sprig_common::Result<()> {
        Ok(())
    }
    fn commit(&self, _applied: u64) -> sprig_common::Result<()> {
        Ok(())
    }
}

fn trims_past(eng: &sprig_engine::Engine, unit: sprig_engine::UnitId, past: u64) -> bool {
    eng.checkpoint().unwrap_or_else(|e| panic!("{e}"));
    eng.log_first_index_of(unit).is_none_or(|f| f > past)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)] // two failures, each with its floor, trim, budget and retry
async fn a_failed_index_holds_no_floor_or_memory_and_is_built_again() {
    const T2: u64 = 61_306_000_779;
    let _one = pressure().lock().await;
    let dir = TempDir::new();
    let mut cfg = EngineConfig::new(&dir.0);
    cfg.store = StoreKind::Rocks;
    cfg.checkpoint_interval = Duration::ZERO;
    // A 20 MB engine: 2 MB for apply-time indexes, 1 MB for one tenant.
    cfg.budget.engine_mb = 20;
    let eng = sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"));
    let def = def();
    let sp = Space::plain(T2, 41, Vec::new(), false, &def);
    let unit = sprig_engine::Engine::unit_of_tenant(T2);
    let rows: Vec<(i64, i64, Option<Vec<f32>>)> = (0..8_000)
        .map(|id| (id, id % 10, Some(vec_of(id, 0))))
        .collect();
    put(&eng, &def, &sp, &rows).await;
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));

    // 1. Any index that fails (here one that refuses every row): no floor,
    //    the unit's log trims as if it weren't there.
    let before = eng.last_applied_of(unit);
    let h = m.d.register(
        "ai/test/failing".into(),
        unit,
        keys::rows_prefix(T2, 41, 0),
        Arc::new(Failing) as Arc<dyn IndexStore>,
        None,
    );
    assert!(h.wait_built(Duration::from_secs(30)).is_err());
    assert!(matches!(h.phase(), Phase::Failed(_)));
    assert!(eng.log_floor_of(unit, "ai/test/failing").is_none());
    put(&eng, &def, &sp, &[(9_000, 1, Some(vec_of(9_000, 0)))]).await;
    assert!(
        trims_past(&eng, unit, before),
        "a failed index kept the log"
    );
    m.d.drop_index(&h);

    // 2. A vector graph past the engine's index budget on a node short of
    //    memory: shed (paged out) at the charge before the batch goes in,
    //    its memory given back, no floor, the table's searches exact.
    PRESSED.store(true, std::sync::atomic::Ordering::Relaxed);
    let ix = m
        .ensure_column(T2, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    let err = ix
        .handle
        .wait_built(Duration::from_secs(60))
        .expect_err("shed");
    assert!(is_paged_out(&err.message), "{err}");
    assert!(
        m.states(T2, 41)
            .iter()
            .any(|(_, st)| st.starts_with("failed: paged out"))
    );
    for _ in 0..100 {
        if eng.budgets().index.used() == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        eng.budgets().index.used(),
        0,
        "the graph's memory went back"
    );
    assert!(ix.kind.read_graph().is_none());
    assert!(eng.log_floor_of(unit, &ix.def.floor_name()).is_none());
    let before = eng.last_applied_of(unit);
    put(&eng, &def, &sp, &[(9_001, 1, Some(vec_of(9_001, 0)))]).await;
    assert!(trims_past(&eng, unit, before), "a shed graph kept the log");
    assert!(
        m.nearest(
            T2,
            &def,
            &sp,
            2,
            Metric::Euclidean,
            &vec_of(5, 0),
            10,
            64,
            None
        )
        .unwrap_or_else(|e| panic!("{e}"))
        .is_none(),
        "a shed graph answers: the caller searches exactly"
    );
    // While the node stays short, it stays shed; once memory frees up the
    // next use (past the retry interval) builds it again from the rows,
    // past the engine's budget into the node's free memory.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let still = m
        .index_of(T2, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    assert_eq!(still.def.generation, ix.def.generation);
    PRESSED.store(false, std::sync::atomic::Ordering::Relaxed);
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    let rebuilt = m
        .index_of(T2, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    assert!(rebuilt.def.generation > ix.def.generation);
    rebuilt
        .handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rebuilt.sizes().0, 8_000 + 2);
    assert!(eng.budgets().index.used() > 0);
    m.shutdown();
}

/// Whether the index's graph is in the disk form.
fn on_disk_form(ix: &VecIndex) -> bool {
    ix.kind.read_graph().as_ref().is_some_and(Store::is_disk)
}

/// Writes one row and checks until `cond` holds (each write commits, and a
/// commit is where a finished generation is put in place).
async fn until(
    eng: &sprig_engine::Engine,
    def: &TableDef,
    sp: &Space,
    model: &mut Model,
    what: &str,
    cond: &dyn Fn() -> bool,
) {
    for i in 0..600 {
        if cond() {
            return;
        }
        let r = [(90_000 + i, 1, Some(vec_of(90_000 + i, 0)))];
        put(eng, def, sp, &r).await;
        model.insert(r[0].0, (1, r[0].2.clone()));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{what}: never happened");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)] // one scenario: move to disk, follow, restart, merge
async fn a_large_index_moves_to_disk_follows_restarts_and_merges() {
    const T2: u64 = TENANT + 1;
    // The move's copy asks the node for room: room, whatever the host has.
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((T2, 2_000, 500));
    let dir = TempDir::new();
    let def = def();
    let mut model = Model::new();
    let rows = |lo: i64, hi: i64, generation: u64| -> Vec<(i64, i64, Option<Vec<f32>>)> {
        (lo..hi)
            .map(|id| (id, id % 10, Some(vec_of(id, generation))))
            .collect()
    };
    let note = |model: &mut Model, rs: &[(i64, i64, Option<Vec<f32>>)]| {
        for (id, c, v) in rs {
            model.insert(*id, (*c, v.clone()));
        }
    };
    let search_t2 = |m: &Arc<Manager>, def: &TableDef, sp: &Space, q: &[f32]| -> Option<Nearest> {
        for _ in 0..600 {
            if let Some(n) = m
                .nearest(T2, def, sp, 2, Metric::Euclidean, q, 10, 64, None)
                .unwrap_or_else(|e| panic!("{e}"))
            {
                return Some(n);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        None
    };
    let check2 = |m: &Arc<Manager>, def: &TableDef, sp: &Space, model: &Model, what: &str| {
        let mut sum = 0.0;
        for i in 0..20 {
            let q = vec_of(20_000 + i, 9);
            let got = search_t2(m, def, sp, &q).unwrap_or_else(|| panic!("{what}: not ready"));
            for h in &got.hits {
                let Some(Datum::Int(id)) = h.row.first() else {
                    panic!("row")
                };
                let v = model[id]
                    .1
                    .as_ref()
                    .unwrap_or_else(|| panic!("{what}: no vector"));
                let d = sprig_vector::brute::distance(Metric::Euclidean, &q, v);
                assert!((d - h.distance).abs() < 1e-9, "{what}: distance");
            }
            sum += recall(&ids(&got), &exact(model, &q, 10, &|_| true));
        }
        let r = sum / 20.0;
        assert!(r >= 0.95, "{what}: recall@10 {r}");
    };
    let index_dir;
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(T2, 41, Vec::new(), false, &def);
        let first = rows(0, 3_000, 0);
        put(&eng, &def, &sp, &first).await;
        note(&mut model, &first);
        let ix = m
            .ensure_column(T2, &def, &sp, 2, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("no index"));
        ix.handle
            .wait_built(Duration::from_secs(60))
            .unwrap_or_else(|e| panic!("{e}"));
        index_dir = ix.dir.clone();
        // Past 2,000 vectors: the next generation is the disk form.
        until(&eng, &def, &sp, &mut model, "the move to disk", &|| {
            on_disk_form(&ix)
        })
        .await;
        assert!(ondisk::latest_base(&ix.dir).is_some());
        assert!(!ix.dir.join("graph.bin").exists());
        check2(&m, &def, &sp, &model, "on disk");
        // Changes go to its in-memory layer; removals are dead marks.
        let more = rows(3_000, 3_200, 0);
        put(&eng, &def, &sp, &more).await;
        note(&mut model, &more);
        let changed = rows(0, 100, 1);
        put(&eng, &def, &sp, &changed).await;
        note(&mut model, &changed);
        let gone: Vec<i64> = (100..150).collect();
        del(&eng, &def, &sp, &gone).await;
        for g in &gone {
            model.remove(g);
        }
        check2(&m, &def, &sp, &model, "following the log on disk");
        // The state of the changes is saved beside the file.
        until(&eng, &def, &sp, &mut model, "the state saved", &|| {
            ix.dir.join(ondisk::STATE).exists()
        })
        .await;
        m.shutdown();
    }
    // A restart opens the file (compressed vectors only) and its state,
    // and the log replays after it.
    {
        let eng = open(&dir.0);
        let t = std::time::Instant::now();
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(T2, 41, Vec::new(), false, &def);
        let ix = m
            .index_of(T2, &def, &sp, 2, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("the index didn't reopen"));
        assert_eq!(ix.phase(), Phase::Ready);
        assert!(on_disk_form(&ix), "reopened in memory");
        check2(&m, &def, &sp, &model, "after a restart");
        assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
        // Changes past a quarter of the file: merged into a new generation.
        let (seq0, _) = ondisk::latest_base(&ix.dir).unwrap_or_else(|| panic!("no file"));
        let changed = rows(200, 1_200, 2);
        put(&eng, &def, &sp, &changed).await;
        note(&mut model, &changed);
        until(&eng, &def, &sp, &mut model, "a merge", &|| {
            ondisk::latest_base(&ix.dir).is_some_and(|(s, _)| s > seq0)
                && ix.kind.read_graph().as_ref().is_some_and(|g| g.dead() == 0)
        })
        .await;
        check2(&m, &def, &sp, &model, "after a merge");
        // Only the newest generation's file is kept.
        let files: Vec<String> = std::fs::read_dir(&ix.dir)
            .unwrap_or_else(|e| panic!("{e}"))
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("base-g"))
            .collect();
        assert_eq!(files.len(), 1, "{files:?}");
        m.shutdown();
    }
    assert!(index_dir.exists());
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T2);
}

const T64: &str = "CREATE TABLE `wide` (\n  `id` int(11) NOT NULL,\n  `cat` int(11) DEFAULT NULL,\n  `emb` varbinary(256) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

/// Clustered 64-value vectors (64 centres, spread 0.35), as the live run
/// writes them.
fn clustered(id: i64, generation: u64) -> Vec<f32> {
    let mut c = 0xC0FF_EE00u64 | 1;
    let mut x = (id as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(generation.wrapping_mul(0xD1B5_4A32_D192_ED03))
        | 1;
    let next = |s: &mut u64| {
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        ((*s >> 40) as f32 / (1u64 << 24) as f32) - 0.5
    };
    let which = (next(&mut x) + 0.5) * 63.99;
    let centres: Vec<f32> = (0..64 * 64).map(|_| next(&mut c) * 3.5).collect();
    let base = &centres[which as usize * 64..which as usize * 64 + 64];
    base.iter().map(|b| b + 0.6 * next(&mut x)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)] // one scenario: load through generations, then churn
async fn the_disk_form_keeps_recall_through_generations_and_churn() {
    const T3: u64 = TENANT + 2;
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((T3, 1_000, 200));
    let dir = TempDir::new();
    let def = table::parse(ObjectId(43), 3, DbId(1), T64).unwrap_or_else(|e| panic!("{e}"));
    let mut model = Model::new();
    let eng = open(&dir.0);
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let sp = Space::plain(T3, 43, Vec::new(), false, &def);
    let ix = m
        .ensure_column(T3, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    ix.handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    // Loaded in batches: the graph moves to disk and is merged as it grows.
    for lo in (0..6_000).step_by(500) {
        let rs: Vec<(i64, i64, Option<Vec<f32>>)> = (lo..lo + 500)
            .map(|id| (id, id % 10, Some(clustered(id, 0))))
            .collect();
        put(&eng, &def, &sp, &rs).await;
        for (id, c, v) in &rs {
            model.insert(*id, (*c, v.clone()));
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let near = |m: &Arc<Manager>, model: &Model, what: &str| {
        let mut sum = 0.0;
        for i in 0..30 {
            let q = clustered(50_000 + i, 3);
            let mut got = None;
            for _ in 0..600 {
                got = m
                    .nearest(T3, &def, &sp, 2, Metric::Euclidean, &q, 10, 128, None)
                    .unwrap_or_else(|e| panic!("{e}"));
                if got.is_some() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            let got = got.unwrap_or_else(|| panic!("{what}: not ready"));
            sum += recall(&ids(&got), &exact(model, &q, 10, &|_| true));
        }
        let r = sum / 30.0;
        assert!(r >= 0.95, "{what}: recall@10 {r}");
        r
    };
    // Each write commits; a commit puts a finished generation in place.
    for i in 0..600 {
        if on_disk_form(&ix)
            && ix
                .kind
                .read_graph()
                .as_ref()
                .is_some_and(|g| g.len() == model.len())
        {
            break;
        }
        let r = [(80_000 + i, 1, Some(clustered(80_000 + i, 0)))];
        put(&eng, &def, &sp, &r).await;
        model.insert(r[0].0, (1, r[0].2.clone()));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(on_disk_form(&ix), "never moved to disk");
    let before = near(&m, &model, "loaded, on disk");
    // A tenth of the rows get new vectors (another cluster), a twentieth go.
    let changed: Vec<(i64, i64, Option<Vec<f32>>)> = (0..600)
        .map(|id| (id, id % 10, Some(clustered(id, 9))))
        .collect();
    put(&eng, &def, &sp, &changed).await;
    for (id, c, v) in &changed {
        model.insert(*id, (*c, v.clone()));
    }
    let gone: Vec<i64> = (600..900).collect();
    del(&eng, &def, &sp, &gone).await;
    for g in &gone {
        model.remove(g);
    }
    let after = near(&m, &model, "after the changes");
    assert!(
        after >= before - 0.03,
        "recall fell from {before} to {after}"
    );
    m.shutdown();
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T3);
}

/// An index whose every row takes a while: a build that holds its slot.
struct Slow;

impl IndexStore for Slow {
    fn upsert(&self, _key: &[u8], _row: &Bytes, _seq: u64) -> sprig_common::Result<()> {
        std::thread::sleep(Duration::from_millis(20));
        Ok(())
    }
    fn delete(&self, _key: &[u8]) -> sprig_common::Result<()> {
        Ok(())
    }
    fn clear(&self) -> sprig_common::Result<()> {
        Ok(())
    }
    fn commit(&self, _applied: u64) -> sprig_common::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_text_builds_have_slots_of_their_own() {
    const T3: u64 = 61_306_000_780;
    let dir = TempDir::new();
    let eng = open(&dir.0);
    let def = def();
    let sp = Space::plain(T3, 41, Vec::new(), false, &def);
    let unit = sprig_engine::Engine::unit_of_tenant(T3);
    let rows: Vec<(i64, i64, Option<Vec<f32>>)> = (0..200)
        .map(|id| (id, id % 10, Some(vec_of(id, 0))))
        .collect();
    put(&eng, &def, &sp, &rows).await;
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let prefix = keys::rows_prefix(T3, 41, 0);
    // Three slow vector builds: two hold the vector slots (about 4 s
    // each), the third waits.
    let vecs: Vec<_> = (0..3)
        .map(|i| {
            m.d.register(
                format!("ai/vec/test/slow/{i}"),
                unit,
                prefix.clone(),
                Arc::new(Slow) as Arc<dyn IndexStore>,
                None,
            )
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));
    // A full-text build meanwhile: its own slots, done at once.
    let ft = m.d.register(
        "ai/ft/test/quick/0".into(),
        unit,
        keys::rows_prefix(T3, 99, 0),
        Arc::new(Failing) as Arc<dyn IndexStore>,
        None,
    );
    let t = std::time::Instant::now();
    let _ = ft.wait_built(Duration::from_secs(10));
    assert!(
        t.elapsed() < Duration::from_secs(2),
        "full text waited for vector builds"
    );
    assert!(
        vecs.iter().filter(|h| h.phase() == Phase::Building).count() >= 1,
        "a third vector build should still wait"
    );
    for h in &vecs {
        m.d.drop_index(h);
    }
    m.d.drop_index(&ft);
    m.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shed_graph_comes_back_from_its_file() {
    const T4: u64 = 61_306_000_781;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    let dir = TempDir::new();
    let mut cfg = EngineConfig::new(&dir.0);
    cfg.store = StoreKind::Rocks;
    cfg.checkpoint_interval = Duration::ZERO;
    cfg.budget.engine_mb = 20;
    let eng = sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"));
    let def = def();
    let sp = Space::plain(T4, 41, Vec::new(), false, &def);
    let rows: Vec<(i64, i64, Option<Vec<f32>>)> = (0..8_000)
        .map(|id| (id, id % 10, Some(vec_of(id, 0))))
        .collect();
    put(&eng, &def, &sp, &rows).await;
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    // Built past the engine's 2 MB index budget, into the node's memory.
    let ix = m
        .ensure_column(T4, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    ix.handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    let file = ix.dir.join("graph.bin");
    for _ in 0..200 {
        if file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(file.exists(), "the build's save");
    // The node runs short: at its next commit the graph is shed; its file
    // stays.
    PRESSED.store(true, std::sync::atomic::Ordering::Relaxed);
    for _ in 0..100 {
        // A change, so the graph commits (one graph sheds every few
        // seconds at most).
        put(&eng, &def, &sp, &[(8_000, 1, Some(vec_of(8_000, 0)))]).await;
        if matches!(ix.phase(), Phase::Failed(_)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        matches!(ix.phase(), Phase::Failed(m) if is_paged_out(&m)),
        "{:?}",
        ix.phase()
    );
    assert!(file.exists(), "a shed graph keeps its file");
    // Rows change while it is away.
    del(&eng, &def, &sp, &[1, 2, 3]).await;
    put(&eng, &def, &sp, &[(8_001, 1, Some(vec_of(8_001, 0)))]).await;
    // Room again: it comes back from the file, brought up to date by a
    // fresh read of the rows.
    PRESSED.store(false, std::sync::atomic::Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(400)).await;
    let back = m
        .index_of(T4, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    assert!(
        back.def.generation > ix.def.generation,
        "a new generation, never a reused one"
    );
    back.handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(back.sizes().0, 8_000 + 2 - 3);
    let got = m
        .nearest(
            T4,
            &def,
            &sp,
            2,
            Metric::Euclidean,
            &vec_of(8_001, 0),
            1,
            64,
            None,
        )
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("not ready"));
    assert!(matches!(got.hits[0].row.first(), Some(Datum::Int(8_001))));
    m.shutdown();
}
