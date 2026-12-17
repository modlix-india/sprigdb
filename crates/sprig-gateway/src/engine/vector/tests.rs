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
        // Past a sealed file's header (SE2073); XORed in, so the count
        // gains 2^31 whether the file is sealed (CTR flips the same plaintext
        // bit) or plain.
        let base = sprig_engine::crypt::Header::decode(&b)
            .ok()
            .flatten()
            .map_or(0, |h| usize::try_from(h.base()).unwrap_or(0));
        for (x, m) in b[base + 25..base + 33]
            .iter_mut()
            .zip((1u64 << 31).to_le_bytes())
        {
            *x ^= m;
        }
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

/// How long a test waits for a background step (a generation written, a
/// state saved): long enough for a busy build machine, and the wait ends
/// as soon as the step is seen.
const STEP_WAIT: Duration = Duration::from_secs(300);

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
    until_with(eng, def, sp, model, what, cond, 90_000, &|id| vec_of(id, 0)).await;
}

/// [`until`] with rows of ids from `from` and vectors from `vector`.
#[allow(clippy::too_many_arguments)]
async fn until_with(
    eng: &sprig_engine::Engine,
    def: &TableDef,
    sp: &Space,
    model: &mut Model,
    what: &str,
    cond: &dyn Fn() -> bool,
    from: i64,
    vector: &dyn Fn(i64) -> Vec<f32>,
) {
    let end = std::time::Instant::now() + STEP_WAIT;
    let mut id = from;
    while std::time::Instant::now() < end {
        if cond() {
            return;
        }
        let r = [(id, 1, Some(vector(id)))];
        put(eng, def, sp, &r).await;
        model.insert(r[0].0, (1, r[0].2.clone()));
        id += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(cond(), "{what}: never happened in {STEP_WAIT:?}");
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
    // The moves' and merges' copies ask the node for room: room, whatever
    // the host has, and no other test pressing the node meanwhile (a
    // refused copy waits 10 s, which made this test flaky on a busy host).
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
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
    // Write until the switch to the disk form is seen, however long the
    // build takes on this host; then stop writing and wait for the last
    // writes to be applied (a check right after a write always finds the
    // index a commit behind, which made this test fail on a busy host).
    let len = || ix.kind.read_graph().as_ref().map_or(0, Store::len);
    let end = std::time::Instant::now() + STEP_WAIT;
    let mut i = 0;
    while !on_disk_form(&ix) && std::time::Instant::now() < end {
        let r = [(80_000 + i, 1, Some(clustered(80_000 + i, 0)))];
        put(&eng, &def, &sp, &r).await;
        model.insert(r[0].0, (1, r[0].2.clone()));
        i += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(on_disk_form(&ix), "never moved to disk ({:?})", ix.phase());
    let end = std::time::Instant::now() + STEP_WAIT;
    while len() != model.len() && std::time::Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(len(), model.len(), "the disk form misses rows");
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

/// The files of a disk form in `dir`: generations, staging and temporary
/// files, and the state.
fn generations(dir: &std::path::Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("base-g") || n == ondisk::STATE)
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

/// Deletes every row under `prefix` with one range delete through the log
/// (as a tenant drop does): the index on those rows is cleared.
fn range_delete(eng: &sprig_engine::Engine, unit: UnitId, prefix: &[u8]) {
    let end = sprig_engine::keys::prefix_end(prefix).unwrap_or_else(|| panic!("prefix end"));
    let mut p = sprig_engine::log::Payload::new();
    p.delete_range(sprig_engine::Cf::Data, prefix, &end);
    tokio::task::block_in_place(|| {
        eng.consensus()
            .propose(unit, p.into_bytes(), sprig_engine::Durability::Local)
            .and_then(|t| t.wait_applied())
            .unwrap_or_else(|e| panic!("{e}"));
    });
}

/// Checks a tenant's index against `model`: no ghost key (every hit is a
/// row now, of an id from `only_from`), no stale vector (each distance is
/// the row's stored vector's), recall@10 at least 0.95 over 20 queries.
fn check_tenant(
    m: &Arc<Manager>,
    tenant: u64,
    def: &TableDef,
    sp: &Space,
    model: &Model,
    what: &str,
    only_from: i64,
) {
    let mut sum = 0.0;
    for i in 0..20 {
        let q = vec_of(7_000_000 + i, 5);
        let mut got = None;
        let end = std::time::Instant::now() + STEP_WAIT;
        while std::time::Instant::now() < end {
            got = m
                .nearest(tenant, def, sp, 2, Metric::Euclidean, &q, 10, 128, None)
                .unwrap_or_else(|e| panic!("{e}"));
            if got.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let got = got.unwrap_or_else(|| panic!("{what}: not ready"));
        let ids = ids(&got);
        assert!(
            ids.iter()
                .all(|id| model.contains_key(id) && *id >= only_from),
            "{what}: a ghost key in {ids:?}"
        );
        for h in &got.hits {
            let Some(Datum::Int(id)) = h.row.first() else {
                panic!("row")
            };
            let v = model[id].1.as_ref().unwrap_or_else(|| panic!("no vector"));
            let d = sprig_vector::brute::distance(Metric::Euclidean, &q, v);
            assert!((d - h.distance).abs() < 1e-9, "{what}: a stale distance");
        }
        sum += recall(&ids, &exact(model, &q, 10, &|_| true));
    }
    let r = sum / 20.0;
    assert!(r >= 0.95, "{what}: recall@10 {r}");
}

/// Rows `lo..hi` with vectors of `generation`.
fn rows_of(lo: i64, hi: i64, generation: u64) -> Vec<(i64, i64, Option<Vec<f32>>)> {
    (lo..hi)
        .map(|id| (id, id % 10, Some(vec_of(id, generation))))
        .collect()
}

fn note(model: &mut Model, rs: &[(i64, i64, Option<Vec<f32>>)]) {
    for (id, c, v) in rs {
        model.insert(*id, (*c, v.clone()));
    }
}

/// Waits until the index holds exactly the model's rows.
fn wait_size(ix: &VecIndex, model: &Model, what: &str) {
    let end = std::time::Instant::now() + STEP_WAIT;
    while std::time::Instant::now() < end {
        if ix.phase() == Phase::Ready && ix.sizes().0 == model.len() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "{what}: {} vectors, {} rows ({:?})",
        ix.sizes().0,
        model.len(),
        ix.phase()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)] // one scenario over four runs of the node
async fn a_cleared_disk_form_never_comes_back() {
    const T5: u64 = 61_306_000_782;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((T5, 2_000, 500));
    let dir = TempDir::new();
    let def = def();
    let mut model = Model::new();
    let sp = Space::plain(T5, 41, Vec::new(), false, &def);
    let reopen = |m: &Arc<Manager>| {
        m.index_of(T5, &def, &sp, 2, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("the index didn't reopen"))
    };
    let index_dir;
    // Run 1: past the disk threshold, then a truncate (a range delete).
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let first = rows_of(0, 3_000, 0);
        put(&eng, &def, &sp, &first).await;
        note(&mut model, &first);
        let ix = m
            .ensure_column(T5, &def, &sp, 2, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("no index"));
        ix.handle
            .wait_built(Duration::from_secs(60))
            .unwrap_or_else(|e| panic!("{e}"));
        index_dir = ix.dir.clone();
        until(
            &eng,
            &def,
            &sp,
            &mut model,
            "the disk form and its state",
            &|| on_disk_form(&ix) && ix.dir.join(ondisk::STATE).exists(),
        )
        .await;
        check_tenant(&m, T5, &def, &sp, &model, "on disk", 0);
        range_delete(&eng, ix.def.unit(), &ix.def.prefix());
        model.clear();
        wait_size(&ix, &model, "the truncate");
        // The clear returned only after the marker and the removals.
        assert!(ondisk::cleared_through(&ix.dir) > 0, "no marker");
        assert!(
            generations(&ix.dir).is_empty(),
            "{:?}",
            generations(&ix.dir)
        );
        assert!(!on_disk_form(&ix));
        // New rows after the truncate, saved in the in-memory graph's file
        // (its log floor moves past the truncate).
        let fresh = rows_of(1_000_000, 1_000_500, 1);
        put(&eng, &def, &sp, &fresh).await;
        note(&mut model, &fresh);
        wait_size(&ix, &model, "rows after the truncate");
        until_with(
            &eng,
            &def,
            &sp,
            &mut model,
            "the graph saved",
            &|| ix.dir.join("graph.bin").exists(),
            1_100_000,
            &|id| vec_of(id, 1),
        )
        .await;
        check_tenant(&m, T5, &def, &sp, &model, "after the truncate", 1_000_000);
        m.shutdown();
    }
    // Run 2: a restart after the truncate; then past the threshold again
    // and a snapshot install.
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let ix = reopen(&m);
        assert!(!on_disk_form(&ix), "the truncated disk form came back");
        wait_size(&ix, &model, "the restart after the truncate");
        assert!(
            generations(&ix.dir).is_empty(),
            "{:?}",
            generations(&ix.dir)
        );
        check_tenant(
            &m,
            T5,
            &def,
            &sp,
            &model,
            "a restart after the truncate",
            1_000_000,
        );
        let more = rows_of(2_000_000, 2_003_000, 2);
        put(&eng, &def, &sp, &more).await;
        note(&mut model, &more);
        until_with(
            &eng,
            &def,
            &sp,
            &mut model,
            "the disk form again",
            &|| on_disk_form(&ix) && ix.dir.join(ondisk::STATE).exists(),
            2_100_000,
            &|id| vec_of(id, 2),
        )
        .await;
        let (old, _) = ondisk::latest_base(&ix.dir).unwrap_or_else(|| panic!("no file"));
        // A snapshot install: the index is cleared and built again from
        // the rows; the old generation is voided before anything else.
        let unit = ix.def.unit();
        m.d.reset_unit(unit, eng.last_applied_of(unit));
        until_with(
            &eng,
            &def,
            &sp,
            &mut model,
            "the rebuild on disk",
            // Waits for the new generation's base itself: a clear writes
            // and syncs its marker before it removes the old files and
            // state, and the index drops its disk form after that, so the
            // marker, the old disk form and the old state can all be seen
            // at once, with no base past `old` yet (a busy machine's
            // flake: the marker's directory sync is slow there).
            &|| {
                ondisk::cleared_through(&ix.dir) >= old
                    && on_disk_form(&ix)
                    && ix.dir.join(ondisk::STATE).exists()
                    && ondisk::latest_base(&ix.dir).is_some_and(|(s, _)| s > old)
            },
            2_200_000,
            &|id| vec_of(id, 2),
        )
        .await;
        assert!(ondisk::latest_base(&ix.dir).is_some_and(|(s, _)| s > old));
        wait_size(&ix, &model, "the snapshot install");
        check_tenant(
            &m,
            T5,
            &def,
            &sp,
            &model,
            "after the snapshot install",
            1_000_000,
        );
        m.shutdown();
    }
    // Run 3: a restart after the snapshot install; then a truncate killed
    // between its marker and its removals.
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let ix = reopen(&m);
        assert!(on_disk_form(&ix), "the new generation didn't reopen");
        wait_size(&ix, &model, "the restart after the snapshot install");
        check_tenant(
            &m,
            T5,
            &def,
            &sp,
            &model,
            "a restart after the snapshot install",
            1_000_000,
        );
        let (newest, _) = ondisk::latest_base(&ix.dir).unwrap_or_else(|| panic!("no file"));
        ondisk::STOP_AFTER_MARKER.store(true, std::sync::atomic::Ordering::SeqCst);
        range_delete(&eng, ix.def.unit(), &ix.def.prefix());
        model.clear();
        wait_size(&ix, &model, "the killed truncate");
        ondisk::STOP_AFTER_MARKER.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(ondisk::cleared_through(&ix.dir) >= newest);
        assert!(
            ondisk::latest_base(&ix.dir).is_none(),
            "a voided generation is still the newest"
        );
        assert!(
            generations(&ix.dir).iter().any(|n| std::path::Path::new(n)
                .extension()
                .is_some_and(|x| x == "vg")),
            "the kill left no file to test with"
        );
        let fresh = rows_of(3_000_000, 3_000_500, 3);
        put(&eng, &def, &sp, &fresh).await;
        note(&mut model, &fresh);
        wait_size(&ix, &model, "rows after the killed truncate");
        until_with(
            &eng,
            &def,
            &sp,
            &mut model,
            "the graph saved",
            &|| ix.dir.join("graph.bin").exists(),
            3_100_000,
            &|id| vec_of(id, 3),
        )
        .await;
        check_tenant(
            &m,
            T5,
            &def,
            &sp,
            &model,
            "after the killed truncate",
            3_000_000,
        );
        m.shutdown();
    }
    // Run 4: the voided generation is never opened, and goes.
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let ix = reopen(&m);
        assert!(!on_disk_form(&ix), "the voided disk form came back");
        wait_size(&ix, &model, "the restart after the killed truncate");
        assert!(
            generations(&index_dir).is_empty(),
            "{:?}",
            generations(&index_dir)
        );
        check_tenant(
            &m,
            T5,
            &def,
            &sp,
            &model,
            "a restart after the killed truncate",
            3_000_000,
        );
        m.shutdown();
    }
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_merge_backs_off_and_its_changes_are_capped() {
    const T6: u64 = 61_306_000_783;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((T6, 2_000, 300));
    let dir = TempDir::new();
    let def = def();
    let mut model = Model::new();
    let sp = Space::plain(T6, 41, Vec::new(), false, &def);
    let eng = open(&dir.0);
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let first = rows_of(0, 3_000, 0);
    put(&eng, &def, &sp, &first).await;
    note(&mut model, &first);
    let ix = m
        .ensure_column(T6, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    ix.handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    until(&eng, &def, &sp, &mut model, "the disk form", &|| {
        on_disk_form(&ix)
    })
    .await;
    // The disk fills: every generation write fails from now on.
    ondisk::FAIL_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(ix.dir.clone());
    // Changes past the merge's share: the merge is tried and fails.
    let changed = rows_of(0, 400, 1);
    put(&eng, &def, &sp, &changed).await;
    note(&mut model, &changed);
    // Commits every 100 ms for 4 s: without a backoff that is a merge
    // tried (and failed) at each one; with it (300 ms, doubling) at most 5.
    for i in 0..40 {
        let r = rows_of(500_000 + i, 500_001 + i, 0);
        put(&eng, &def, &sp, &r).await;
        note(&mut model, &r);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let failures = lock(&ix.kind.state).merge_failures;
    assert!(
        (1..=6).contains(&failures),
        "{failures} failed merges in 4 s"
    );
    assert_eq!(ix.phase(), Phase::Ready);
    assert!(on_disk_form(&ix));
    wait_size(&ix, &model, "while merges fail");
    check_tenant(&m, T6, &def, &sp, &model, "while merges fail", 0);
    // The changes keep coming while no merge can run: past the cap (the
    // file's nodes) the index fails, giving its memory back, instead of
    // growing without bound.
    let more = rows_of(400, 2_000, 2);
    put(&eng, &def, &sp, &more).await;
    note(&mut model, &more);
    let end = std::time::Instant::now() + STEP_WAIT;
    while !matches!(ix.phase(), Phase::Failed(_)) && std::time::Instant::now() < end {
        let r = rows_of(600_000, 600_001, 0);
        put(&eng, &def, &sp, &r).await;
        note(&mut model, &r);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        matches!(ix.phase(), Phase::Failed(ref m) if m.contains("no merge could run")),
        "{:?}",
        ix.phase()
    );
    // Room on the disk again: it is built again from its rows.
    ondisk::FAIL_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
    check_tenant(&m, T6, &def, &sp, &model, "built again", 0);
    let back = m
        .index_of(T6, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    assert!(back.def.generation > ix.def.generation);
    m.shutdown();
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_file_fails_the_index_and_it_is_built_again() {
    const T7: u64 = 61_306_000_784;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((T7, 2_000, 500));
    let dir = TempDir::new();
    let def = def();
    let mut model = Model::new();
    let sp = Space::plain(T7, 41, Vec::new(), false, &def);
    let file;
    {
        let eng = open(&dir.0);
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let first = rows_of(0, 3_000, 0);
        put(&eng, &def, &sp, &first).await;
        note(&mut model, &first);
        let ix = m
            .ensure_column(T7, &def, &sp, 2, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("no index"));
        ix.handle
            .wait_built(Duration::from_secs(60))
            .unwrap_or_else(|e| panic!("{e}"));
        until(
            &eng,
            &def,
            &sp,
            &mut model,
            "the disk form and its state",
            &|| on_disk_form(&ix) && ix.dir.join(ondisk::STATE).exists(),
        )
        .await;
        file = ondisk::latest_base(&ix.dir)
            .unwrap_or_else(|| panic!("no file"))
            .1;
        m.shutdown();
    }
    // Bit rot in the node blocks (the first two fifths of the file hold
    // only node blocks; the header and the sections stay good, so the
    // file still opens).
    let mut b = std::fs::read(&file).unwrap_or_else(|e| panic!("{e}"));
    let block = sprig_vector::disk::BLOCK;
    // A sealed file (encryption at rest, SE2073) starts with its header
    // page; the vector file's blocks follow it.
    let base = sprig_engine::crypt::Header::decode(&b)
        .ok()
        .flatten()
        .map_or(0, |h| usize::try_from(h.base()).unwrap_or(0));
    for i in 1..(b.len() * 2 / 5) / block {
        b[base + i * block + 100] ^= 0x10;
    }
    std::fs::write(&file, &b).unwrap_or_else(|e| panic!("{e}"));
    let eng = open(&dir.0);
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let ix = m
        .index_of(T7, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("the index didn't reopen"));
    assert!(on_disk_form(&ix));
    // A search reads a damaged block: exact this time, and the index is
    // marked failed (damaged) instead of staying ready.
    let end = std::time::Instant::now() + STEP_WAIT;
    let mut i = 0;
    while !matches!(ix.phase(), Phase::Failed(_)) && std::time::Instant::now() < end {
        let _ = ix
            .nearest(&m.d, &vec_of(8_000_000 + i, 5), 10, 128, None)
            .unwrap_or_else(|e| panic!("{e}"));
        i += 1;
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        matches!(ix.phase(), Phase::Failed(ref m) if m.contains("damaged")),
        "{:?}",
        ix.phase()
    );
    // Its next use builds it again from the rows: right answers.
    check_tenant(&m, T7, &def, &sp, &model, "built again after the damage", 0);
    let back = m
        .index_of(T7, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    assert!(back.def.generation > ix.def.generation);
    m.shutdown();
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T7);
}

/// SE1020: `TRUNCATE TABLE` moves a table's rows to a new generation
/// under the same definition version. The index follows the new
/// generation at its next use (the old one, emptied, is dropped with its
/// files) and holds exactly the rows written after the switch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_row_generation_moves_the_index() {
    const T8: u64 = 61_306_000_785;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    let dir = TempDir::new();
    let def = def();
    let sp = Space::plain(T8, 41, Vec::new(), false, &def);
    let eng = open(&dir.0);
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let first = rows_of(0, 300, 0);
    put(&eng, &def, &sp, &first).await;
    let mut old_model = Model::new();
    note(&mut old_model, &first);
    let ix = m
        .ensure_column(T8, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    wait_size(&ix, &old_model, "the first generation");
    // The truncate's switch: the same definition, rows under a new
    // generation.
    let sp2 = Space {
        layout: Arc::new(crate::engine::layout::Layout {
            row_gen: sp.layout.row_gen + 1,
            ..(*sp.layout).clone()
        }),
        ..sp.clone()
    };
    let fresh = rows_of(1_000_000, 1_000_200, 1);
    put(&eng, &def, &sp2, &fresh).await;
    let mut model = Model::new();
    note(&mut model, &fresh);
    let moved = m
        .index_of(T8, &def, &sp2, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index after the switch"));
    assert_eq!(
        moved.def.row_gen, sp2.layout.row_gen,
        "still on the old rows"
    );
    assert!(moved.def.generation > ix.def.generation);
    wait_size(&moved, &model, "the new generation");
    check_tenant(&m, T8, &def, &sp2, &model, "after the switch", 1_000_000);
    // The old index went, with its files.
    assert_eq!(ix.phase(), Phase::Stopped);
    assert!(!ix.dir.exists(), "the old index's files stayed");
    // A later use keeps the moved index.
    let again = m
        .index_of(T8, &def, &sp2, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    assert!(Arc::ptr_eq(&again, &moved));
    m.shutdown();
}

/// SE2348: a generation built slower than rows come in (a bulk load, or
/// a busy host): the rows written meanwhile are the new disk form's
/// changes when it is put in place, past the cap at once. A merge of them
/// starts; the index doesn't fail (it did, and stayed empty until its
/// next search rebuilt it from its rows).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_written_while_a_generation_builds_dont_fail_the_index() {
    const T9: u64 = 61_306_000_786;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((T9, 1_000, 200));
    let dir = TempDir::new();
    let def = def();
    let mut model = Model::new();
    let sp = Space::plain(T9, 41, Vec::new(), false, &def);
    let eng = open(&dir.0);
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let ix = m
        .ensure_column(T9, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    ix.handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    // The move to the disk form takes 10 s more than it would.
    ondisk::SLOW_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((ix.dir.clone(), Duration::from_secs(10)));
    let t0 = std::time::Instant::now();
    let first = rows_of(0, 1_200, 0);
    put(&eng, &def, &sp, &first).await;
    note(&mut model, &first);
    // 3,000 rows while it builds: more than the 1,200 its file holds.
    tokio::time::sleep(Duration::from_millis(300)).await;
    for lo in (1_200..4_200).step_by(500) {
        let rs = rows_of(lo, lo + 500, 0);
        put(&eng, &def, &sp, &rs).await;
        note(&mut model, &rs);
    }
    // The index follows the commits on its own: the build may start after
    // the writes return, so the hook stays until the disk form is in place
    // (or the index failed, as it did on arrival).
    until(&eng, &def, &sp, &mut model, "the disk form", &|| {
        on_disk_form(&ix) || matches!(ix.phase(), Phase::Failed(_))
    })
    .await;
    ondisk::SLOW_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
    assert!(
        t0.elapsed() >= Duration::from_secs(10),
        "the generation wasn't slowed ({:?})",
        t0.elapsed()
    );
    // Commits after it is in place: each one looks at its changes.
    for i in 0..5 {
        let r = rows_of(700_000 + i, 700_001 + i, 0);
        put(&eng, &def, &sp, &r).await;
        note(&mut model, &r);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(ix.phase(), Phase::Ready);
    wait_size(&ix, &model, "after a slow generation");
    check_tenant(&m, T9, &def, &sp, &model, "after a slow generation", 0);
    m.shutdown();
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T9);
}

/// A 20 MB engine (2 MB for apply-time indexes) whose index for tenant `t`
/// is on its disk form with 1,200 rows, and a build of its next generation
/// running, slowed by `slow` so the changes stay in memory meanwhile.
async fn disk_form_mid_merge(
    t: u64,
    dir: &TempDir,
    model: &mut Model,
    slow: Duration,
) -> (
    sprig_engine::Engine,
    Arc<Manager>,
    Arc<TableDef>,
    Space,
    Arc<VecIndex>,
) {
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((t, 1_000, 200));
    let mut cfg = EngineConfig::new(&dir.0);
    cfg.store = StoreKind::Rocks;
    cfg.checkpoint_interval = Duration::ZERO;
    cfg.budget.engine_mb = 20;
    let eng = sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"));
    let def = def();
    let sp = Space::plain(t, 41, Vec::new(), false, &def);
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let ix = m
        .ensure_column(t, &def, &sp, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"));
    ix.handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    let first = rows_of(0, 1_200, 0);
    put(&eng, &def, &sp, &first).await;
    note(model, &first);
    until(&eng, &def, &sp, model, "the disk form", &|| {
        on_disk_form(&ix)
    })
    .await;
    wait_size(&ix, model, "on its disk form");
    ondisk::SLOW_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((ix.dir.clone(), slow));
    // Changes past a merge's share: the next generation starts, slowed.
    let more = rows_of(1_200, 1_600, 0);
    put(&eng, &def, &sp, &more).await;
    note(model, &more);
    until_with(
        &eng,
        &def,
        &sp,
        model,
        "a merge running",
        &|| lock(&ix.kind.state).compaction.is_some(),
        95_000,
        &|id| vec_of(id, 0),
    )
    .await;
    (eng, m, def, sp, ix)
}

/// SE2377: while a generation builds, a disk form's changes (and the
/// build's copy of them) grow with every write. Past the engine's index
/// budget on a node short of memory, the index is shed (paged out) as a
/// graph in memory is, its memory given back; with room again it comes
/// back from its file and holds every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disk_forms_changes_past_the_budget_on_a_pressed_node_page_it_out() {
    const T10: u64 = 61_306_000_787;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    let dir = TempDir::new();
    let mut model = Model::new();
    let (eng, m, def, sp, ix) =
        disk_form_mid_merge(T10, &dir, &mut model, Duration::from_secs(60)).await;
    // The node runs short while the changes keep coming.
    PRESSED.store(true, std::sync::atomic::Ordering::Relaxed);
    let end = std::time::Instant::now() + Duration::from_secs(30);
    let mut lo = 10_000;
    while !matches!(ix.phase(), Phase::Failed(_)) && std::time::Instant::now() < end {
        if lo < 40_000 {
            let rs = rows_of(lo, lo + 500, 0);
            put(&eng, &def, &sp, &rs).await;
            note(&mut model, &rs);
            lo += 500;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let phase = ix.phase();
    PRESSED.store(false, std::sync::atomic::Ordering::Relaxed);
    ondisk::SLOW_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
    assert!(
        matches!(phase, Phase::Failed(ref m) if is_paged_out(m)),
        "{phase:?} after {} rows",
        model.len()
    );
    assert!(
        lock(&ix.kind.state).compaction.is_none(),
        "the build's copy kept"
    );
    // Room again: back from its file, every row.
    check_tenant(&m, T10, &def, &sp, &model, "back from its file", 0);
    m.shutdown();
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T10);
}

/// SE2377: the same load on a node with room: past the index budget, the
/// changes wait for the slow build in the node's memory, nothing fails,
/// and the index ends with every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disk_forms_changes_past_the_budget_on_a_roomy_node_only_lag() {
    const T11: u64 = 61_306_000_788;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    let dir = TempDir::new();
    let mut model = Model::new();
    let (eng, m, def, sp, ix) =
        disk_form_mid_merge(T11, &dir, &mut model, Duration::from_secs(10)).await;
    for lo in (10_000..20_000).step_by(500) {
        let rs = rows_of(lo, lo + 500, 0);
        put(&eng, &def, &sp, &rs).await;
        note(&mut model, &rs);
        assert!(!matches!(ix.phase(), Phase::Failed(_)), "{:?}", ix.phase());
    }
    ondisk::SLOW_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
    wait_size(&ix, &model, "after the load");
    check_tenant(&m, T11, &def, &sp, &model, "after the load", 0);
    m.shutdown();
    ondisk::TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|x| x.0 != T11);
}

/// Every file under `root` with its bytes, but those under `u<unit>` for a
/// unit of `skip`; once two reads 300 ms apart agree (saves in flight end).
fn settled_files(
    root: &std::path::Path,
    skip: &[u64],
) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    fn walk(d: &std::path::Path, out: &mut std::collections::BTreeMap<PathBuf, Vec<u8>>) {
        for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out);
            } else if let Ok(b) = std::fs::read(&p) {
                out.insert(p, b);
            }
        }
    }
    let read = || {
        let mut out = std::collections::BTreeMap::new();
        for u in std::fs::read_dir(root).into_iter().flatten().flatten() {
            let name = u.file_name().to_string_lossy().to_string();
            let unit = name.strip_prefix('u').and_then(|n| n.parse::<u64>().ok());
            if unit.is_some_and(|n| skip.contains(&n)) {
                continue;
            }
            walk(&u.path(), &mut out);
        }
        out
    };
    let until = std::time::Instant::now() + Duration::from_secs(30);
    let mut last = read();
    loop {
        std::thread::sleep(Duration::from_millis(300));
        let now = read();
        if now == last || std::time::Instant::now() >= until {
            return now;
        }
        last = now;
    }
}

/// SE2420: a unit's replica that leaves this node (what
/// `UnitMachine::removed` does once the removal is durable:
/// `EngineSnapshots::drop_unit`) takes its vector graphs with it (files,
/// workers, floors); another tenant's stay as they were; a replica that
/// comes back builds them again from its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_leaves_takes_its_vector_files_and_one_that_returns_builds_them() {
    use sprig_raft::UnitSnapshots as _;
    const OTHER: u64 = TENANT + 1;
    let _one = pressure().lock().await;
    ROOMY.store(true, std::sync::atomic::Ordering::Relaxed);
    let dir = TempDir::new();
    let eng = open(&dir.0);
    let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
    let def = def();
    let rows: Vec<(i64, i64, Option<Vec<f32>>)> = (0..1_500)
        .map(|id| (id, id % 10, Some(vec_of(id, 0))))
        .collect();
    let mut model = Model::new();
    for (id, c, v) in &rows {
        model.insert(*id, (*c, v.clone()));
    }
    let sp = Space::plain(TENANT, 41, Vec::new(), false, &def);
    let sp2 = Space::plain(OTHER, 41, Vec::new(), false, &def);
    put(&eng, &def, &sp, &rows).await;
    put(&eng, &def, &sp2, &rows).await;
    wait_ready(&m, &def, &sp);
    m.ensure_column(OTHER, &def, &sp2, 2, Metric::Euclidean)
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no index"))
        .handle
        .wait_built(Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{e}"));
    check(&m, &def, &sp, &model, "before");

    let root = eng.data_dir().join(ROOT);
    let unit = sprig_engine::Engine::unit_of_tenant(TENANT);
    let other = sprig_engine::Engine::unit_of_tenant(OTHER);
    let unit_dir = root.join(format!("u{}", unit.0));
    assert!(unit_dir.is_dir(), "the tenant's graph is here");
    let floors = |u: sprig_engine::UnitId| -> Vec<String> {
        eng.log_floor_names("ai/vec/")
            .into_iter()
            .filter(|n| eng.log_floor_of(u, n).is_some())
            .collect()
    };
    assert!(!floors(unit).is_empty(), "the tenant's graph holds a floor");
    let others = settled_files(&root, &[unit.0]);
    assert!(
        others
            .keys()
            .any(|p| p.starts_with(root.join(format!("u{}", other.0)))),
        "the other tenant's graph is here"
    );
    let snaps = sprig_raft::EngineSnapshots::new(eng.clone());
    let at = eng.last_applied_of(unit);
    let snapshot = snaps.export(unit).unwrap_or_else(|e| panic!("{e}"));

    // The replica leaves.
    snaps.drop_unit(unit).unwrap_or_else(|e| panic!("{e}"));
    let t0 = std::time::Instant::now();
    while unit_dir.exists() && t0.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !unit_dir.exists(),
        "the tenant's vector files stay after its replica left"
    );
    println!("vecgone: the tenant's files went in {:?}", t0.elapsed());
    std::thread::sleep(Duration::from_millis(1500));
    assert!(
        !unit_dir.exists(),
        "the tenant's vector directory came back"
    );
    assert_eq!(floors(unit), Vec::<String>::new(), "the tenant's floors");
    assert!(
        settled_files(&root, &[unit.0]) == others,
        "the other tenant's vector files changed"
    );

    // It comes back: built again from its rows.
    snaps
        .ingest(unit, at, &snapshot)
        .unwrap_or_else(|e| panic!("{e}"));
    wait_ready(&m, &def, &sp);
    check(&m, &def, &sp, &model, "back");
    assert!(unit_dir.is_dir(), "the tenant's graph is built again");
    m.shutdown();
}
