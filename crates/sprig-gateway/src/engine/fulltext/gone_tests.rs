//! SE2420: a unit's replica that leaves this node (a move, a removal)
//! takes its full-text indexes with it: files, workers and log floors. The
//! other units' index files stay as they were, and a replica that comes
//! back builds its indexes again from its rows and answers as before.
//!
//! The departure is what `UnitMachine::removed` does once a replica's
//! removal is durable: `EngineSnapshots::drop_unit`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::ids::{DbId, ObjectId};
use sprig_engine::shards::{SplitCmd, SplitSpec, Target};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{EngineConfig, StoreKind};
use sprig_exec::{FtMode, FtSpec, FullText};
use sprig_raft::UnitSnapshots as _;

use super::*;
use crate::engine::keys::Space;
use crate::engine::row::{self, Datum};
use crate::engine::table;

const TENANT: u64 = 61_306_000_779;
const WHOLE: u32 = 40;
const SPLIT: u32 = 41;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-gw-ftgone-{}-{}",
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

fn open(dir: &Path) -> sprig_engine::Engine {
    let mut cfg = EngineConfig::new(dir);
    cfg.store = StoreKind::Rocks;
    cfg.checkpoint_interval = Duration::ZERO;
    sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"))
}

const T: &str = "CREATE TABLE `docs` (\n  `id` int(11) NOT NULL,\n  `title` varchar(200) DEFAULT NULL,\n  `body` text DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  FULLTEXT KEY `ft` (`title`,`body`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

fn def_of(object: u32) -> Arc<TableDef> {
    table::parse(ObjectId(u64::from(object)), 3, DbId(1), T).unwrap_or_else(|e| panic!("{e}"))
}

const VOCAB: [&str; 16] = [
    "amber", "basil", "cedar", "delta", "ember", "fjord", "grove", "harbor", "indigo", "jasper",
    "kelp", "lumen", "maple", "nectar", "onyx", "pebble",
];

/// 1,200 rows of words from [`VOCAB`], the same every run.
fn corpus() -> Vec<(i64, String, String)> {
    let mut x: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        usize::try_from(x % n as u64).unwrap_or(0)
    };
    (0..1200i64)
        .map(|i| {
            let mut words = |k: usize| {
                (0..k)
                    .map(|_| VOCAB[next(VOCAB.len())])
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            let title = words(1 + usize::try_from(i % 3).unwrap_or(0));
            let body = words(4 + usize::try_from(i % 7).unwrap_or(0));
            (i + 1, title, body)
        })
        .collect()
}

/// 12 queries: natural language and boolean.
const QUERIES: [(bool, &str); 12] = [
    (false, "amber"),
    (false, "basil cedar"),
    (false, "delta ember fjord"),
    (false, "harbor"),
    (false, "kelp lumen"),
    (false, "maple nectar onyx pebble"),
    (true, "+amber -basil"),
    (true, "+cedar +delta"),
    (true, "amb*"),
    (true, "\"grove harbor\""),
    (true, "+(maple nectar) -onyx"),
    (true, ">indigo <jasper"),
];

async fn put(
    eng: &sprig_engine::Engine,
    def: &TableDef,
    sp: &Space,
    rows: &[(i64, String, String)],
) {
    for chunk in rows.chunks(200) {
        let mut tx = Tx::begin(eng, TxnOptions::default()).unwrap_or_else(|e| panic!("{e}"));
        for (id, t, b) in chunk {
            let r = vec![
                Datum::Int(*id),
                Datum::Str(Bytes::from(t.clone())),
                Datum::Str(Bytes::from(b.clone())),
            ];
            let k = keys::row_key(sp, def, &r[..1]).unwrap_or_else(|| panic!("key"));
            let v = row::encode(def, sp, &r).unwrap_or_else(|e| panic!("{e}"));
            tx.put(Bytes::from(k), v)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
        }
        tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
    }
}

/// One search's rows and scores, retried while the index answers that it
/// didn't catch up in time (39826, retryable), for up to 60 s.
fn run(
    m: &Arc<Manager>,
    table: &(Arc<TableDef>, Space),
    boolean: bool,
    q: &str,
    top: Option<usize>,
) -> Vec<(i64, f32)> {
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        match run_once(m, table, boolean, q, top) {
            Err(e) if e.code == 39826 && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(50));
            }
            r => return r.unwrap_or_else(|e| panic!("{q}: {e:?}")),
        }
    }
}

fn run_once(
    m: &Arc<Manager>,
    table: &(Arc<TableDef>, Space),
    boolean: bool,
    q: &str,
    top: Option<usize>,
) -> Result<Vec<(i64, f32)>, SqlError> {
    let s = StmtSearch::new(
        m,
        vec![StmtTable {
            schema: "db".into(),
            name: "docs".into(),
            tenant: TENANT,
            def: Arc::clone(&table.0),
            sp: table.1.clone(),
        }],
    );
    let spec = FtSpec {
        schema: "db".into(),
        table: "docs".into(),
        columns: vec!["title".into(), "body".into()],
        mode: if boolean {
            FtMode::Boolean
        } else {
            FtMode::Natural
        },
    };
    let found = match top {
        Some(n) => s.top_hits(&spec, q.as_bytes(), n)?,
        None => s.hits(&spec, q.as_bytes())?,
    };
    let (_, keys) = found.unwrap_or_else(|| panic!("no hits for {q}"));
    keys.iter()
        .map(|k| {
            let Datum::Int(id) = k[0] else {
                panic!("{k:?}")
            };
            #[allow(clippy::cast_possible_truncation)]
            let sc = s.score(&spec, q.as_bytes(), k).map(|x| x as f32)?;
            Ok((id, sc))
        })
        .collect()
}

/// Every query answers the split table as the whole one: the same scores
/// to the bit in the same order, the same rows per score (a page's last
/// score may hold other rows of it). Returns the rows found.
fn compare(m: &Arc<Manager>, tables: &[(Arc<TableDef>, Space); 2], stage: &str) -> usize {
    let mut rows = 0;
    for (boolean, q) in QUERIES {
        for top in [None, Some(10)] {
            let w = run(m, &tables[0], boolean, q, top);
            let g = run(m, &tables[1], boolean, q, top);
            let bits = |v: &[(i64, f32)]| v.iter().map(|x| x.1.to_bits()).collect::<Vec<_>>();
            assert_eq!(
                bits(&w),
                bits(&g),
                "{stage} {q:?} {top:?}: the scores differ"
            );
            let by_score = |v: &[(i64, f32)]| {
                let mut b: BTreeMap<u32, Vec<i64>> = BTreeMap::new();
                for (id, s) in v {
                    b.entry(s.to_bits()).or_default().push(*id);
                }
                if top.is_some()
                    && let Some(last) = v.last()
                {
                    b.remove(&last.1.to_bits());
                }
                for ids in b.values_mut() {
                    ids.sort_unstable();
                }
                b
            };
            assert_eq!(
                by_score(&w),
                by_score(&g),
                "{stage} {q:?} {top:?}: the rows differ"
            );
            if top.is_none() {
                rows += g.len();
            }
        }
    }
    rows
}

fn step(eng: &sprig_engine::Engine, unit: UnitId, cmd: &SplitCmd) {
    eng.propose_split(unit, cmd, sprig_engine::Durability::Local)
        .unwrap_or_else(|e| panic!("{e}"))
        .wait_applied()
        .unwrap_or_else(|e| panic!("{e}"));
}

/// The split table split four ways (shards 2 to 5), copied and cut over.
fn split_four(eng: &sprig_engine::Engine) {
    let spec = SplitSpec {
        job: 9,
        tenant: TENANT,
        sources: vec![0],
        objects: vec![SPLIT],
        dist: Vec::new(),
        targets: (0..4u64)
            .map(|i| Target {
                lo: i << 62,
                shard: 2 + u32::try_from(i).unwrap_or(0),
            })
            .collect(),
    };
    let unit = sprig_engine::Engine::unit_of_tenant(TENANT);
    step(eng, unit, &SplitCmd::Build(spec.clone()));
    let mut after = Vec::new();
    while let Some((from, to)) = eng
        .next_split_chunk(unit, &after, 1 << 14)
        .unwrap_or_else(|e| panic!("{e}"))
    {
        step(
            eng,
            unit,
            &SplitCmd::Chunk {
                job: 9,
                from,
                to: to.clone(),
            },
        );
        after = to;
    }
    eng.propose_cutover(unit, 9, vec![1], 0, sprig_engine::Durability::Local)
        .unwrap_or_else(|e| panic!("{e}"))
        .wait_applied()
        .unwrap_or_else(|e| panic!("{e}"));
}

/// Every file under `root` with its bytes, but those under `u<unit>` for
/// a unit of `skip`.
fn files(root: &Path, skip: &[u64]) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(d: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out);
            } else if let Ok(b) = std::fs::read(&p) {
                out.insert(p, b);
            }
        }
    }
    let mut out = BTreeMap::new();
    for u in std::fs::read_dir(root).into_iter().flatten().flatten() {
        let name = u.file_name().to_string_lossy().to_string();
        let unit = name.strip_prefix('u').and_then(|n| n.parse::<u64>().ok());
        if unit.is_some_and(|n| skip.contains(&n)) {
            continue;
        }
        walk(&u.path(), &mut out);
    }
    out
}

/// [`files`] once two reads 300 ms apart agree (commits in flight end).
fn settled(root: &Path, skip: &[u64]) -> BTreeMap<PathBuf, Vec<u8>> {
    let until = Instant::now() + Duration::from_secs(30);
    let mut last = files(root, skip);
    loop {
        std::thread::sleep(Duration::from_millis(300));
        let now = files(root, skip);
        if now == last || Instant::now() >= until {
            return now;
        }
        last = now;
    }
}

/// The full-text floors held on `unit`.
fn floors_on(eng: &sprig_engine::Engine, unit: UnitId) -> Vec<String> {
    eng.log_floor_names("ai/ft/")
        .into_iter()
        .filter(|n| eng.log_floor_of(unit, n).is_some())
        .collect()
}

/// How long `dir` took to go, if it went within `wait`.
fn gone_within(dir: &Path, wait: Duration) -> Option<Duration> {
    let t0 = Instant::now();
    loop {
        if !dir.exists() {
            return Some(t0.elapsed());
        }
        if t0.elapsed() >= wait {
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The two tables (whole, split four ways) with the rows, every index
/// built by the queries; the manager and the rows a round of queries finds.
async fn setup(eng: &sprig_engine::Engine) -> (Arc<Manager>, [(Arc<TableDef>, Space); 2], usize) {
    let m = Manager::open(eng, false).unwrap_or_else(|e| panic!("{e}"));
    let tables = [WHOLE, SPLIT].map(|o| {
        let d = def_of(o);
        let sp = Space::plain(TENANT, o, Vec::new(), false, &d);
        (d, sp)
    });
    let rows = corpus();
    let (first, later) = rows.split_at(900);
    for (d, sp) in &tables {
        put(eng, d, sp, first).await;
    }
    compare(&m, &tables, "whole");
    split_four(eng);
    for (d, sp) in &tables {
        put(eng, d, sp, later).await;
    }
    let found = compare(&m, &tables, "split");
    assert!(found > 500, "the queries find rows: {found}");
    (m, tables, found)
}

/// Item 1 (SE2420): a shard's replica leaves, then comes back; then the
/// tenant unit's replica leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_leaves_takes_its_full_text_files_and_one_that_returns_builds_them() {
    let dir = TempDir::new();
    let eng = open(&dir.0);
    let (m, tables, found) = setup(&eng).await;

    let root = eng.data_dir().join("idx");
    let snaps = sprig_raft::EngineSnapshots::new(eng.clone());
    let s3 = unit_of_shard(TENANT, 3);
    let home = sprig_engine::Engine::unit_of_tenant(TENANT);
    let s3_dir = root.join(format!("u{}", s3.0));
    let home_dir = root.join(format!("u{}", home.0));
    assert!(s3_dir.is_dir(), "shard 3's index is here");
    assert!(
        !floors_on(&eng, s3).is_empty(),
        "shard 3's index holds a floor"
    );
    let others = settled(&root, &[s3.0]);
    assert!(
        others.keys().any(|p| p.starts_with(&home_dir)),
        "the whole table's index is in the tenant unit's directory"
    );
    // What a leader would send a new replica here.
    let at = eng.last_applied_of(s3);
    let snapshot = snaps.export(s3).unwrap_or_else(|e| panic!("{e}"));

    // 1. Shard 3's replica leaves this node.
    snaps.drop_unit(s3).unwrap_or_else(|e| panic!("{e}"));
    let took = gone_within(&s3_dir, Duration::from_secs(5));
    assert!(
        took.is_some(),
        "shard 3's index files stay after its replica left: {:?}",
        files(&root, &[])
            .keys()
            .filter(|p| p.starts_with(&s3_dir))
            .collect::<Vec<_>>()
    );
    println!("ftgone: shard 3's files went in {took:?}");
    // Longer than a worker's floor period: a worker left running would
    // have raised its floor (or written its files) again by now.
    std::thread::sleep(Duration::from_millis(1500));
    assert!(!s3_dir.exists(), "shard 3's index directory came back");
    assert_eq!(
        floors_on(&eng, s3),
        Vec::<String>::new(),
        "shard 3's floors"
    );
    assert!(
        files(&root, &[s3.0]) == others,
        "the other units' index files changed"
    );

    // 2. It comes back (a move onto this node again): built from its rows.
    snaps
        .ingest(s3, at, &snapshot)
        .unwrap_or_else(|e| panic!("{e}"));
    let back = compare(&m, &tables, "back");
    assert_eq!(back, found, "the rows found after the shard came back");
    assert!(s3_dir.is_dir(), "shard 3's index is built again");

    // 3. The tenant unit's replica leaves; the shards' files stay.
    let shards = settled(&root, &[home.0]);
    snaps.drop_unit(home).unwrap_or_else(|e| panic!("{e}"));
    let took = gone_within(&home_dir, Duration::from_secs(5));
    assert!(
        took.is_some(),
        "the tenant unit's index files stay after its replica left"
    );
    println!("ftgone: the tenant unit's files went in {took:?}");
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        floors_on(&eng, home),
        Vec::<String>::new(),
        "the tenant unit's floors"
    );
    assert!(
        files(&root, &[home.0]) == shards,
        "the shards' index files changed"
    );
    m.shutdown();
}

/// Item 4 (SE2420): indexes reopened at a start for a unit whose replica
/// went while the node was down (or whose drop a crash cut short) go with
/// `forget_unit`, what an orphan sweep would call for them (a follow-up:
/// SE2420 lands without one); the other units' files stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn indexes_reopened_for_a_departed_unit_go_with_the_sweep() {
    let dir = TempDir::new();
    let s3 = unit_of_shard(TENANT, 3);
    {
        let eng = open(&dir.0);
        let (m, _, _) = setup(&eng).await;
        m.shutdown();
    }
    let eng = open(&dir.0);
    let m = Manager::open(&eng, false).unwrap_or_else(|e| panic!("{e}"));
    let root = eng.data_dir().join("idx");
    let s3_dir = root.join(format!("u{}", s3.0));
    assert!(s3_dir.is_dir(), "shard 3's index reopened");
    assert!(m.units_on_disk().contains(&s3.0), "{:?}", m.units_on_disk());
    let others = settled(&root, &[s3.0]);
    assert!(
        m.forget_unit(s3) >= 1,
        "shard 3's reopened index was dropped"
    );
    assert!(!s3_dir.exists(), "shard 3's directory went");
    assert!(!m.units_on_disk().contains(&s3.0));
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        floors_on(&eng, s3),
        Vec::<String>::new(),
        "shard 3's floors"
    );
    assert!(
        files(&root, &[s3.0]) == others,
        "the other units' index files changed"
    );
    assert_eq!(m.forget_unit(s3), 0, "a second sweep finds nothing");
    m.shutdown();
}
