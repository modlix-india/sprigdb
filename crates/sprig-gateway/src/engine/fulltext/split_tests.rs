//! SE1655: `MATCH` on a table split into shards answers as the same table
//! kept whole: the same rows, bit-equal scores, the same pages, split four
//! ways, after a re-split of one shard and a merge of two, and with every
//! shard searched through the remote call's serving side.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::ids::{DbId, ObjectId};
use sprig_engine::shards::{SplitCmd, SplitSpec, Target};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{EngineConfig, StoreKind};
use sprig_exec::{FtMode, FtSpec, FullText};

use super::*;
use crate::engine::keys::Space;
use crate::engine::row::{self, Datum};
use crate::engine::table;

const TENANT: u64 = 61_306_000_778;
const WHOLE: u32 = 40;
const SPLIT: u32 = 41;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-gw-ftsplit-{}-{}",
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

const T: &str = "CREATE TABLE `docs` (\n  `id` int(11) NOT NULL,\n  `title` varchar(200) DEFAULT NULL,\n  `body` text DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  FULLTEXT KEY `ft` (`title`,`body`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

fn def_of(object: u32) -> Arc<TableDef> {
    table::parse(ObjectId(u64::from(object)), 3, DbId(1), T).unwrap_or_else(|e| panic!("{e}"))
}

const VOCAB: [&str; 24] = [
    "amber", "basil", "cedar", "delta", "ember", "fjord", "grove", "harbor", "indigo", "jasper",
    "kelp", "lumen", "maple", "nectar", "onyx", "pebble", "quartz", "raven", "sable", "thistle",
    "umber", "velvet", "willow", "yarrow",
];

const SENTENCES: [&str; 20] = [
    "The river runs past the old mill in the morning light",
    "A garden of roses grows beside the stone wall",
    "Running water turns the wheel of the mill",
    "Morning light falls on the quiet harbor town",
    "The old library keeps maps of every river in the land",
    "Children play in the garden until the evening bell",
    "A storm over the harbor kept the boats at home",
    "Fresh bread from the bakery smells of the morning",
    "The mill was rebuilt after the great flood",
    "Light rain fell on the garden all night",
    "The harbor master counts the boats each evening",
    "Old maps show a road along the river to the sea",
    "Water from the mountain spring is cold and clear",
    "The bakery opens before the morning light",
    "Roses and thistles grow wild along the stone road",
    "The library reading room is quiet in the evening",
    "A bridge of stone crosses the river near the mill",
    "Boats leave the harbor with the morning tide",
    "The flood reached the garden wall but not the house",
    "Evening bells ring over the quiet water",
];

/// 2,000 rows of words from [`VOCAB`] and 200 rows of English sentences,
/// the same every run.
fn corpus() -> Vec<(i64, String, String)> {
    let mut x: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        usize::try_from(x % n as u64).unwrap_or(0)
    };
    let mut out = Vec::new();
    for i in 0..2000i64 {
        let words = |k: usize, next: &mut dyn FnMut(usize) -> usize| {
            (0..k)
                .map(|_| VOCAB[next(VOCAB.len())])
                .collect::<Vec<_>>()
                .join(" ")
        };
        let nt = 1 + next(3);
        let title = words(nt, &mut next);
        let nb = 3 + next(10);
        let body = words(nb, &mut next);
        out.push((i + 1, title, body));
    }
    for i in 0..200i64 {
        let s = SENTENCES[usize::try_from(i).unwrap_or(0) % SENTENCES.len()];
        let w = VOCAB[next(VOCAB.len())];
        out.push((10_001 + i, format!("note {}", i % 7), format!("{s} {w}")));
    }
    out
}

/// 30 queries: natural language and boolean.
const QUERIES: [(bool, &str); 30] = [
    (false, "amber"),
    (false, "basil cedar"),
    (false, "delta ember fjord"),
    (false, "harbor"),
    (false, "quartz raven"),
    (false, "the river"),
    (false, "morning light"),
    (false, "willow yarrow umber"),
    (false, "kelp"),
    (false, "maple nectar onyx pebble"),
    (false, "sable"),
    (false, "velvet thistle"),
    (false, "running water"),
    (false, "garden roses"),
    (false, "indigo jasper lumen"),
    (true, "+amber -basil"),
    (true, "+cedar +delta"),
    (true, "amb*"),
    (true, "\"quartz raven\""),
    (true, "+(maple nectar) -onyx"),
    (true, "~sable velvet"),
    (true, ">willow <yarrow"),
    (true, "+harbor ~indigo"),
    (true, "lum*"),
    (true, "\"the river\""),
    (true, "+light -morning"),
    (true, "+(kelp grove) +umber"),
    (true, "-fjord +ember"),
    (true, "jasper (onyx pebble)"),
    (true, "+river* water"),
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

/// One search's rows and scores (`top`: a page of the best rows), in the
/// search's order.
/// [`run_once`], again while the index answers that it didn't catch up in
/// time (39826, retryable: a client tries again), for up to 60 s: on a busy
/// host the apply-time index can be more than its 2 s wait behind (SE2375).
fn run(
    m: &Arc<Manager>,
    def: &Arc<TableDef>,
    sp: &Space,
    boolean: bool,
    q: &str,
    top: Option<usize>,
) -> Result<Vec<(i64, f32)>, SqlError> {
    let until = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        match run_once(m, def, sp, boolean, q, top) {
            Err(e) if e.code == 39826 && std::time::Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(50));
            }
            r => return r,
        }
    }
}

fn run_once(
    m: &Arc<Manager>,
    def: &Arc<TableDef>,
    sp: &Space,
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
            def: Arc::clone(def),
            sp: sp.clone(),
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

/// Rows by score (bits), best first.
fn groups(v: &[(i64, f32)]) -> BTreeMap<u32, BTreeSet<i64>> {
    let mut g: BTreeMap<u32, BTreeSet<i64>> = BTreeMap::new();
    for (id, s) in v {
        g.entry(s.to_bits()).or_default().insert(*id);
    }
    g
}

/// `got` answers as `want`: the same scores in the same order (to the
/// bit), and the same rows for each score; for a page, the rows tied at
/// its last score may be other rows of that score.
fn same(want: &[(i64, f32)], got: &[(i64, f32)], page: bool, what: &str) {
    let ws: Vec<u32> = want.iter().map(|x| x.1.to_bits()).collect();
    let gs: Vec<u32> = got.iter().map(|x| x.1.to_bits()).collect();
    assert_eq!(ws, gs, "{what}: the scores differ");
    let (mut wg, mut gg) = (groups(want), groups(got));
    if page && let Some(last) = want.last().map(|x| x.1.to_bits()) {
        wg.remove(&last);
        gg.remove(&last);
    }
    assert_eq!(wg, gg, "{what}: the rows differ");
}

/// Every query on the split table answers as on the whole one: whole
/// answers and pages of 10 and 100. Returns the rows found in all.
fn compare(m: &Arc<Manager>, tables: &[(Arc<TableDef>, Space); 2], stage: &str) -> usize {
    let mut rows = 0;
    for (boolean, q) in QUERIES {
        for top in [None, Some(10), Some(100)] {
            let w = run(m, &tables[0].0, &tables[0].1, boolean, q, top)
                .unwrap_or_else(|e| panic!("{stage} whole {q}: {e:?}"));
            let g = run(m, &tables[1].0, &tables[1].1, boolean, q, top)
                .unwrap_or_else(|e| panic!("{stage} split {q}: {e:?}"));
            same(&w, &g, top.is_some(), &format!("{stage} {q:?} top {top:?}"));
            if top.is_none() {
                rows += g.len();
            }
        }
    }
    rows
}

/// Proposes `cmd` on `unit` and waits for it to apply.
fn step(eng: &sprig_engine::Engine, unit: UnitId, cmd: &SplitCmd) {
    eng.propose_split(unit, cmd, sprig_engine::Durability::Local)
        .unwrap_or_else(|e| panic!("{e}"))
        .wait_applied()
        .unwrap_or_else(|e| panic!("{e}"));
}

/// A job from `sources` to `targets` (`(lo, shard)`), copied and cut over.
fn job(
    eng: &sprig_engine::Engine,
    id: u64,
    sources: &[u32],
    objects: Vec<u32>,
    targets: &[(u64, u32)],
) {
    let spec = SplitSpec {
        job: id,
        tenant: TENANT,
        sources: sources.to_vec(),
        objects,
        dist: Vec::new(),
        targets: targets
            .iter()
            .map(|&(lo, shard)| Target { lo, shard })
            .collect(),
    };
    let unit_of = |s: u32| {
        sprig_engine::shards::shard_unit(TENANT, s)
            .unwrap_or_else(|| sprig_engine::Engine::unit_of_tenant(TENANT))
    };
    for &s in sources {
        let unit = unit_of(s);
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
                    job: id,
                    from,
                    to: to.clone(),
                },
            );
            after = to;
        }
    }
    for &s in sources {
        eng.propose_cutover(unit_of(s), id, vec![1], 0, sprig_engine::Durability::Local)
            .unwrap_or_else(|e| panic!("{e}"))
            .wait_applied()
            .unwrap_or_else(|e| panic!("{e}"));
    }
}

/// The two tables (whole, split) with the corpus, the split one split four
/// ways with rows added after the split, and the manager.
async fn setup(
    eng: &sprig_engine::Engine,
) -> (
    Arc<Manager>,
    [(Arc<TableDef>, Space); 2],
    Vec<(i64, String, String)>,
) {
    let m = Manager::open(eng, false).unwrap_or_else(|e| panic!("{e}"));
    let tables = [WHOLE, SPLIT].map(|o| {
        let d = def_of(o);
        let sp = Space::plain(TENANT, o, Vec::new(), false, &d);
        (d, sp)
    });
    let rows = corpus();
    let (first, later) = rows.split_at(2000);
    for (d, sp) in &tables {
        put(eng, d, sp, first).await;
    }
    // The split table's index is built before the split, as a node that
    // served it whole has it.
    let before = compare(&m, &tables, "whole");
    assert!(before > 1000, "the queries find rows: {before}");
    job(
        eng,
        9,
        &[0],
        vec![SPLIT],
        &(0..4u64)
            .map(|i| (i << 62, 2 + u32::try_from(i).unwrap_or(0)))
            .collect::<Vec<_>>(),
    );
    assert_eq!(
        eng.object_map(TENANT, SPLIT).map(|m| m.shards()),
        Some(vec![2, 3, 4, 5])
    );
    // Rows written after the split land in the shards' units.
    for (d, sp) in &tables {
        put(eng, d, sp, later).await;
    }
    (m, tables, rows)
}

/// The index directories of the split table, by unit.
fn dirs(eng: &sprig_engine::Engine) -> BTreeSet<u64> {
    let root = eng.data_dir().join("idx");
    let mut out = BTreeSet::new();
    for u in std::fs::read_dir(&root).into_iter().flatten().flatten() {
        let name = u.file_name().to_string_lossy().to_string();
        let Some(n) = name.strip_prefix('u').and_then(|n| n.parse::<u64>().ok()) else {
            continue;
        };
        let t = u.path().join(format!("t{SPLIT}"));
        if std::fs::read_dir(&t).is_ok_and(|mut d| d.next().is_some()) {
            out.insert(n);
        }
    }
    out
}

fn units_of(shards: &[u32]) -> BTreeSet<u64> {
    shards.iter().map(|s| unit_of_shard(TENANT, *s).0).collect()
}

/// Item 2: a split table answers every query as the whole table, after the
/// split (with rows written since), a re-split of one shard and a merge of
/// two; `WITH QUERY EXPANSION` is refused on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_table_answers_match_as_the_whole_table() {
    let dir = TempDir::new();
    let eng = open(&dir.0);
    let (m, tables, _) = setup(&eng).await;
    let n = compare(&m, &tables, "split four ways");
    assert!(n > 1000, "{n}");
    // A re-split of shard 2, then a merge of shards 4 and 5.
    job(&eng, 10, &[2], Vec::new(), &[(0, 6), (1 << 61, 7)]);
    compare(&m, &tables, "re-split");
    job(&eng, 11, &[4, 5], Vec::new(), &[(2 << 62, 8)]);
    assert_eq!(
        eng.object_map(TENANT, SPLIT).map(|m| m.shards()),
        Some(vec![6, 7, 3, 8])
    );
    compare(&m, &tables, "merge");
    let spec = FtSpec {
        schema: "db".into(),
        table: "docs".into(),
        columns: vec!["title".into(), "body".into()],
        mode: FtMode::Expansion,
    };
    let s = StmtSearch::new(
        &m,
        vec![StmtTable {
            schema: "db".into(),
            name: "docs".into(),
            tenant: TENANT,
            def: Arc::clone(&tables[1].0),
            sp: tables[1].1.clone(),
        }],
    );
    let e = s.hits(&spec, b"amber").map(|_| ()).unwrap_err();
    assert_eq!(
        e.code,
        SprigCode::StatementNotDistributable.number(),
        "{e:?}"
    );
    m.shutdown();
}

/// Item 1: one index per shard under the shard's unit, made when the shard
/// is born here, none left in the tenant's unit; after a re-split and a
/// merge exactly the current shards'. Item 3: every shard searched through
/// the remote call's serving side (protobuf both ways) answers the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_split_table_keeps_an_index_per_shard_and_answers_through_the_call() {
    let dir = TempDir::new();
    let eng = open(&dir.0);
    let (m, tables, _) = setup(&eng).await;
    // Born here: each shard's index is made from the table's at once.
    let want = units_of(&[2, 3, 4, 5]);
    let t0 = std::time::Instant::now();
    while !want.is_subset(&dirs(&eng)) && t0.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        want.is_subset(&dirs(&eng)),
        "shard indexes at birth: {:?}",
        dirs(&eng)
    );
    compare(&m, &tables, "split");
    assert_eq!(
        dirs(&eng),
        want,
        "the tenant unit's index of the split table went"
    );
    job(&eng, 10, &[2], Vec::new(), &[(0, 6), (1 << 61, 7)]);
    job(&eng, 11, &[4, 5], Vec::new(), &[(2 << 62, 8)]);
    compare(&m, &tables, "re-split and merge");
    assert_eq!(dirs(&eng), units_of(&[3, 6, 7, 8]));
    // Every shard through the call.
    let lb = Arc::new(crate::fulltext_peer::LoopBack::new(&m, Duration::ZERO));
    m.set_remote(Arc::clone(&lb) as Arc<dyn RemoteShards>);
    compare(&m, &tables, "remote");
    let calls = lb.calls.load(Ordering::Relaxed);
    assert!(
        calls >= u64::try_from(QUERIES.len() * 3 * 4 * 2).unwrap_or(0),
        "every shard answered through the call: {calls}"
    );
    assert_eq!(
        dirs(&eng),
        units_of(&[3, 6, 7, 8]),
        "the spare indexes stay"
    );
    m.shutdown();
}

/// SE2406: a split table's shards held on other nodes are asked at once,
/// not one after another: with each call taking 150 ms, a search over four
/// such shards (two phases) has calls in flight side by side; its answers
/// stay the whole table's. (The time is printed, not bounded: a loaded
/// machine stretches it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn far_shards_are_asked_at_once() {
    let dir = TempDir::new();
    let eng = open(&dir.0);
    let (m, tables, _) = setup(&eng).await;
    let pause = Duration::from_millis(150);
    let lb = Arc::new(crate::fulltext_peer::LoopBack::new(&m, pause));
    m.set_remote(Arc::clone(&lb) as Arc<dyn RemoteShards>);
    let (boolean, q) = QUERIES[0];
    let w = run(&m, &tables[0].0, &tables[0].1, boolean, q, Some(10))
        .unwrap_or_else(|e| panic!("whole: {e:?}"));
    let calls = lb.calls.load(Ordering::SeqCst);
    let t0 = std::time::Instant::now();
    let g = run(&m, &tables[1].0, &tables[1].1, boolean, q, Some(10))
        .unwrap_or_else(|e| panic!("split: {e:?}"));
    let took = t0.elapsed();
    same(&w, &g, true, "far shards at once");
    let asked = lb.calls.load(Ordering::SeqCst) - calls;
    assert_eq!(asked, 8, "four shards, two phases each");
    assert!(
        lb.most.load(Ordering::SeqCst) >= 2,
        "the shards were asked one after another"
    );
    println!(
        "{took:?} for {asked} calls of {pause:?}, at most {} at once",
        lb.most.load(Ordering::SeqCst)
    );
    m.shutdown();
}

/// The call's request and replies keep every field (statistics, hits with
/// their scores to the bit).
#[test]
fn shard_searches_round_trip_through_protobuf() {
    use sprig_search::innodb::Stats;
    let def = FtDef {
        shard: 7,
        generation: 3,
        ..wanted(
            TENANT,
            SPLIT,
            &def_of(SPLIT),
            &crate::engine::layout::Layout::first(&def_of(SPLIT)),
            &def_of(SPLIT).fulltext[0],
            false,
        )
        .unwrap_or_else(|| panic!("wanted"))
    };
    let ask = ShardAsk {
        def,
        layout: vec![1, 2, 3],
        query: b"+amber -\"basil cedar\"".to_vec(),
        boolean: true,
    };
    let mut global = Stats {
        n: 2200,
        ..Stats::default()
    };
    global.terms.insert(("00a1".into(), false), (17, 19));
    global.terms.insert(("00b2".into(), true), (3, 3));
    let r = crate::fulltext_peer::request_pb(&ask, Some((&global, Some(10))))
        .unwrap_or_else(|e| panic!("{e}"));
    let r: sprig_api::proto::internal::FullTextShardRequest =
        prost::Message::decode(prost::Message::encode_to_vec(&r).as_slice())
            .unwrap_or_else(|e| panic!("{e}"));
    let (back, g, top) = crate::fulltext_peer::request_of(&r).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(back, ask);
    assert_eq!(g, Some(global.clone()));
    assert_eq!(top, Some(10));
    let p = crate::fulltext_peer::stats_pb(&global);
    assert_eq!(crate::fulltext_peer::stats_of(&p), global);
}
