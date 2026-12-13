//! The apply-time full-text index over a real engine: a build of the rows
//! already there, changes followed from the log, a restart that replays
//! from the files' position, and the same scores as the in-memory index.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::ids::{DbId, ObjectId};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{EngineConfig, StoreKind};
use sprig_exec::{FtMode, FtSpec, FullText};
use sprig_search::innodb::{self, Analyzer, LowerFold, MemIndex, Rules};

use super::*;
use crate::engine::keys::Space;
use crate::engine::row::{self, Datum};
use crate::engine::table;

const TENANT: u64 = 61_306_000_777;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-gw-ft-{}-{}",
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

fn def() -> Arc<TableDef> {
    table::parse(ObjectId(40), 3, DbId(1), T).unwrap_or_else(|e| panic!("{e}"))
}

async fn put(eng: &sprig_engine::Engine, def: &TableDef, sp: &Space, rows: &[(i64, &str, &str)]) {
    let mut tx = Tx::begin(eng, TxnOptions::default()).unwrap_or_else(|e| panic!("{e}"));
    for (id, t, b) in rows {
        let r = vec![
            Datum::Int(*id),
            Datum::Str(Bytes::from(t.to_string())),
            Datum::Str(Bytes::from(b.to_string())),
        ];
        let k = keys::row_key(sp, def, &r[..1]).unwrap_or_else(|| panic!("key"));
        let v = row::encode(def, sp, &r).unwrap_or_else(|e| panic!("{e}"));
        tx.put(Bytes::from(k), v)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
}

async fn del(eng: &sprig_engine::Engine, def: &TableDef, sp: &Space, id: i64) {
    let mut tx = Tx::begin(eng, TxnOptions::default()).unwrap_or_else(|e| panic!("{e}"));
    let k = keys::row_key(sp, def, &[Datum::Int(id)]).unwrap_or_else(|| panic!("key"));
    tx.delete(Bytes::from(k))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
}

fn search(
    m: &Arc<Manager>,
    def: &Arc<TableDef>,
    sp: &Space,
    mode: FtMode,
    q: &str,
) -> Vec<(i64, f32)> {
    search_of(TENANT, m, def, sp, mode, q)
}

/// Runs `f` again while it answers the retryable 39826 (the index still a
/// commit behind after the read's 2 s wait, on a loaded host), as a client
/// must; up to 60 s (SE2375).
fn fresh<T>(
    mut f: impl FnMut() -> Result<T, sprig_exec::SqlError>,
) -> Result<T, sprig_exec::SqlError> {
    let until = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        match f() {
            Err(e) if e.code == 39826 && std::time::Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(50));
            }
            r => return r,
        }
    }
}

/// [`search`] of tenant `tenant`'s table.
fn search_of(
    tenant: u64,
    m: &Arc<Manager>,
    def: &Arc<TableDef>,
    sp: &Space,
    mode: FtMode,
    q: &str,
) -> Vec<(i64, f32)> {
    let s = StmtSearch::new(
        m,
        vec![StmtTable {
            schema: "db".into(),
            name: "docs".into(),
            tenant,
            def: Arc::clone(def),
            sp: sp.clone(),
        }],
    );
    let spec = FtSpec {
        schema: "db".into(),
        table: "docs".into(),
        columns: vec!["body".into(), "title".into()],
        mode,
    };
    s.check(&spec).unwrap_or_else(|e| panic!("{e:?}"));
    let (name, keys) = fresh(|| s.hits(&spec, q.as_bytes()))
        .unwrap_or_else(|e| panic!("{e:?}"))
        .unwrap_or_else(|| panic!("no hits"));
    assert_eq!(name, "ft");
    keys.iter()
        .map(|k| {
            let Datum::Int(id) = k[0] else {
                panic!("{k:?}")
            };
            #[allow(clippy::cast_possible_truncation)]
            let sc = s
                .score(&spec, q.as_bytes(), k)
                .unwrap_or_else(|e| panic!("{e:?}")) as f32;
            (id, sc)
        })
        .collect()
}

/// The same history in memory: the expected answer. `hist` is every
/// write in order: a row's new words, or `None` for its delete.
fn expect(hist: &[(i64, Option<(&str, &str)>)], mode: FtMode, q: &str) -> Vec<(i64, f32)> {
    let a = Analyzer::new(Rules::default(), Arc::new(LowerFold));
    let mut ix = MemIndex::default();
    let mut ids: Vec<i64> = Vec::new();
    let mut live: std::collections::HashMap<i64, u64> = std::collections::HashMap::new();
    for (id, row) in hist {
        if let Some(d) = live.remove(id) {
            ix.remove(d);
        }
        if let Some((t, b)) = row {
            let d = ix.add(&a, &[t, b]);
            ids.push(*id);
            live.insert(*id, d);
        } else {
            ids.push(*id);
            let d = ix.add(&a, &[""]);
            ix.remove(d);
        }
    }
    // The placeholder documents of deletes hold no words: no effect.
    let node = match mode {
        FtMode::Boolean => innodb::parse_boolean(q, &a).unwrap_or_else(|e| panic!("{e}")),
        _ => innodb::parse_natural(q, &a),
    };
    let mut hits: Vec<(i64, f32, u64)> = innodb::rank(&node, &ix)
        .into_iter()
        .map(|(d, s)| (ids[usize::try_from(d).unwrap_or(0)], s, d))
        .collect();
    innodb::order_hits(&mut hits);
    hits.into_iter().map(|(i, s, _)| (i, s)).collect()
}

fn by_id(mut v: Vec<(i64, f32)>) -> Vec<(i64, f32)> {
    v.sort_by_key(|x| x.0);
    v
}

/// A page of the best rows (`top_hits`, for `ORDER BY MATCH ... DESC LIMIT
/// n`) is the first `n` rows of the whole answer, in its order, equal
/// scores included (many rows score the same here), and `score` answers
/// for them from the page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_of_the_best_rows_is_the_start_of_the_whole_answer() {
    let dir = TempDir::new();
    let def = def();
    let eng = open(&dir.0);
    let m = Manager::open(&eng, false).unwrap_or_else(|e| panic!("{e}"));
    let sp = Space::plain(TENANT, 40, Vec::new(), false, &def);
    let words = [
        "red",
        "red apple",
        "apple",
        "red red",
        "green apple",
        "red apple pie",
    ];
    let rows: Vec<(i64, String)> = (1..=300)
        .map(|i| {
            (
                i,
                words[usize::try_from(i).unwrap_or(0) % words.len()].to_owned(),
            )
        })
        .collect();
    let refs: Vec<(i64, &str, &str)> = rows.iter().map(|(i, b)| (*i, "note", b.as_str())).collect();
    put(&eng, &def, &sp, &refs).await;
    m.sync_table(TENANT, &def, &sp)
        .unwrap_or_else(|e| panic!("{e}"));
    let spec = FtSpec {
        schema: "db".into(),
        table: "docs".into(),
        columns: vec!["body".into(), "title".into()],
        mode: FtMode::Natural,
    };
    let stmt = || {
        StmtSearch::new(
            &m,
            vec![StmtTable {
                schema: "db".into(),
                name: "docs".into(),
                tenant: TENANT,
                def: Arc::clone(&def),
                sp: sp.clone(),
            }],
        )
    };
    for q in ["red apple", "note", "apple pie", "note red"] {
        let all = fresh(|| stmt().hits(&spec, q.as_bytes()))
            .unwrap_or_else(|e| panic!("{e:?}"))
            .unwrap_or_else(|| panic!("no hits"))
            .1;
        for n in [1usize, 7, 50, 299, 400] {
            let s = stmt();
            let page = s
                .top_hits(&spec, q.as_bytes(), n)
                .unwrap_or_else(|e| panic!("{e:?}"))
                .unwrap_or_else(|| panic!("no hits"))
                .1;
            let want: Vec<_> = all.iter().take(n).cloned().collect();
            assert_eq!(page, want, "{q} LIMIT {n}");
            let full = stmt();
            for k in &page {
                // The same score, bit for bit.
                let paged = s
                    .score(&spec, q.as_bytes(), k)
                    .unwrap_or_else(|e| panic!("{e:?}"));
                let whole = full
                    .score(&spec, q.as_bytes(), k)
                    .unwrap_or_else(|e| panic!("{e:?}"));
                assert_eq!(paged.to_bits(), whole.to_bits(), "{q}: {k:?}");
            }
        }
    }
    m.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)] // one scenario: build, follow, restart, drop
async fn builds_follows_and_recovers() {
    let dir = TempDir::new();
    let def = def();
    assert_eq!(def.fulltext.len(), 1);
    let mut dels: Vec<usize> = Vec::new();
    let hist = |rows: &[(i64, &'static str, &'static str)], dels: &[usize]| {
        let mut h: Vec<(i64, Option<(&str, &str)>)> = Vec::new();
        for (i, (id, t, b)) in rows.iter().enumerate() {
            if dels.contains(&i) {
                h.push((2, None));
            }
            h.push((*id, Some((*t, *b))));
        }
        if dels.contains(&rows.len()) {
            h.push((2, None));
        }
        h
    };
    let mut rows: Vec<(i64, &'static str, &'static str)> = vec![
        (1, "MySQL tutorial", "DBMS stands for DataBase"),
        (
            2,
            "How To Use MySQL Well",
            "After you went through a tutorial",
        ),
        (3, "Optimizing MySQL", "In this tutorial we show"),
    ];
    {
        let eng = open(&dir.0);
        let m = Manager::open(&eng, false).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(TENANT, 40, Vec::new(), false, &def);
        // Rows before the index: the build reads them.
        put(&eng, &def, &sp, &rows).await;
        let ixs = m
            .sync_table(TENANT, &def, &sp)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(ixs.len(), 1);
        // The build done first, as a FULLTEXT key's DDL waits for it
        // (`after_ddl`): a build reads the rows as it finds them, so one
        // that read them after the writes below held their last versions
        // only, without the tombstones of the old ones that the history
        // has (lead-small, SE1019: 1 run in 6 alone, 4 to 7 in 10 beside
        // another build).
        let h = Arc::clone(&ixs[0].handle);
        tokio::task::block_in_place(|| h.wait_built(Duration::from_secs(60)))
            .unwrap_or_else(|e| panic!("{e}"));
        // Rows after: the log brings them.
        let more = [
            (4, "1001 MySQL Tricks", "1. Never run mysqld as root"),
            (
                5,
                "MySQL vs. YourSQL",
                "In the following database comparison",
            ),
            (6, "MySQL Security", "When configured properly, MySQL"),
        ];
        put(&eng, &def, &sp, &more).await;
        rows.extend(more);
        // An update and a delete.
        put(
            &eng,
            &def,
            &sp,
            &[(3, "Optimizing Postgres", "In this guide")],
        )
        .await;
        rows.push((3, "Optimizing Postgres", "In this guide"));
        del(&eng, &def, &sp, 2).await;
        dels.push(rows.len());
        for (mode, q) in [
            (FtMode::Natural, "database"),
            (FtMode::Natural, "mysql tutorial"),
            (FtMode::Boolean, "+mysql -yoursql"),
            (FtMode::Boolean, "\"never run\" tutor*"),
        ] {
            assert_eq!(
                by_id(search(&m, &def, &sp, mode, q)),
                by_id(expect(&hist(&rows, &dels), mode, q)),
                "{q}"
            );
        }
        m.shutdown();
    }
    // A restart: the index reopens at its files' position and replays.
    {
        let eng = open(&dir.0);
        let m = Manager::open(&eng, false).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(TENANT, 40, Vec::new(), false, &def);
        put(
            &eng,
            &def,
            &sp,
            &[(7, "Database tuning", "tutorial on database")],
        )
        .await;
        rows.push((7, "Database tuning", "tutorial on database"));
        for (mode, q) in [
            (FtMode::Natural, "database"),
            (FtMode::Boolean, "tutorial >database"),
        ] {
            assert_eq!(
                by_id(search(&m, &def, &sp, mode, q)),
                by_id(expect(&hist(&rows, &dels), mode, q)),
                "{q}"
            );
        }
        // The key goes: the index and its files go.
        let mut plain = (*def).clone();
        plain.fulltext.clear();
        plain.version += 1;
        assert!(
            m.sync_table(TENANT, &plain, &sp)
                .unwrap_or_default()
                .is_empty()
        );
        assert!(std::fs::read_dir(dir.0.join("idx")).is_ok_and(|mut u| {
            u.all(|u| {
                u.ok().is_none_or(|u| {
                    std::fs::read_dir(u.path())
                        .map(|t| {
                            t.flatten().all(|t| {
                                std::fs::read_dir(t.path())
                                    .map(|i| i.count() == 0)
                                    .unwrap_or(true)
                            })
                        })
                        .unwrap_or(true)
                })
            })
        }));
        m.shutdown();
    }
}

/// The hits of `spec` through a statement over `def`: the index's name
/// and (id, score) per row, best first; or the error.
fn hits_of(
    m: &Arc<Manager>,
    def: &Arc<TableDef>,
    sp: &Space,
    spec: &FtSpec,
    q: &str,
) -> Result<(String, Vec<(i64, f64)>), SqlError> {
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
    s.check(spec)?;
    let (name, keys) = fresh(|| s.hits(spec, q.as_bytes()))?.unwrap_or_default();
    let mut out = Vec::new();
    for k in &keys {
        let Datum::Int(id) = k[0] else {
            panic!("{k:?}")
        };
        out.push((id, s.score(spec, q.as_bytes(), k)?));
    }
    Ok((name, out))
}

/// A search index on a table (lead-ft, SE1011): `MATCH` over exactly its
/// `TEXT` columns reads its own apply-time index, with the same rows and
/// scores as a `FULLTEXT` key over those columns; a key and a search index
/// of one name live side by side; `MATCH` over other columns is 39821, and
/// on a table with neither 1191. Columns that can't be in a `FULLTEXT` key
/// leave the index out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_search_index_serves_match_like_a_key() {
    let dir = TempDir::new();
    let keyed = def();
    let eng = open(&dir.0);
    let m = Manager::open(&eng, false).unwrap_or_else(|e| panic!("{e}"));
    let sp = Space::plain(TENANT, 40, Vec::new(), false, &keyed);
    let rows = [
        (1, "red apple", "a note on apples"),
        (2, "green", "red red pie"),
        (3, "blue", "nothing here"),
        (4, "apple pie", "red apple pie with apples"),
    ];
    put(&eng, &keyed, &sp, &rows).await;
    // Both: the key `ft` (title, body) and a search index also named `ft`
    // over (title, body), plus `sb` over body alone.
    let mut both = (*keyed).clone();
    both.search = search_keys(
        &both,
        &[
            ("ft".into(), vec!["title".into(), "body".into()]),
            ("sb".into(), vec!["body".into()]),
            // An INT column: left out.
            ("bad".into(), vec!["id".into()]),
        ],
    );
    assert_eq!(
        both.search
            .iter()
            .map(|k| k.name.as_str())
            .collect::<Vec<_>>(),
        ["ft", "sb"]
    );
    let both = Arc::new(both);
    let spec = |cols: &[&str], mode| FtSpec {
        schema: "db".into(),
        table: "docs".into(),
        columns: cols.iter().map(|c| (*c).to_owned()).collect(),
        mode,
    };
    let built = m
        .sync_table(TENANT, &both, &sp)
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(built.len(), 3);
    assert_ne!(
        built[0].dir, built[1].dir,
        "a key and a search index of one name"
    );
    // Only search indexes: the same answers as the key.
    let mut only = (*both).clone();
    only.fulltext.clear();
    let only = Arc::new(only);
    for (mode, q) in [
        (FtMode::Natural, "red apple"),
        (FtMode::Boolean, "+red -green"),
        (FtMode::Boolean, "appl*"),
        (FtMode::Expansion, "pie"),
    ] {
        let want = hits_of(&m, &keyed, &sp, &spec(&["title", "body"], mode), q)
            .unwrap_or_else(|e| panic!("{e:?}"));
        let got = hits_of(&m, &only, &sp, &spec(&["body", "title"], mode), q)
            .unwrap_or_else(|e| panic!("{e:?}"));
        assert_eq!(want.0, "ft");
        assert_eq!(got, want, "{q}");
    }
    let body = hits_of(&m, &only, &sp, &spec(&["body"], FtMode::Natural), "red")
        .unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(body.0, "sb");
    assert_eq!(body.1.iter().map(|h| h.0).collect::<Vec<_>>(), [2, 4]);
    // Other columns: 39821 with a search index on the table, 1191 without.
    let e = hits_of(&m, &only, &sp, &spec(&["title"], FtMode::Natural), "red")
        .err()
        .unwrap_or_else(|| panic!("no error"));
    assert_eq!(e.code, 39821, "{e:?}");
    let mut none = (*only).clone();
    none.search.clear();
    let e = hits_of(
        &m,
        &Arc::new(none),
        &sp,
        &spec(&["body"], FtMode::Natural),
        "red",
    )
    .err()
    .unwrap_or_else(|| panic!("no error"));
    assert_eq!(e.code, 1191, "{e:?}");
    // A search index replaced by one of the same name over other columns,
    // at the same table version: built again.
    let mut moved = (*only).clone();
    moved.search = search_keys(&moved, &[("sb".into(), vec!["title".into()])]);
    let moved = Arc::new(moved);
    let t = hits_of(&m, &moved, &sp, &spec(&["title"], FtMode::Natural), "red")
        .unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(t.1.iter().map(|h| h.0).collect::<Vec<_>>(), [1]);
    m.shutdown();
}

#[test]
fn collation_terms_fold_and_keep_prefixes() {
    let ai = CollationFold::new(
        Collation::from_name("utf8mb4_uca1400_ai_ci").unwrap_or_else(|| panic!("coll")),
    );
    assert_eq!(ai.term("Café"), ai.term("cafe"));
    assert_eq!(ai.term("ÜBER"), ai.term("uber"));
    assert!(ai.term("tutorial").starts_with(&ai.term("tu")));
    let bin =
        CollationFold::new(Collation::from_name("utf8mb4_bin").unwrap_or_else(|| panic!("coll")));
    assert_ne!(bin.term("Cafe"), bin.term("cafe"));
}

/// SE1020: `TRUNCATE TABLE` moves the rows to a new generation under the
/// same definition version. `MATCH` then searches an index of the new
/// generation: the old rows are never found, the new ones are (before,
/// the index stayed on the old, emptied rows and found nothing new).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_row_generation_moves_the_index() {
    // A tenant of its own: the other tests in this module run at the same
    // time on `TENANT`'s indexes.
    const T9: u64 = 61_306_000_790;
    let dir = TempDir::new();
    let def = def();
    let eng = open(&dir.0);
    let m = Manager::open(&eng, false).unwrap_or_else(|e| panic!("{e}"));
    let sp = Space::plain(T9, 40, Vec::new(), false, &def);
    let old = [
        (1, "MySQL tutorial", "DBMS stands for DataBase"),
        (2, "Optimizing MySQL", "In this tutorial we show"),
    ];
    put(&eng, &def, &sp, &old).await;
    let first = m
        .sync_table(T9, &def, &sp)
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        by_id(search_of(T9, &m, &def, &sp, FtMode::Natural, "tutorial"))
            .iter()
            .map(|x| x.0)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    let sp2 = Space {
        layout: Arc::new(crate::engine::layout::Layout {
            row_gen: sp.layout.row_gen + 1,
            ..(*sp.layout).clone()
        }),
        ..sp.clone()
    };
    let fresh = [
        (7, "A tutorial on vectors", "after the truncate"),
        (8, "Postgres", "nothing about it"),
    ];
    put(&eng, &def, &sp2, &fresh).await;
    let hist: Vec<(i64, Option<(&str, &str)>)> =
        fresh.iter().map(|(i, t, b)| (*i, Some((*t, *b)))).collect();
    for (mode, q) in [
        (FtMode::Natural, "tutorial"),
        (FtMode::Boolean, "+truncate"),
        (FtMode::Natural, "postgres mysql"),
    ] {
        assert_eq!(
            by_id(search_of(T9, &m, &def, &sp2, mode, q)),
            by_id(expect(&hist, mode, q)),
            "{q}"
        );
    }
    let moved = m
        .sync_table(T9, &def, &sp2)
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(moved[0].def.row_gen, sp2.layout.row_gen);
    assert!(moved[0].def.generation > first[0].def.generation);
    assert!(!first[0].dir.exists(), "the old index's files stayed");
    m.shutdown();
}
