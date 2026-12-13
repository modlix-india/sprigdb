//! A search index's queries over its apply-time index on a real engine:
//! the same rows and scores as `MATCH` for plain words, field-scoped and
//! filtered queries checked on the rows, `Keys`, counts, facets, and
//! statistics of the matches alone (`Scoring::Matched`).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::ids::{DbId, ObjectId};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{EngineConfig, StoreKind};
use sprig_exec::{FtMode, FtSpec, FullText};
use sprig_search::Scoring;
use sprig_search::def::{FieldDef, FieldKind, Flavor, IndexDef, Model, Source};
use sprig_search::query::{Lit, SearchQuery, parse_query_string};
use sprig_search::rpc::{Answer, Op};
use sprig_search::schema::{Key, KeyPart};

use super::super::{Manager, StmtSearch, StmtTable, search_keys};
use super::Run;
use crate::engine::keys::{self, Space};
use crate::engine::row::{self, Datum};
use crate::engine::store::Tx;
use crate::engine::table::{self, TableDef};

const TENANT: u64 = 61_306_000_778;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-gw-ftapi-{}-{}",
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

const T: &str = "CREATE TABLE `items` (\n  `id` int(11) NOT NULL,\n  `name` varchar(200) DEFAULT NULL,\n  `body` text DEFAULT NULL,\n  `brand` varchar(40) DEFAULT NULL,\n  `price` int(11) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

fn table() -> Arc<TableDef> {
    let mut t =
        (*table::parse(ObjectId(41), 3, DbId(1), T).unwrap_or_else(|e| panic!("{e}"))).clone();
    t.search = search_keys(
        &t,
        &[("items_text".into(), vec!["name".into(), "body".into()])],
    );
    Arc::new(t)
}

fn index() -> IndexDef {
    let mut brand = FieldDef::new("brand", Source::Column, FieldKind::Keyword);
    brand.facet = true;
    brand.filter = true;
    let mut price = FieldDef::new("price", Source::Column, FieldKind::Number);
    price.filter = true;
    price.facet = true;
    IndexDef {
        index_id: 9,
        name: "items_text".into(),
        db: "db".into(),
        object: "items".into(),
        object_id: 41,
        model: Model::Table,
        flavor: Flavor::Sql,
        default_analyzer: "standard".into(),
        dynamic: false,
        table: "items".into(),
        key_columns: vec!["id".into()],
        key_types: vec!["int".into()],
        tenant_name: String::new(),
        fields: vec![
            FieldDef::new("name", Source::Column, FieldKind::Text),
            FieldDef::new("body", Source::Column, FieldKind::Text),
            brand,
            price,
        ],
        generation: 1,
        partitions: 2,
        definer_user_id: 0,
        given: serde_json::Value::Null,
        key_prefixes: Vec::new(),
    }
}

async fn put(
    eng: &sprig_engine::Engine,
    def: &TableDef,
    sp: &Space,
    rows: &[(i64, &str, &str, &str, i64)],
) {
    let mut tx = Tx::begin(eng, TxnOptions::default()).unwrap_or_else(|e| panic!("{e}"));
    for (id, n, b, brand, price) in rows {
        let r = vec![
            Datum::Int(*id),
            Datum::Str(Bytes::from(n.to_string())),
            Datum::Str(Bytes::from(b.to_string())),
            Datum::Str(Bytes::from(brand.to_string())),
            Datum::Int(*price),
        ];
        let k = keys::row_key(sp, def, &r[..1]).unwrap_or_else(|| panic!("key"));
        let v = row::encode(def, sp, &r).unwrap_or_else(|e| panic!("{e}"));
        tx.put(Bytes::from(k), v)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
}

fn id_of(k: &Key) -> i64 {
    match k.parts().unwrap_or_else(|e| panic!("{e}")).as_slice() {
        [KeyPart::Int(i)] => *i,
        other => panic!("{other:?}"),
    }
}

fn key(i: i64) -> Key {
    Key::of_parts(&[KeyPart::Int(i)])
}

/// The ops' answers after the unit's commits.
fn run(
    m: &Arc<Manager>,
    t: &TableDef,
    sp: &Space,
    q: &SearchQuery,
    ops: &[Op],
) -> sprig_common::Result<Vec<Answer>> {
    let ixs = m.sync_table(TENANT, t, sp)?;
    let ix = ixs
        .into_iter()
        .find(|x| x.def.search)
        .unwrap_or_else(|| panic!("no search index"));
    ix.handle.wait_built(Duration::from_secs(30))?;
    // The index may still be a commit behind after the read's 2 s wait on a
    // loaded host: the retryable 39826, retried as a client must, up to
    // 60 s (SE2375).
    let until = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        match ix.ready(m.dispatcher()) {
            Err(e)
                if e.code() == Some(sprig_common::SprigCode::SearchWaitTimeout)
                    && std::time::Instant::now() < until =>
            {
                std::thread::sleep(Duration::from_millis(50));
            }
            r => break r?,
        }
    }
    let idx = index();
    Run::new(&ix, t, &idx, q)?.ops(ops)
}

fn hits(a: &Answer) -> Vec<(i64, f32)> {
    match a {
        Answer::Hits(h) => h.iter().map(|h| (id_of(&h.key), h.score)).collect(),
        other => panic!("{other:?}"),
    }
}

fn top(k: usize) -> Op {
    Op::Top {
        k,
        scoring: Scoring::Global,
    }
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_api_queries_over_the_apply_time_index() {
    let dir = TempDir::new();
    let t = table();
    let eng = open(&dir.0);
    let m = Manager::open(&eng, false).unwrap_or_else(|e| panic!("{e}"));
    let sp = Space::plain(TENANT, 41, Vec::new(), false, &t);
    let mut rows: Vec<(i64, String, String, &str, i64)> = Vec::new();
    for i in 1..=24i64 {
        let brand = match i % 4 {
            0 => "hidden",
            2 => "zeta",
            _ => "acme",
        };
        let name = if i % 3 == 0 {
            format!("red running shoe shoe number {i}")
        } else {
            format!("blue walking shoe number {i}")
        };
        let body = if i % 5 == 0 {
            "trail edition".to_owned()
        } else {
            String::new()
        };
        rows.push((i, name, body, brand, i * 5));
    }
    let r: Vec<(i64, &str, &str, &str, i64)> = rows
        .iter()
        .map(|(i, n, b, br, p)| (*i, n.as_str(), b.as_str(), *br, *p))
        .collect();
    put(&eng, &t, &sp, &r).await;

    // Plain words: the rows and scores MATCH gives, best first.
    let q = parse_query_string("shoe running", &[]).unwrap_or_else(|e| panic!("{e}"));
    let got = run(&m, &t, &sp, &q, &[top(100)]).unwrap_or_else(|e| panic!("{e}"));
    let got = hits(&got[0]);
    let s = StmtSearch::new(
        &m,
        vec![StmtTable {
            schema: "db".into(),
            name: "items".into(),
            tenant: TENANT,
            def: Arc::clone(&t),
            sp: sp.clone(),
        }],
    );
    let spec = FtSpec {
        schema: "db".into(),
        table: "items".into(),
        columns: vec!["name".into(), "body".into()],
        mode: FtMode::Natural,
    };
    let (_, want) = s
        .hits(&spec, b"shoe running")
        .unwrap_or_else(|e| panic!("{e:?}"))
        .unwrap_or_else(|| panic!("no hits"));
    let mut want: Vec<(i64, f32)> = want
        .iter()
        .map(|k| {
            let Datum::Int(id) = k[0] else {
                panic!("{k:?}")
            };
            #[allow(clippy::cast_possible_truncation)]
            let sc = s
                .score(&spec, b"shoe running", k)
                .unwrap_or_else(|e| panic!("{e:?}")) as f32;
            (id, sc)
        })
        .collect();
    // Equal scores by the search key, as the copies order them.
    want.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| key(a.0).cmp(&key(b.0))));
    assert_eq!(got.len(), 24);
    assert_eq!(got, want, "MATCH's rows and scores");
    assert!(
        got[..8].iter().all(|(i, _)| i % 3 == 0),
        "the running rows first: {got:?}"
    );

    // A field: `body:trail` only where body says it; `name:trail` nowhere.
    let q = parse_query_string("body:trail", &[]).unwrap_or_else(|e| panic!("{e}"));
    let a = run(&m, &t, &sp, &q, &[top(50), Op::Count]).unwrap_or_else(|e| panic!("{e}"));
    let mut ids: Vec<i64> = hits(&a[0]).iter().map(|h| h.0).collect();
    ids.sort_unstable();
    assert_eq!(ids, [5, 10, 15, 20]);
    assert_eq!(a[1], Answer::Count(4));
    let q = parse_query_string("name:trail", &[]).unwrap_or_else(|e| panic!("{e}"));
    let a = run(&m, &t, &sp, &q, &[top(50)]).unwrap_or_else(|e| panic!("{e}"));
    assert!(hits(&a[0]).is_empty());

    // A filter on a number field and a facet on a keyword field.
    let q = SearchQuery::Bool {
        must: vec![parse_query_string("running", &[]).unwrap_or_else(|e| panic!("{e}"))],
        should: vec![],
        must_not: vec![],
        filter: vec![SearchQuery::Range {
            field: "price".into(),
            lo: std::ops::Bound::Unbounded,
            hi: std::ops::Bound::Included(Lit::Num(60.0)),
        }],
        min_should: 0,
    };
    let a = run(
        &m,
        &t,
        &sp,
        &q,
        &[
            top(50),
            Op::Facet {
                path: "brand".into(),
                n: 5,
                bounds: None,
            },
            Op::Facet {
                path: "price".into(),
                n: 5,
                bounds: Some(vec![0.0, 30.0, 100.0]),
            },
        ],
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let mut ids: Vec<i64> = hits(&a[0]).iter().map(|h| h.0).collect();
    ids.sort_unstable();
    assert_eq!(ids, [3, 6, 9, 12]);
    let Answer::Buckets(b) = &a[1] else {
        panic!("{:?}", a[1])
    };
    let b: Vec<(String, u64)> = b
        .iter()
        .map(|x| (x.value.as_str().unwrap_or("").to_owned(), x.count))
        .collect();
    assert_eq!(
        b,
        [
            ("acme".to_owned(), 2),
            ("hidden".to_owned(), 1),
            ("zeta".to_owned(), 1)
        ]
    );
    let Answer::Buckets(b) = &a[2] else {
        panic!("{:?}", a[2])
    };
    assert_eq!(b.iter().map(|x| x.count).collect::<Vec<_>>(), [1, 3]);

    // Keys (a bound caller's visible rows), and scores over them alone.
    let visible: Vec<Key> = (1..=24).filter(|i| i % 4 != 0).map(key).collect();
    let within = sprig_search::query::SearchQuery::Bool {
        must: vec![parse_query_string("shoe running", &[]).unwrap_or_else(|e| panic!("{e}"))],
        should: vec![],
        must_not: vec![],
        filter: vec![SearchQuery::Keys(visible)],
        min_should: 0,
    };
    let a = run(
        &m,
        &t,
        &sp,
        &within,
        &[
            Op::Top {
                k: 100,
                scoring: Scoring::Matched,
            },
            Op::Count,
        ],
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let h = hits(&a[0]);
    assert_eq!(h.len(), 18);
    assert!(h.iter().all(|(i, _)| i % 4 != 0));
    assert_eq!(a[1], Answer::Count(18));
    // More hidden rows change no visible score.
    put(
        &eng,
        &t,
        &sp,
        &[
            (100, "running running running", "", "hidden", 1),
            (101, "running shoe", "", "hidden", 1),
        ],
    )
    .await;
    let again = run(
        &m,
        &t,
        &sp,
        &within,
        &[Op::Top {
            k: 100,
            scoring: Scoring::Matched,
        }],
    )
    .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(hits(&again[0]), h, "Matched scores move with no hidden row");
    // ... while global scores do, and the new rows are found.
    let q = parse_query_string("running", &[]).unwrap_or_else(|e| panic!("{e}"));
    let a = run(&m, &t, &sp, &q, &[top(1), Op::All { max: 100 }]).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(hits(&a[0])[0].0, 100);
    assert_eq!(hits(&a[1]).len(), 10);
    // Past the window: 39827.
    let e = run(&m, &t, &sp, &q, &[Op::All { max: 5 }]).unwrap_err();
    assert_eq!(
        e.code(),
        Some(sprig_common::SprigCode::SearchWindowExceeded)
    );
    // Every row (`*`), a page of it.
    let a =
        run(&m, &t, &sp, &SearchQuery::All, &[top(3), Op::Count]).unwrap_or_else(|e| panic!("{e}"));
    // Equal scores: by the search key (its JSON), as the copies order them.
    let mut all: Vec<i64> = (1..=24).chain([100, 101]).collect();
    all.sort_by_key(|i| key(*i));
    assert_eq!(
        hits(&a[0]).iter().map(|h| h.0).collect::<Vec<_>>(),
        all[..3]
    );
    assert_eq!(a[1], Answer::Count(26));
    m.shutdown();
}
