//! A table whose next row generation or key index number is one it still
//! uses (the 16-bit counters stop at 65,535, SE2710): every change that
//! would take that number answers 39960 before it writes anything. Without
//! the refusal the change's keys land on live ones, or live keys end up on
//! the garbage list, which deletes them.

use std::sync::Mutex;

use sprig_engine::keys::kind;

use super::*;
use crate::engine::assign::Env;
use crate::engine::ddl::{REWRITE, Rewrite, Session};
use crate::engine::ddljob::DdlJob;
use crate::engine::indexes::{Entry, Record};
use crate::engine::layout::LayoutRecord;
use crate::engine::{alter, keys};

const OBJECT: u32 = 20;
const MAX: u16 = u16::MAX;

/// No secondary index: the row generation is at its limit.
const GEN: &str = "CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  `a` int(11) DEFAULT NULL,\n  `s` varchar(10) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

/// One secondary index: the key index numbers are at their limit.
const IDX: &str = "CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  `a` int(11) DEFAULT NULL,\n  `s` varchar(10) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `ka` (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

fn sess() -> Session {
    Session {
        env: Env::STRICT,
        wait: Duration::from_millis(200),
        db: "sbtest".into(),
        conn: 7,
        account: ("root".into(), "%".into()),
    }
}

fn def(f: &Fake) -> Arc<table::TableDef> {
    f.tables["t"].as_ref().as_ref().unwrap().clone()
}

/// Table `t` (`text`) with three rows, its counters set as a table that
/// has used every number has them: `gens`: rows under generation 65,535
/// with 65,535 next; `ids`: its index under number 65,535 with 65,535
/// next. The records are written before the first statement, so the rows
/// go where they say.
async fn at_limit(text: &str, gens: bool, ids: bool) -> (Engine, Fake, TempDir) {
    let (e, d) = mem();
    let mut f = Fake::new();
    f.tables.insert(
        "t".into(),
        Arc::new(table::parse(ObjectId(u64::from(OBJECT)), 1, DB, text)),
    );
    let t = def(&f);
    let mut rec = LayoutRecord::first(&t);
    if gens {
        rec.row_gen = MAX;
        rec.next_gen = MAX;
    }
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    tx.put_new(
        Bytes::from(keys::layout_key(TENANT.0, OBJECT)),
        rec.encode(),
    )
    .await
    .unwrap();
    if ids {
        let irec = Record {
            next: MAX,
            entries: t
                .index_sigs
                .iter()
                .map(|s| Entry {
                    id: MAX,
                    sig: s.clone(),
                })
                .collect(),
        };
        tx.put_new(
            Bytes::from(keys::index_record_key(TENANT.0, OBJECT)),
            irec.encode(),
        )
        .await
        .unwrap();
    }
    tx.finish().await.unwrap();
    run(
        &e,
        &f,
        "INSERT INTO t VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 300, 'z')",
        &[],
    )
    .await
    .unwrap();
    let sp = e.space(TENANT.0, &t).await.unwrap();
    assert_eq!(sp.layout.row_gen, if gens { MAX } else { 0 });
    if ids {
        assert_eq!(&sp.ids[..], &[MAX]);
    }
    (e, f, d)
}

/// Every key of table `t`, its records included, with its value.
fn state(e: &Engine) -> Vec<(Bytes, Bytes)> {
    let p = keys::object_prefix(TENANT.0, OBJECT);
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let all = tx.scan(&p, &keys::prefix_end(&p), false, 100_000).unwrap();
    tx.rollback();
    all
}

/// The table's records as they are now.
fn records(e: &Engine) -> (Option<LayoutRecord>, Option<Record>) {
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let l = tx
        .get(&keys::layout_key(TENANT.0, OBJECT))
        .unwrap()
        .map(|r| LayoutRecord::decode(&r).unwrap());
    let i = tx
        .get(&keys::index_record_key(TENANT.0, OBJECT))
        .unwrap()
        .map(|r| Record::decode(&r).unwrap());
    tx.rollback();
    (l, i)
}

/// What the records show of a number given twice (empty: nothing).
fn collision(e: &Engine) -> String {
    let (l, i) = records(e);
    let mut out = Vec::new();
    if let Some(l) = &l {
        if l.garbage.contains(&(kind::PRIMARY, l.row_gen)) {
            out.push(format!(
                "the garbage list names the live generation {}",
                l.row_gen
            ));
        }
        if let Some(b) = &l.building
            && b.generation == l.row_gen
        {
            out.push(format!(
                "the rewrite builds into the live generation {}",
                l.row_gen
            ));
        }
    }
    if let Some(i) = &i {
        for (n, e) in i.entries.iter().enumerate() {
            if i.entries[..n].iter().any(|o| o.id == e.id) {
                out.push(format!("two indexes share key index number {}", e.id));
            }
            if l.as_ref().is_some_and(|l| {
                l.garbage
                    .iter()
                    .any(|&(k, id)| k != kind::PRIMARY && id == e.id)
            }) {
                out.push(format!(
                    "the garbage list names live key index number {}",
                    e.id
                ));
            }
        }
    }
    out.join("; ")
}

/// The change answered 39960 and wrote nothing: every key of the table
/// and both its records as they were, and its rows still read.
async fn refused<T: std::fmt::Debug>(
    e: &Engine,
    f: &Fake,
    before: &[(Bytes, Bytes)],
    r: &sprig_common::Result<T>,
    what: &str,
    says: &str,
) {
    let after = state(e);
    let code = r.as_ref().err().map(|x| x.protocol().mysql_errno);
    let (l, i) = records(e);
    assert!(
        code == Some(39960) && after == before,
        "{what}: answered {r:?}; the table's keys {} ({} before, {} after); {}; layout record now {:?}; index record now {:?}",
        if after == before {
            "unchanged"
        } else {
            "changed"
        },
        before.len(),
        after.len(),
        collision(e),
        l.map(|l| (
            l.row_gen,
            l.next_gen,
            l.garbage,
            l.building.map(|b| b.generation)
        )),
        i.map(|i| (i.next, i.entries.iter().map(|e| e.id).collect::<Vec<_>>())),
    );
    let msg = &r.as_ref().err().unwrap().message;
    assert!(msg.contains(says), "{msg}");
    let o = run(e, f, "SELECT id, a, s FROM t ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(o.rows.len(), 3, "{what}: the rows read as before");
}

/// Stage, then (as the catalog would) publish and apply `new`.
async fn alter(e: &Engine, f: &mut Fake, sql: &str, new: &str) -> sprig_common::Result<()> {
    let d0 = def(f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, new).unwrap();
    let a = alter::read(sql).expect("an ALTER TABLE");
    let staged = e.alter_stage(TENANT.0, &d0, &d1, &a, &sess()).await?;
    f.tables.insert("t".into(), Arc::new(Ok(Arc::clone(&d1))));
    e.alter_apply(staged, &d1).await
}

#[tokio::test]
async fn a_held_copy_at_the_generation_limit_is_refused_before_it_writes() {
    let (e, mut f, _d) = at_limit(GEN, true, false).await;
    let before = state(&e);
    let new = GEN.replace("`a` int(11)", "`a` varchar(10)");
    let r = alter(
        &e,
        &mut f,
        "ALTER TABLE t MODIFY a VARCHAR(10), LOCK=SHARED",
        &new,
    )
    .await;
    refused(&e, &f, &before, &r, "held copy", "recreate it").await;
}

#[tokio::test]
async fn a_failing_online_copy_at_the_generation_limit_is_refused_before_it_writes() {
    let (e, mut f, _d) = at_limit(GEN, true, false).await;
    let before = state(&e);
    // Row 3's 300 doesn't fit: the copy would fail and delete what it
    // wrote, which is the live generation.
    let new = GEN.replace("`a` int(11)", "`a` tinyint(4)");
    let r = alter(&e, &mut f, "ALTER TABLE t MODIFY a TINYINT", &new).await;
    refused(&e, &f, &before, &r, "failed online copy", "recreate it").await;
}

#[tokio::test]
async fn an_online_rewrite_at_the_generation_limit_is_refused_before_it_prepares() {
    let (e, f, _d) = at_limit(GEN, true, false).await;
    assert!(
        e.put_new_ddl_job(TENANT.0, &DdlJob::rewrite(OBJECT))
            .await
            .unwrap()
    );
    let before = state(&e);
    let new = GEN.replace("`s` varchar(10)", "`s` char(10)");
    let d0 = def(&f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, &new).unwrap();
    let a = alter::read("ALTER TABLE t MODIFY s CHAR(10)").unwrap();
    let rw = Arc::new(Mutex::new(Rewrite {
        text: Some(new.clone()),
        ..Rewrite::default()
    }));
    let s = sess();
    let r = REWRITE
        .scope(Arc::clone(&rw), e.alter_stage(TENANT.0, &d0, &d1, &a, &s))
        .await
        .map(|_| ());
    refused(&e, &f, &before, &r, "online rewrite", "recreate it").await;
    assert!(!rw.lock().unwrap().prepared, "nothing prepared");
}

#[tokio::test]
async fn truncate_at_the_generation_limit_is_refused_before_it_writes() {
    let (e, f, _d) = at_limit(GEN, true, false).await;
    let before = state(&e);
    let r = e.truncate(TENANT.0, &def(&f), &sess()).await;
    refused(&e, &f, &before, &r, "TRUNCATE (generation)", "recreate it").await;
}

#[tokio::test]
async fn add_index_at_the_index_number_limit_is_refused_before_it_writes() {
    let (e, mut f, _d) = at_limit(IDX, false, true).await;
    let before = state(&e);
    let new = IDX.replace("KEY `ka` (`a`)", "KEY `ka` (`a`),\n  KEY `kb` (`s`)");
    let r = alter(&e, &mut f, "ALTER TABLE t ADD INDEX kb (s)", &new).await;
    refused(&e, &f, &before, &r, "ADD INDEX", "recreate it").await;
}

#[tokio::test]
async fn truncate_at_the_index_number_limit_is_refused_before_it_renumbers() {
    let (e, f, _d) = at_limit(IDX, false, true).await;
    let before = state(&e);
    let r = e.truncate(TENANT.0, &def(&f), &sess()).await;
    refused(
        &e,
        &f,
        &before,
        &r,
        "TRUNCATE (index numbers)",
        "recreate it",
    )
    .await;
}

#[tokio::test]
async fn a_keyspace_build_at_the_index_number_limit_is_refused_before_it_writes() {
    // A definition the engine wasn't told about, with an index the index
    // record lacks: the keyspace build numbers it.
    let (e, f, _d) = at_limit(IDX, false, true).await;
    let before = state(&e);
    let more = IDX.replace("KEY `ka` (`a`)", "KEY `ka` (`a`),\n  KEY `kb` (`s`)");
    let d2 = table::parse(ObjectId(u64::from(OBJECT)), 2, DB, &more).unwrap();
    let r = e.space(TENANT.0, &d2).await.map(|_| ());
    // Reads on the definition the engine numbered still run ([`refused`]
    // reads the rows on it); this definition's statements can't.
    refused(&e, &f, &before, &r, "keyspace build", "can't number").await;
}
