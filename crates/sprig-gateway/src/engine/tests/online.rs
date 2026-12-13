//! Online index builds (automatic indexing): the index is published
//! `IGNORED` without entries, every later write keeps it, the backfill
//! writes the rest a batch at a time while writes go on, and making it
//! public touches no row.

use std::collections::BTreeSet;

use super::*;
use crate::engine::assign::Env;
use crate::engine::ddl::{ONLINE_BUILD, Session};
use crate::engine::{alter, keys};

const NAME: &str = "sprig_auto_00c0ffee";

fn sess() -> Session {
    Session {
        env: Env::STRICT,
        wait: Duration::from_secs(5),
        db: "sbtest".into(),
        conn: 1,
        account: ("root".into(), "%".into()),
    }
}

fn with_key(ignored: bool) -> String {
    with_named_key(NAME, ignored)
}

fn with_named_key(name: &str, ignored: bool) -> String {
    let key = format!(
        ",\n  KEY `{name}` (`k`){}",
        if ignored { " IGNORED" } else { "" }
    );
    SBTEST.replace("PRIMARY KEY (`id`)", &format!("PRIMARY KEY (`id`){key}"))
}

fn def_of(f: &Fake) -> Arc<table::TableDef> {
    f.tables["sbtest1"].as_ref().as_ref().unwrap().clone()
}

/// Changes `f`'s table to `text` through the engine's three steps.
async fn change(e: &Engine, f: &mut Fake, text: &str, sql: &str, online: bool) -> Option<u64> {
    let d0 = def_of(f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, text);
    assert!(d1.is_ok(), "{d1:?}");
    let d1 = d1.unwrap();
    let a = alter::read(sql).unwrap();
    let s = sess();
    let staged = if online {
        ONLINE_BUILD
            .scope((), e.alter_stage(TENANT.0, &d0, &d1, &a, &s))
            .await
    } else {
        e.alter_stage(TENANT.0, &d0, &d1, &a, &s).await
    };
    let staged = staged.unwrap();
    let rows = staged.rows;
    e.alter_apply(staged, &d1).await.unwrap();
    f.tables.insert("sbtest1".into(), Arc::new(Ok(d1)));
    rows
}

/// The index's entries, as key bytes.
async fn entries(e: &Engine, d: &table::TableDef) -> BTreeSet<Vec<u8>> {
    let ix = d.indexes.iter().position(|x| x.name == NAME).unwrap();
    let sp = e.space(TENANT.0, d).await.unwrap();
    let p = sp.index(d, ix);
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let got = tx
        .scan(&p, &keys::prefix_end(&p), false, 1_000_000)
        .unwrap();
    got.into_iter().map(|(k, _)| k.to_vec()).collect()
}

/// The entries a fresh build would write: one per row, from its values now.
async fn expected(e: &Engine, d: &table::TableDef) -> BTreeSet<Vec<u8>> {
    let ix = d.indexes.iter().position(|x| x.name == NAME).unwrap();
    let sp = e.space(TENANT.0, d).await.unwrap();
    let p = sp.rows();
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let rows = tx
        .scan(&p, &keys::prefix_end(&p), false, 1_000_000)
        .unwrap();
    rows.iter()
        .map(|(k, v)| {
            let row = crate::engine::row::decode(d, &sp, k, v).unwrap();
            keys::index_entry(&sp, d, ix, &row).unwrap().0
        })
        .collect()
}

#[tokio::test]
async fn an_online_build_adds_an_index_while_writes_go_on() {
    let (e, mut f, _d) = sysbench(3000).await;
    // Step 1: published IGNORED, without entries (no rows copied).
    let rows = change(
        &e,
        &mut f,
        &with_key(true),
        &format!("ALTER TABLE sbtest1 ADD INDEX {NAME} (k) IGNORED"),
        true,
    )
    .await;
    assert_eq!(rows, None);
    let d1 = def_of(&f);
    assert!(d1.indexes[0].ignored);
    assert!(entries(&e, &d1).await.is_empty());
    // No plan reads it.
    let p = bind(&f, "SELECT id FROM sbtest1 WHERE k = 50")
        .unwrap()
        .unwrap();
    assert!(matches!(p.access, Access::Full), "{:?}", p.access);
    // Writes from now on keep it: a new row, and a row not yet backfilled
    // whose key changes.
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(k, c, pad) VALUES (77777, 'x', 'y')",
        &[],
    )
    .await
    .unwrap();
    run(&e, &f, "UPDATE sbtest1 SET k = 88888 WHERE id = 2", &[])
        .await
        .unwrap();
    assert_eq!(entries(&e, &d1).await.len(), 2);
    // Step 2: the backfill, in batches of 128, while another task keeps
    // changing keys and deleting and inserting rows.
    let version = d1.version;
    let current = move || Some(version);
    let writer = async {
        for i in 0..200i64 {
            let id = 1 + (i * 37) % 3000;
            run(
                &e,
                &f,
                &format!("UPDATE sbtest1 SET k = k + 1 WHERE id = {id}"),
                &[],
            )
            .await
            .unwrap();
            if i % 20 == 0 {
                run(
                    &e,
                    &f,
                    &format!("DELETE FROM sbtest1 WHERE id = {}", 3000 - i),
                    &[],
                )
                .await
                .unwrap();
                run(
                    &e,
                    &f,
                    "INSERT INTO sbtest1(k, c, pad) VALUES (5, 'n', 'n')",
                    &[],
                )
                .await
                .unwrap();
            }
            tokio::task::yield_now().await;
        }
    };
    let backfill = e.backfill_index(TENANT.0, &d1, NAME, 128, Duration::from_millis(1), &current);
    let (done, ()) = tokio::join!(backfill, writer);
    // One call to the table's one shard (step 4: calls, not batches).
    let (n, calls) = done.unwrap();
    assert!(n >= 2990 && calls >= 1, "{n} rows in {calls} calls");
    // Every row has exactly its entry: what a fresh build would write.
    let got = entries(&e, &d1).await;
    let want = expected(&e, &d1).await;
    assert_eq!(got.len(), want.len());
    assert!(got == want, "the index differs from a fresh build");
    // Step 3: public, touching no row; plans read it.
    let rows = change(
        &e,
        &mut f,
        &with_key(false),
        &format!("ALTER TABLE sbtest1 ALTER INDEX {NAME} NOT IGNORED"),
        false,
    )
    .await;
    assert_eq!(rows, None);
    let d2 = def_of(&f);
    assert!(!d2.indexes[0].ignored);
    assert_eq!(entries(&e, &d2).await, expected(&e, &d2).await);
    let p = bind(&f, "SELECT id FROM sbtest1 WHERE k = 50")
        .unwrap()
        .unwrap();
    assert!(matches!(p.access, Access::IndexEq { .. }), "{:?}", p.access);
}

#[tokio::test]
async fn a_backfill_stops_when_the_definition_changes() {
    let (e, mut f, _d) = sysbench(500).await;
    change(
        &e,
        &mut f,
        &with_key(true),
        &format!("ALTER TABLE sbtest1 ADD INDEX {NAME} (k) IGNORED"),
        true,
    )
    .await;
    let d1 = def_of(&f);
    let newer = d1.version + 1;
    let r = e
        .backfill_index(TENANT.0, &d1, NAME, 100, Duration::ZERO, &move || {
            Some(newer)
        })
        .await;
    assert_eq!(r.err().map(|e| e.protocol().mysql_errno), Some(1412));
}

#[tokio::test]
async fn without_the_online_mode_an_added_index_is_built_at_once() {
    let (e, mut f, _d) = sysbench(300).await;
    change(
        &e,
        &mut f,
        &with_key(true),
        &format!("ALTER TABLE sbtest1 ADD INDEX {NAME} (k) IGNORED"),
        false,
    )
    .await;
    let d1 = def_of(&f);
    assert_eq!(entries(&e, &d1).await.len(), 300);
}

/// A user's online build of unique key `uk (k)`: staged under
/// `USER_ONLINE` with the name listed, published.
async fn stage_unique(e: &Engine, f: &mut Fake) {
    let d0 = def_of(f);
    let text = SBTEST.replace(
        "PRIMARY KEY (`id`)",
        "PRIMARY KEY (`id`),\n  UNIQUE KEY `uk` (`k`) IGNORED",
    );
    let d1 = table::parse(d0.object, d0.version + 1, DB, &text).unwrap();
    let a = alter::read("ALTER TABLE sbtest1 ADD UNIQUE KEY uk (k)").unwrap();
    let s = sess();
    let names = Arc::new(std::sync::Mutex::new(vec!["uk".to_owned()]));
    let staged = crate::engine::ddl::USER_ONLINE
        .scope(names, e.alter_stage(TENANT.0, &d0, &d1, &a, &s))
        .await
        .unwrap();
    assert_eq!(staged.rows, None);
    e.alter_apply(staged, &d1).await.unwrap();
    f.tables.insert("sbtest1".into(), Arc::new(Ok(d1)));
}

/// SE2320: a unique index's check whose batched entry reads meet the
/// clock uncertainty window (1213, as reads of entries another node leads
/// can with spread shard leaders) reads the batch again with a new view,
/// and the build completes; reads that keep failing fail the change with
/// the 1213, within seconds, instead of hanging.
#[tokio::test]
async fn a_unique_check_reads_again_after_an_uncertain_read() {
    let (e, mut f, _d) = sysbench(300).await;
    stage_unique(&e, &mut f).await;
    let d1 = def_of(&f);
    let version = d1.version;
    let current = move || Some(version);
    e.fail_checks_uncertain(u32::MAX);
    let r = tokio::time::timeout(
        Duration::from_secs(60),
        e.backfill(TENANT.0, &d1, "uk", 64, Duration::ZERO, &current, false),
    )
    .await
    .expect("the check ends");
    assert_eq!(r.unwrap_err().protocol().mysql_errno, 1213);
    e.fail_checks_uncertain(3);
    let (rows, _) = e
        .backfill(TENANT.0, &d1, "uk", 64, Duration::ZERO, &current, false)
        .await
        .unwrap();
    assert_eq!(rows, 300);
    assert_eq!(e.fail_checks_uncertain(0), 0, "all three were met");
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // one build, its writes and its checks
async fn a_unique_index_is_built_online_and_finds_duplicates() {
    let (e, mut f, _d) = sysbench(600).await;
    stage_unique(&e, &mut f).await;
    let d1 = def_of(&f);
    let object = crate::engine::object_of(&d1).unwrap();
    // The table is marked as having an unfinished build.
    let marks = e.online_marks(TENANT.0).unwrap();
    assert_eq!(marks.len(), 1);
    assert_eq!(marks[0].0, object);
    assert_eq!(marks[0].2, vec!["uk".to_owned()]);
    // Writes from now on keep the index and refuse duplicates among
    // themselves.
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(k, c, pad) VALUES (77777, 'x', 'y')",
        &[],
    )
    .await
    .unwrap();
    let dup = run(
        &e,
        &f,
        "INSERT INTO sbtest1(k, c, pad) VALUES (77777, 'x', 'y')",
        &[],
    )
    .await
    .unwrap_err();
    assert_eq!(dup.protocol().mysql_errno, 1062);
    // A row written now with the value of a row the backfill hasn't
    // reached: found by the backfill.
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(k, c, pad) VALUES (5000, 'd', 'd')",
        &[],
    )
    .await
    .unwrap();
    let version = d1.version;
    let current = move || Some(version);
    let r = e
        .backfill(TENANT.0, &d1, "uk", 64, Duration::ZERO, &current, false)
        .await;
    let err = r.unwrap_err();
    assert_eq!(err.protocol().mysql_errno, 1062);
    assert_eq!(err.message, "Duplicate entry '5000' for key 'uk'");
    let r = e
        .backfill(TENANT.0, &d1, "uk", 64, Duration::ZERO, &current, true)
        .await;
    assert_eq!(
        r.unwrap_err().message,
        "Duplicate entry '5000' for key 'sbtest1.uk'"
    );
    // Without the duplicate the build completes, while writes go on, and
    // the entries are a fresh build's.
    run(
        &e,
        &f,
        "DELETE FROM sbtest1 WHERE k = 5000 AND c = 'd'",
        &[],
    )
    .await
    .unwrap();
    let writer = async {
        for i in 0..150i64 {
            let id = 1 + (i * 37) % 600;
            // Moves a key to a value no row has.
            run(
                &e,
                &f,
                &format!("UPDATE sbtest1 SET k = {} WHERE id = {id}", 100_000 + i),
                &[],
            )
            .await
            .unwrap();
            tokio::task::yield_now().await;
        }
    };
    let backfill = e.backfill(
        TENANT.0,
        &d1,
        "uk",
        64,
        Duration::from_millis(1),
        &current,
        false,
    );
    let (done, ()) = tokio::join!(backfill, writer);
    done.unwrap();
    let ix = d1.indexes.iter().position(|x| x.name == "uk").unwrap();
    let sp = e.space(TENANT.0, &d1).await.unwrap();
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let p = sp.index(&d1, ix);
    let got: BTreeSet<Vec<u8>> = tx
        .scan(&p, &keys::prefix_end(&p), false, 1_000_000)
        .unwrap()
        .into_iter()
        .map(|(k, _)| k.to_vec())
        .collect();
    let p = sp.rows();
    let want: BTreeSet<Vec<u8>> = tx
        .scan(&p, &keys::prefix_end(&p), false, 1_000_000)
        .unwrap()
        .iter()
        .map(|(k, v)| {
            let row = crate::engine::row::decode(&d1, &sp, k, v).unwrap();
            keys::index_entry(&sp, &d1, ix, &row).unwrap().0
        })
        .collect();
    assert_eq!(got.len(), 601);
    assert!(got == want, "the index differs from a fresh build");
    e.unmark_online(TENANT.0, object).await.unwrap();
    assert!(e.online_marks(TENANT.0).unwrap().is_empty());
}

/// `c` narrowed to `VARCHAR(100)` (every row converted and copied) and a
/// unique key on `k`, as one copying change.
fn copied_text() -> String {
    SBTEST
        .replace(
            "`c` char(120) NOT NULL DEFAULT ''",
            "`c` varchar(100) NOT NULL DEFAULT ''",
        )
        .replace(
            "PRIMARY KEY (`id`)",
            "PRIMARY KEY (`id`),\n  UNIQUE KEY `uk` (`k`)",
        )
}

const COPYING: &str =
    "ALTER TABLE sbtest1 MODIFY c VARCHAR(100) NOT NULL DEFAULT '', ADD UNIQUE KEY uk (k)";

fn int(d: &Datum) -> i64 {
    match d {
        Datum::Int(v) => *v,
        Datum::UInt(v) => i64::try_from(*v).unwrap(),
        other => panic!("not an integer: {other:?}"),
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // one change, its writer and its checks
async fn a_copying_change_lets_writes_go_on_and_copies_them() {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let (e, mut f, _d) = sysbench(3000).await;
    let d0 = def_of(&f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, &copied_text()).unwrap();
    let a = alter::read(COPYING).unwrap();
    let s = sess();
    let mut model: BTreeMap<i64, i64> = (1..=3000).map(|i| (i, i * 10)).collect();
    let done = AtomicBool::new(false);
    let during = AtomicUsize::new(0);
    let object = crate::engine::object_of(&d1).unwrap();
    // The change is applied as soon as it is staged (the staged change
    // holds the table until then); a write the writer makes after that,
    // still under the old definition, answers 1412 and ends the writer.
    let stage = async {
        let staged = e.alter_stage(TENANT.0, &d0, &d1, &a, &s).await.unwrap();
        done.store(true, Ordering::SeqCst);
        let mut tx = e.begin(TxnOptions::default()).unwrap();
        assert!(
            tx.get(&keys::copying_key(TENANT.0, object))
                .unwrap()
                .is_none()
        );
        drop(tx);
        e.alter_apply(staged, &d1).await.unwrap();
    };
    let writer = async {
        let mut next_id = 3001i64;
        let gone_after = |r: sprig_common::Result<Outcome>| match r {
            Ok(o) => Some(o),
            Err(e) if e.protocol().mysql_errno == 1412 => None,
            Err(e) => panic!("{e}"),
        };
        for i in 0..400i64 {
            let id = 1 + (i * 37) % 3000;
            let Some(o) = gone_after(
                run(
                    &e,
                    &f,
                    &format!("UPDATE sbtest1 SET k = k + 1 WHERE id = {id}"),
                    &[],
                )
                .await,
            ) else {
                break;
            };
            if o.affected == 1 {
                *model.get_mut(&id).unwrap() += 1;
            }
            if i % 10 == 0 {
                let gone = 2999 - i;
                if gone_after(
                    run(
                        &e,
                        &f,
                        &format!("DELETE FROM sbtest1 WHERE id = {gone}"),
                        &[],
                    )
                    .await,
                )
                .is_none()
                {
                    break;
                }
                model.remove(&gone);
                if gone_after(
                    run(
                        &e,
                        &f,
                        &format!(
                            "INSERT INTO sbtest1(k, c, pad) VALUES ({}, 'n', 'n')",
                            900_000 + i
                        ),
                        &[],
                    )
                    .await,
                )
                .is_none()
                {
                    break;
                }
                model.insert(next_id, 900_000 + i);
                next_id += 1;
            }
            if !done.load(Ordering::SeqCst) {
                during.fetch_add(1, Ordering::SeqCst);
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::join!(stage, writer);
    // The writer ran while the rows were copied.
    assert!(
        during.load(Ordering::SeqCst) >= 5,
        "{}",
        during.load(Ordering::SeqCst)
    );
    f.tables.insert("sbtest1".into(), Arc::new(Ok(d1.clone())));
    // Every row as the writes left it, under the new definition.
    let o = run(&e, &f, "SELECT id, k FROM sbtest1 ORDER BY id", &[])
        .await
        .unwrap();
    let got: BTreeMap<i64, i64> = o.rows.iter().map(|r| (int(&r[0]), int(&r[1]))).collect();
    assert_eq!(got.len(), model.len());
    assert!(got == model, "the copy differs from the rows written");
    // The unique key's entries are a fresh build's.
    let ix = d1.indexes.iter().position(|x| x.name == "uk").unwrap();
    let sp = e.space(TENANT.0, &d1).await.unwrap();
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let p = sp.index(&d1, ix);
    let entries: BTreeSet<Vec<u8>> = tx
        .scan(&p, &keys::prefix_end(&p), false, 1_000_000)
        .unwrap()
        .into_iter()
        .map(|(k, _)| k.to_vec())
        .collect();
    let p = sp.rows();
    let want: BTreeSet<Vec<u8>> = tx
        .scan(&p, &keys::prefix_end(&p), false, 1_000_000)
        .unwrap()
        .iter()
        .map(|(k, v)| {
            let row = crate::engine::row::decode(&d1, &sp, k, v).unwrap();
            keys::index_entry(&sp, &d1, ix, &row).unwrap().0
        })
        .collect();
    assert!(entries == want, "the unique key differs from a fresh build");
    drop(tx);
    drop(sp);
    let o = run(&e, &f, "SELECT id FROM sbtest1 WHERE k = 900010", &[])
        .await
        .unwrap();
    assert_eq!(o.rows.len(), 1);
}

#[tokio::test]
async fn a_duplicate_written_during_an_online_copy_fails_the_change_cleanly() {
    let (e, mut f, _d) = sysbench(2000).await;
    let d0 = def_of(&f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, &copied_text()).unwrap();
    let a = alter::read(COPYING).unwrap();
    let s = sess();
    // The writer runs when the copy first lets the runtime go (after its
    // first batch): row 2 takes row 1999's value.
    let stage = async {
        let r = e.alter_stage(TENANT.0, &d0, &d1, &a, &s).await;
        r.map(drop)
    };
    let writer = async {
        run(&e, &f, "UPDATE sbtest1 SET k = 19990 WHERE id = 2", &[])
            .await
            .unwrap();
    };
    let (staged, ()) = tokio::join!(stage, writer);
    let err = staged.unwrap_err();
    assert_eq!(err.protocol().mysql_errno, 1062);
    assert_eq!(err.message, "Duplicate entry '19990' for key 'uk'");
    // Nothing of the copy is left, and the table works as before.
    let object = crate::engine::object_of(&d0).unwrap();
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    assert!(
        tx.get(&keys::copying_key(TENANT.0, object))
            .unwrap()
            .is_none()
    );
    let p = keys::object_prefix(TENANT.0, object);
    let all = tx
        .scan(&p, &keys::prefix_end(&p), false, 1_000_000)
        .unwrap();
    drop(tx);
    let row_keys = all
        .iter()
        .filter(|(k, _)| k[16] == sprig_engine::keys::kind::PRIMARY)
        .count();
    assert_eq!(row_keys, 2000, "only the table's own rows are left");
    assert!(
        !all.iter()
            .any(|(k, _)| k[16] == sprig_engine::keys::kind::UNIQUE),
        "no unique entries are left"
    );
    let o = run(&e, &f, "SELECT id FROM sbtest1 WHERE k = 19990", &[])
        .await
        .unwrap();
    assert_eq!(o.rows.len(), 2);
    // A change without the duplicate then goes through.
    run(&e, &f, "UPDATE sbtest1 SET k = 20 WHERE id = 2", &[])
        .await
        .unwrap();
    let staged = e.alter_stage(TENANT.0, &d0, &d1, &a, &s).await.unwrap();
    e.alter_apply(staged, &d1).await.unwrap();
    f.tables.insert("sbtest1".into(), Arc::new(Ok(d1)));
    let o = run(&e, &f, "SELECT id FROM sbtest1", &[]).await.unwrap();
    assert_eq!(o.rows.len(), 2000);
}

/// Runs `sql` `n` times: the median time (µs) and the rows examined.
async fn timed(e: &Engine, f: &Fake, sql: &str, n: usize) -> (u128, u64) {
    let mut times = Vec::with_capacity(n);
    let mut examined = 0;
    for _ in 0..n {
        let t = std::time::Instant::now();
        let o = run(e, f, sql, &[]).await.unwrap();
        times.push(t.elapsed().as_micros());
        examined = o.examined;
        assert_eq!(o.rows.len(), 1);
    }
    times.sort_unstable();
    (times[n / 2], examined)
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // the loop's steps, in order
async fn a_slow_query_gets_its_index_from_the_loop_and_speeds_up() {
    use sprig_advisor::autoindex::candidates::{self, ColumnInfo, ExistingIndex, TableInfo};
    use sprig_advisor::autoindex::policy::{self, Replay, Verdict};
    use sprig_advisor::autoindex::settings::AutoIndexSettings;
    use sprig_plan::catalog::{IndexDef, IndexPart};
    use sprig_plan::whatif::Hypothetical;
    use sprig_workload::shape::{ColumnRef, PredOp, Predicate, Shape, StmtType, TableRef};

    let (e, mut f, _d) = sysbench(20_000).await;
    let sql = "SELECT id FROM sbtest1 WHERE k = 123450";
    let (slow_us, slow_examined) = timed(&e, &f, sql, 9).await;
    assert_eq!(slow_examined, 20_000);
    // The pattern's shape, as the workload records it.
    let mut shape = Shape::empty(StmtType::Select);
    let t = TableRef {
        alias: "sbtest1".into(),
        object_id: None,
        db: Some("sbtest".into()),
        table: "sbtest1".into(),
        db_id: None,
        derived: false,
    };
    shape.tables = vec![t.clone()];
    shape.predicates = vec![Predicate {
        column: ColumnRef {
            table: None,
            col: "k".into(),
        },
        op: PredOp::Eq,
        args: vec![0],
    }];
    let d0 = def_of(&f);
    let info = TableInfo {
        db: "sbtest".into(),
        table: "sbtest1".into(),
        columns: d0
            .columns
            .iter()
            .map(|c| ColumnInfo {
                name: c.name.clone(),
                indexable: true,
                distinct: None,
            })
            .collect(),
        pk: vec!["id".into()],
        indexes: Vec::<ExistingIndex>::new(),
        rows: 20_000,
    };
    // 1. Candidates.
    let specs = candidates::generate(&shape, &t, &info, None);
    assert_eq!(specs.len(), 1, "{specs:?}");
    let spec = &specs[0];
    assert_eq!(spec.canonical(), "secondary(k)");
    let name = spec.name();
    // 2. Validation: the statement planned without and with it.
    let stmt = Parser::parse_sql(&MySqlDialect {}, sql).unwrap().remove(0);
    let cx = BindCtx {
        tenant: TENANT,
        names: &f,
        current: Some(DB),
        backslash: true,
    };
    let g = crate::engine::general::bind(&cx, &stmt, Some(sql), None)
        .unwrap()
        .unwrap();
    let hypo = Hypothetical {
        schema: "sbtest".into(),
        table: "sbtest1".into(),
        index: IndexDef::new(&name, false, vec![IndexPart::asc(1)]),
        sample_rows: 4096,
    };
    let seed = crate::engine::general::Seed::from_vars(false, &Env::STRICT, |_| None);
    let (before, after) = e
        .general_whatif(TENANT.0, &g, &[], &seed, Some(&hypo))
        .await
        .unwrap();
    let after = after.unwrap();
    assert!(after.reads(&name), "{after:?}");
    let replay = Replay {
        before: before.examined,
        after: after.examined,
        reads: true,
    };
    assert!(
        matches!(
            policy::verdict(&[replay], &AutoIndexSettings::default()),
            Verdict::Accept { .. }
        ),
        "{replay:?}"
    );
    // 3. The online build.
    change(
        &e,
        &mut f,
        &with_named_key(&name, true),
        &format!("ALTER TABLE sbtest1 {} IGNORED", spec.add_clause()),
        true,
    )
    .await;
    let d1 = def_of(&f);
    let current = move || Some(d1.version);
    let d1 = def_of(&f);
    let (rows, _) = e
        .backfill_index(TENANT.0, &d1, &name, 1024, Duration::ZERO, &current)
        .await
        .unwrap();
    assert_eq!(rows, 20_000);
    change(
        &e,
        &mut f,
        &with_named_key(&name, false),
        &format!("ALTER TABLE sbtest1 ALTER INDEX {name} NOT IGNORED"),
        false,
    )
    .await;
    // Latency and rows examined drop; plans that read it are counted.
    let reads0 = crate::autoindex::usage::reads(TENANT.0, d1.object.0, &name);
    let (fast_us, fast_examined) = timed(&e, &f, sql, 9).await;
    assert!(fast_examined <= 2, "{fast_examined}");
    assert!(fast_us * 3 < slow_us, "{slow_us} µs -> {fast_us} µs");
    assert_eq!(
        crate::autoindex::usage::reads(TENANT.0, d1.object.0, &name) - reads0,
        9
    );
    eprintln!(
        "auto index {name}: median {slow_us} µs / {slow_examined} rows -> {fast_us} µs / {fast_examined} rows"
    );
    // 4. Dropped again: back to the scan.
    change(
        &e,
        &mut f,
        SBTEST,
        &format!("ALTER TABLE sbtest1 DROP INDEX {name}"),
        false,
    )
    .await;
    let (_, examined) = timed(&e, &f, sql, 1).await;
    assert_eq!(examined, 20_000);
}

/// A copying change whose statement is dropped mid-copy (its client went
/// away) leaves nothing that holds the table: the same change again goes
/// through, and what the first copy wrote is gone.
#[tokio::test]
async fn a_copying_change_dropped_mid_copy_leaves_the_table_free() {
    let (e, mut f, _d) = sysbench(3000).await;
    let d0 = def_of(&f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, &copied_text()).unwrap();
    let a = alter::read(COPYING).unwrap();
    let s = sess();
    // Batches of 100 with a pause after each: 30 ms is mid-copy.
    let first = tokio::time::timeout(
        Duration::from_millis(30),
        e.alter_stage(TENANT.0, &d0, &d1, &a, &s),
    )
    .await;
    assert!(first.is_err(), "the copy finished within 30 ms");
    let rows = change(&e, &mut f, &copied_text(), COPYING, false).await;
    assert_eq!(rows, Some(3000));
    // The dropped copy's record of what it wrote is gone with it.
    let object = crate::engine::object_of(&def_of(&f)).unwrap();
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    assert!(
        tx.get(&keys::copying_key(TENANT.0, object))
            .unwrap()
            .is_none()
    );
}

/// SE1660: a user's online build records a job for its table, with its
/// kind, state and owner; the owner beats; a job another node left quiet is
/// taken over once, and a second taker with the same stale copy loses.
#[tokio::test]
async fn an_online_build_records_a_job_that_a_quiet_owner_hands_over() {
    use crate::engine::ddljob::{JobKind, JobState, now_ms};
    let (e, mut f, _d) = sysbench(50).await;
    stage_unique(&e, &mut f).await;
    let object = crate::engine::object_of(&def_of(&f)).unwrap();
    let jobs = e.ddl_jobs(TENANT.0).unwrap();
    assert_eq!(jobs.len(), 1);
    let j = &jobs[0];
    assert_eq!(
        (j.object, j.kind, j.state),
        (object, JobKind::AddUnique, JobState::DeleteOnly)
    );
    assert_eq!(j.indexes, vec!["uk".to_owned()]);
    assert_eq!(j.owner, crate::engine::temp::owner());
    assert!(!j.abandoned(now_ms()), "ours");
    assert!(e.beat_ddl_job(TENANT.0, object).await.unwrap());
    // Another node's job, quiet for a minute.
    let mut other = e.ddl_job(TENANT.0, object).unwrap().unwrap();
    other.owner = vec![0xEE; 16];
    other.beat_ms -= 60_000;
    e.put_ddl_job(TENANT.0, &other).await.unwrap();
    assert!(other.abandoned(now_ms()));
    assert!(
        !e.beat_ddl_job(TENANT.0, object).await.unwrap(),
        "no heartbeat into another owner's job"
    );
    let mine = e.adopt_ddl_job(TENANT.0, &other).await.unwrap().unwrap();
    assert_eq!(mine.owner, crate::engine::temp::owner());
    assert!(
        e.adopt_ddl_job(TENANT.0, &other).await.unwrap().is_none(),
        "taken already"
    );
    // The older readers still see the build.
    let marks = e.online_marks(TENANT.0).unwrap();
    assert_eq!(
        (marks[0].0, marks[0].2.clone()),
        (object, vec!["uk".to_owned()])
    );
}

/// SE1660: a change of a table waits for a split building over it, gives
/// 1205 after the session's wait, and goes ahead once the split is over.
#[tokio::test]
async fn a_change_waits_for_a_split_of_its_table() {
    use sprig_engine::shards::{SplitCmd, SplitSpec, Target};
    let (e, mut f, _d) = sysbench(50).await;
    let d0 = def_of(&f);
    let object = crate::engine::object_of(&d0).unwrap();
    let unit = sprig_engine::Engine::unit_of_tenant(TENANT.0);
    let spec = SplitSpec {
        job: 7,
        tenant: TENANT.0,
        sources: vec![0],
        objects: vec![object],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    e.eng
        .propose_split(
            unit,
            &SplitCmd::Build(spec),
            sprig_engine::Durability::Local,
        )
        .unwrap()
        .wait_applied()
        .unwrap();
    assert!(e.split_running(TENANT.0, object));
    assert!(!e.split_running(TENANT.0, object + 1), "another table");
    let d1 = table::parse(d0.object, d0.version + 1, DB, &with_key(false)).unwrap();
    let a = alter::read(&format!("ALTER TABLE sbtest1 ADD KEY {NAME} (k)")).unwrap();
    let s = Session {
        wait: Duration::from_millis(300),
        ..sess()
    };
    let Err(err) = e.alter_stage(TENANT.0, &d0, &d1, &a, &s).await else {
        panic!("waits for the split, then gives up");
    };
    assert!(err.message.contains("Lock wait timeout"), "{err}");
    // The split ends (here: given up); the change goes ahead.
    e.eng
        .propose_split(
            unit,
            &SplitCmd::Abort { job: 7 },
            sprig_engine::Durability::Local,
        )
        .unwrap()
        .wait_applied()
        .unwrap();
    assert!(!e.split_running(TENANT.0, object));
    change(
        &e,
        &mut f,
        &with_key(false),
        &format!("ALTER TABLE sbtest1 ADD KEY {NAME} (k)"),
        false,
    )
    .await;
}

/// SE1661: in F1's `delete_only` a write deletes the index's entries and
/// adds none; at `write_only` (plain `IGNORED`) writes add them again.
#[tokio::test]
async fn delete_only_writes_delete_entries_and_add_none() {
    let (e, mut f, _d) = sysbench(20).await;
    let deleting = SBTEST.replace(
        "PRIMARY KEY (`id`)",
        &format!("PRIMARY KEY (`id`),\n  KEY `{NAME}` (`k`) IGNORED `sprig_state`='delete_only'"),
    );
    // A table-holding change builds the entries of the rows there are.
    change(
        &e,
        &mut f,
        &deleting,
        &format!("ALTER TABLE sbtest1 ADD KEY {NAME} (k)"),
        false,
    )
    .await;
    let d = def_of(&f);
    assert!(d.indexes.iter().any(|x| x.name == NAME && x.delete_only));
    assert_eq!(entries(&e, &d).await, expected(&e, &d).await);
    // A new row gets no entry; a deleted row's entry goes.
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(id, k, c, pad) VALUES (1001, 777, 'x', 'y')",
        &[],
    )
    .await
    .unwrap();
    run(&e, &f, "DELETE FROM sbtest1 WHERE id = 1", &[])
        .await
        .unwrap();
    let (got, want) = (entries(&e, &d).await, expected(&e, &d).await);
    assert_eq!(
        want.len(),
        got.len() + 1,
        "only the new row's entry missing"
    );
    assert!(got.is_subset(&want), "no entry without its row");
    // write_only: kept by writes again.
    change(
        &e,
        &mut f,
        &with_key(true),
        &format!("ALTER TABLE sbtest1 ALTER INDEX {NAME} IGNORED"),
        false,
    )
    .await;
    let d2 = def_of(&f);
    assert!(
        d2.indexes
            .iter()
            .any(|x| x.name == NAME && !x.delete_only && x.ignored)
    );
    let before = entries(&e, &d2).await.len();
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(id, k, c, pad) VALUES (1002, 778, 'x', 'y')",
        &[],
    )
    .await
    .unwrap();
    let (got2, want2) = (entries(&e, &d2).await, expected(&e, &d2).await);
    assert_eq!(got2.len(), before + 1, "the new row's entry written");
    assert!(got2.is_subset(&want2));
}

#[tokio::test]
async fn a_backfill_reads_one_snapshot_and_writes_under_newer_versions() {
    let (e, mut f, _d) = sysbench(400).await;
    change(
        &e,
        &mut f,
        &with_key(true),
        &format!("ALTER TABLE sbtest1 ADD INDEX {NAME} (k) IGNORED"),
        true,
    )
    .await;
    let d1 = def_of(&f);
    // The snapshot is taken here (the index is already kept by writes).
    let at = e.eng.txn_shared().visible_ts().0;
    // Changes after it: a key moved, a row deleted, a row added. Each keeps
    // the index itself; the backfill's entries for the old values go under
    // them.
    run(&e, &f, "UPDATE sbtest1 SET k = 99991 WHERE id = 3", &[])
        .await
        .unwrap();
    run(&e, &f, "DELETE FROM sbtest1 WHERE id = 4", &[])
        .await
        .unwrap();
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(k, c, pad) VALUES (99992, 'x', 'y')",
        &[],
    )
    .await
    .unwrap();
    let version = d1.version;
    let current = move || Some(version);
    let (rows, calls) = e
        .backfill_at(
            TENANT.0,
            &d1,
            NAME,
            64,
            Duration::ZERO,
            &current,
            false,
            Some(at),
        )
        .await
        .unwrap();
    // Every row of the snapshot was read (the new row wasn't there yet),
    // in one call to the table's one shard.
    assert_eq!(rows, 400);
    assert_eq!(calls, 1);
    // The entries are a fresh build's of the rows as they are now.
    assert_eq!(entries(&e, &d1).await, expected(&e, &d1).await);
    // A floor older than the versions kept: the shard reads at a newer
    // snapshot (any after write_only will do, SE1666), with the same
    // entries.
    e.eng.set_gc_watermark(sprig_engine::keys::Ts(at + 1));
    let (rows, _) = e
        .backfill_at(
            TENANT.0,
            &d1,
            NAME,
            64,
            Duration::ZERO,
            &current,
            false,
            Some(at),
        )
        .await
        .unwrap();
    assert_eq!(rows, 400);
    assert_eq!(entries(&e, &d1).await, expected(&e, &d1).await);
    // A shard's snapshot is pinned until it is done; one older than the
    // versions kept can't be pinned again (the owner starts it over).
    let bp = crate::backfill_peer::pin;
    let now = e.eng.txn_shared().visible_ts().0;
    assert_eq!(bp(&e.eng, TENANT.0, 5, 2, at, 0).unwrap(), Some(now));
    assert_eq!(bp(&e.eng, TENANT.0, 5, 2, at, now).unwrap(), Some(now));
    assert_eq!(crate::backfill_peer::pinned(TENANT.0, 5), 1);
    assert_eq!(bp(&e.eng, TENANT.0, 5, 3, 0, at).unwrap(), None);
    crate::backfill_peer::unpin(TENANT.0, 5, 2);
    assert_eq!(crate::backfill_peer::pinned(TENANT.0, 5), 0);
}

/// Splits `object` of the test tenant into shards 2 to 5 and cuts it over.
fn split_four(e: &Engine, object: u32) {
    use sprig_engine::shards::{SplitCmd, SplitSpec, Target};
    let unit = sprig_engine::Engine::unit_of_tenant(TENANT.0);
    let step = |cmd: &SplitCmd| {
        e.eng
            .propose_split(unit, cmd, sprig_engine::Durability::Local)
            .unwrap()
            .wait_applied()
            .unwrap();
    };
    step(&SplitCmd::Build(SplitSpec {
        job: 9,
        tenant: TENANT.0,
        sources: vec![0],
        objects: vec![object],
        dist: Vec::new(),
        targets: (0..4u64)
            .map(|i| Target {
                lo: i << 62,
                shard: 2 + u32::try_from(i).unwrap(),
            })
            .collect(),
    }));
    let mut after = Vec::new();
    while let Some((from, to)) = e.eng.next_split_chunk(unit, &after, 1 << 12).unwrap() {
        step(&SplitCmd::Chunk {
            job: 9,
            from,
            to: to.clone(),
        });
        after = to;
    }
    e.eng
        .propose_cutover(unit, 9, vec![1], 0, sprig_engine::Durability::Local)
        .unwrap()
        .wait_applied()
        .unwrap();
}

/// SE1666: a split table's index is built shard by shard: each source
/// shard read at a snapshot of its own, its entries placed where their own
/// keys route, the job's record following each shard. A new owner carries
/// on where the shards stood; a shard whose snapshot is gone starts over.
#[tokio::test]
async fn a_split_tables_backfill_runs_shard_by_shard_and_resumes() {
    use crate::engine::ddljob::JobState;
    let (e, mut f, _d) = sysbench(300).await;
    let object = crate::engine::object_of(&def_of(&f)).unwrap();
    split_four(&e, object);
    assert_eq!(
        e.eng.object_map(TENANT.0, object).map(|m| m.shards()),
        Some(vec![2, 3, 4, 5])
    );
    change(
        &e,
        &mut f,
        &with_key(true),
        &format!("ALTER TABLE sbtest1 ADD INDEX {NAME} (k) IGNORED"),
        true,
    )
    .await;
    e.mark_online(TENANT.0, object, &[NAME], false)
        .await
        .unwrap();
    let d1 = def_of(&f);
    let version = d1.version;
    let current = move || Some(version);
    let (rows, calls) = e
        .backfill(TENANT.0, &d1, NAME, 16, Duration::ZERO, &current, false)
        .await
        .unwrap();
    assert_eq!(rows, 300);
    assert_eq!(calls, 4, "one call per shard");
    let (got, want) = (entries(&e, &d1).await, expected(&e, &d1).await);
    assert_eq!(got.len(), 300);
    assert_eq!(got, want);
    let job = e.ddl_job(TENANT.0, object).unwrap().unwrap();
    assert_eq!(job.state, JobState::Backfill);
    assert_eq!(job.backfilling.as_deref(), Some(NAME));
    assert_eq!(
        job.shards.keys().copied().collect::<Vec<_>>(),
        vec![2, 3, 4, 5]
    );
    assert!(job.shards.values().all(|p| p.done && p.at > 0));
    assert_eq!(job.shards.values().map(|p| p.rows).sum::<u64>(), 300);
    assert_eq!(crate::backfill_peer::pinned(TENANT.0, job.job), 0);
    // A new owner: done shards are skipped.
    let (rows, calls) = e
        .backfill(TENANT.0, &d1, NAME, 16, Duration::ZERO, &current, false)
        .await
        .unwrap();
    assert_eq!((rows, calls), (300, 0));
    // Shard 3 was mid-way at a snapshot no longer kept: it starts over.
    let n3 = job.shards[&3].rows;
    e.update_ddl_job(TENANT.0, object, |j| {
        let p = j.shards.get_mut(&3).unwrap();
        p.done = false;
        p.at = 1;
        p.rows = 1;
        p.resume = b"not a row".to_vec();
    })
    .await
    .unwrap();
    e.eng.set_gc_watermark(e.eng.txn_shared().visible_ts());
    let (rows, calls) = e
        .backfill(TENANT.0, &d1, NAME, 16, Duration::ZERO, &current, false)
        .await
        .unwrap();
    assert_eq!(calls, 2, "the refused call, then the shard again");
    assert_eq!(rows, 300, "shard 3's {n3} rows read again, not added to");
    assert_eq!(entries(&e, &d1).await, expected(&e, &d1).await);
}
