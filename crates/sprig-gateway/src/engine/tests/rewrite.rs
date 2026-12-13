//! A rewriting column change built online as the table's next row
//! generation (N2 M16 step 5b, SE1665): prepared, kept by writes in
//! `delete_only` and `write_only`, backfilled from a snapshot, switched to;
//! a value a writer can't convert fails the change, not the write.

use std::collections::BTreeSet;
use std::sync::Mutex;

use super::*;
use crate::engine::assign::Env;
use crate::engine::ddl::{GEN_STATE, REWRITE, Rewrite, Session};
use crate::engine::ddljob::DdlJob;
use crate::engine::table::GenState;
use crate::engine::{alter, keys, nextgen};

const WITH_K: &str = "CREATE TABLE `sbtest1` (\n  `id` int(11) NOT NULL AUTO_INCREMENT,\n  `k` int(11) NOT NULL DEFAULT 0,\n  `c` char(120) NOT NULL DEFAULT '',\n  `pad` char(60) NOT NULL DEFAULT '',\n  PRIMARY KEY (`id`),\n  KEY `k_1` (`k`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

fn sess() -> Session {
    Session {
        env: Env::STRICT,
        wait: Duration::from_secs(5),
        db: "sbtest".into(),
        conn: 1,
        account: ("root".into(), "%".into()),
    }
}

fn def_of(f: &Fake) -> Arc<table::TableDef> {
    f.tables["sbtest1"].as_ref().as_ref().unwrap().clone()
}

/// `WITH_K` with `pad` as `ty`.
fn padded(ty: &str) -> String {
    WITH_K.replace("`pad` char(60)", &format!("`pad` {ty}"))
}

/// `text` with the next generation's state on its primary key.
fn in_state(text: &str, state: GenState) -> String {
    text.replace(
        "PRIMARY KEY (`id`)",
        &format!("PRIMARY KEY (`id`) `sprig_state`='{}'", state.name()),
    )
}

/// Runs a change from `f`'s table to `text` through the engine's three
/// steps, as `sql`, in rewrite mode `rw` (when given) and state `state`
/// (when given). Gives the staged change's rows, or its error.
#[allow(clippy::option_option)] // no state step, or a step to a state or to none
async fn change(
    e: &Engine,
    f: &mut Fake,
    text: &str,
    sql: &str,
    rw: Option<&Arc<Mutex<Rewrite>>>,
    state: Option<Option<GenState>>,
) -> sprig_common::Result<Option<u64>> {
    change_as(e, f, text, sql, rw, state, &sess()).await
}

/// [`change`] in session `s`.
#[allow(clippy::option_option)] // as change's
async fn change_as(
    e: &Engine,
    f: &mut Fake,
    text: &str,
    sql: &str,
    rw: Option<&Arc<Mutex<Rewrite>>>,
    state: Option<Option<GenState>>,
    s: &Session,
) -> sprig_common::Result<Option<u64>> {
    let d0 = def_of(f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, text).unwrap();
    let a = alter::read(sql).unwrap();
    let run = e.alter_stage(TENANT.0, &d0, &d1, &a, s);
    let staged = match (rw, state) {
        (Some(rw), _) => REWRITE.scope(Arc::clone(rw), run).await,
        (None, Some(st)) => GEN_STATE.scope(st, run).await,
        (None, None) => run.await,
    }?;
    let rows = staged.rows;
    e.alter_apply(staged, &d1).await?;
    f.tables.insert("sbtest1".into(), Arc::new(Ok(d1)));
    Ok(rows)
}

/// Every key under `prefix`.
fn keys_under(e: &Engine, prefix: &[u8]) -> BTreeSet<Vec<u8>> {
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let got = tx
        .scan(prefix, &keys::prefix_end(prefix), false, 1_000_000)
        .unwrap();
    got.into_iter().map(|(k, _)| k.to_vec()).collect()
}

/// The table's rows as text, in key order.
async fn rows_now(e: &Engine, f: &Fake) -> Vec<Vec<Datum>> {
    run(e, f, "SELECT id, k, c, pad FROM sbtest1 ORDER BY id", &[])
        .await
        .unwrap()
        .rows
}

/// Prepares the rewrite to `text` (`sql`) and publishes `delete_only` then
/// `write_only`, with the table's job record.
async fn prepare(e: &Engine, f: &mut Fake, text: &str, sql: &str) {
    prepare_as(e, f, text, sql, &sess()).await;
}

/// [`prepare`], the statement run in session `s`.
async fn prepare_as(e: &Engine, f: &mut Fake, text: &str, sql: &str, s: &Session) {
    let object = u32::try_from(def_of(f).object.0).unwrap();
    assert!(
        e.put_new_ddl_job(TENANT.0, &DdlJob::rewrite(object))
            .await
            .unwrap()
    );
    let rw = Arc::new(Mutex::new(Rewrite {
        text: Some(text.to_owned()),
        ..Rewrite::default()
    }));
    let before = def_of(f);
    let r = change_as(e, f, text, sql, Some(&rw), None, s).await;
    assert!(r.is_err(), "a prepared rewrite publishes nothing");
    assert!(rw.lock().unwrap().prepared, "{r:?}");
    // Nothing published: the session's definition stays.
    f.tables.insert("sbtest1".into(), Arc::new(Ok(before)));
    for st in [GenState::DeleteOnly, GenState::WriteOnly] {
        let now = in_state(WITH_K, st);
        change(
            e,
            f,
            &now,
            "ALTER TABLE sbtest1 LOCK=NONE",
            None,
            Some(Some(st)),
        )
        .await
        .unwrap();
        assert_eq!(def_of(f).next_gen, Some(st));
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // the change's steps, checked in turn
async fn a_rewrite_builds_the_next_generation_while_writes_go_on() {
    let (e, mut f, _d) = sysbench(300).await;
    change(
        &e,
        &mut f,
        WITH_K,
        "ALTER TABLE sbtest1 ADD INDEX k_1 (k)",
        None,
        None,
    )
    .await
    .unwrap();
    let target = padded("char(40) NOT NULL DEFAULT ''");
    let sql = "ALTER TABLE sbtest1 MODIFY pad char(40) NOT NULL DEFAULT ''";
    // Another change of the table waits while a generation is built.
    prepare(&e, &mut f, &target, sql).await;
    let dw = def_of(&f);
    let (old_rows, next_rows) = {
        let sp = e.space(TENANT.0, &dw).await.unwrap();
        let g = sp
            .layout
            .next
            .clone()
            .expect("writes keep the next generation");
        assert_eq!(g.state, GenState::WriteOnly);
        // Let go: the switch waits for the table's users.
        (sp.rows(), g.sp1.rows())
    };
    // Writes keep it: a changed row, a deleted row, a new row.
    run(
        &e,
        &f,
        "UPDATE sbtest1 SET pad = 'moved', k = 7 WHERE id = 6",
        &[],
    )
    .await
    .unwrap();
    run(&e, &f, "DELETE FROM sbtest1 WHERE id = 7", &[])
        .await
        .unwrap();
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(k, c, pad) VALUES (99992, 'x', 'new')",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(keys_under(&e, &next_rows).len(), 2, "the two written rows");
    // Another change waits for the build (1205 after its wait).
    let other = change(
        &e,
        &mut f,
        &in_state(WITH_K, GenState::WriteOnly).replace(",\n  KEY `k_1` (`k`)", ""),
        "ALTER TABLE sbtest1 DROP INDEX k_1",
        None,
        None,
    )
    .await;
    assert_eq!(code(other.map(|_| Outcome::default())), 1205);
    // The backfill writes the rest from a snapshot.
    let version = dw.version;
    let current = move || Some(version);
    let (rows, _) = e
        .backfill_at(
            TENANT.0,
            &dw,
            nextgen::ROWS,
            64,
            Duration::ZERO,
            &current,
            false,
            None,
        )
        .await
        .unwrap();
    assert_eq!(rows, 300);
    e.verify_next(TENANT.0, &dw, 64).await.unwrap();
    assert_eq!(keys_under(&e, &next_rows).len(), 300);
    let before = rows_now(&e, &f).await;
    // The switch: the statement again, the built generation becomes the
    // table's.
    let rw = Arc::new(Mutex::new(Rewrite {
        switch: true,
        rows,
        ..Rewrite::default()
    }));
    let reported = change(&e, &mut f, &target, sql, Some(&rw), None)
        .await
        .unwrap();
    assert!(matches!(reported, Some(300) | None), "{reported:?}");
    let d1 = def_of(&f);
    assert_eq!(d1.next_gen, None);
    let sp1 = e.space(TENANT.0, &d1).await.unwrap();
    assert_eq!(sp1.rows(), next_rows, "the table reads its next generation");
    assert!(sp1.layout.next.is_none());
    assert_eq!(rows_now(&e, &f).await, before);
    // The index is a fresh build's of the rows.
    let ix = d1.indexes.iter().position(|x| x.name == "k_1").unwrap();
    let mut want = BTreeSet::new();
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    for (k, v) in tx
        .scan(&next_rows, &keys::prefix_end(&next_rows), false, 1_000_000)
        .unwrap()
    {
        let row = crate::engine::row::decode(&d1, &sp1, &k, &v).unwrap();
        want.insert(keys::index_entry(&sp1, &d1, ix, &row).unwrap().0);
    }
    drop(tx);
    assert_eq!(keys_under(&e, &sp1.index(&d1, ix)), want);
    // The old generation is left to a paced pass after the switch (the
    // statement doesn't delete it), which deletes it.
    assert!(!keys_under(&e, &old_rows).is_empty());
    let object = u32::try_from(d1.object.0).unwrap();
    e.collect_deferred(TENANT.0, object, Duration::ZERO)
        .await
        .unwrap();
    assert!(keys_under(&e, &old_rows).is_empty());
    // A write after the switch goes to the table's one generation.
    run(&e, &f, "UPDATE sbtest1 SET pad = 'after' WHERE id = 8", &[])
        .await
        .unwrap();
    let o = run(&e, &f, "SELECT pad FROM sbtest1 WHERE id = 8", &[])
        .await
        .unwrap();
    assert_eq!(o.rows, vec![vec![s("after")]]);
}

#[tokio::test]
async fn a_value_a_writer_cant_convert_fails_the_rewrite_not_the_write() {
    let (e, mut f, _d) = sysbench(120).await;
    change(
        &e,
        &mut f,
        WITH_K,
        "ALTER TABLE sbtest1 ADD INDEX k_1 (k)",
        None,
        None,
    )
    .await
    .unwrap();
    let target = padded("char(8) NOT NULL DEFAULT ''");
    let sql = "ALTER TABLE sbtest1 MODIFY pad char(8) NOT NULL DEFAULT ''";
    prepare(&e, &mut f, &target, sql).await;
    let dw = def_of(&f);
    let object = u32::try_from(dw.object.0).unwrap();
    let next_rows = e
        .space(TENANT.0, &dw)
        .await
        .unwrap()
        .layout
        .next
        .clone()
        .unwrap()
        .sp1
        .rows();
    // The write itself goes on.
    run(
        &e,
        &f,
        "UPDATE sbtest1 SET pad = 'much too long for eight' WHERE id = 3",
        &[],
    )
    .await
    .unwrap();
    let job = e.ddl_job(TENANT.0, object).unwrap().unwrap();
    assert!(job.failed.is_some(), "{job:?}");
    // The backfill reads the row too (it fails on it), and the check after
    // it answers the writer's failure.
    let version = dw.version;
    let current = move || Some(version);
    let read = e
        .backfill_at(
            TENANT.0,
            &dw,
            nextgen::ROWS,
            64,
            Duration::ZERO,
            &current,
            false,
            None,
        )
        .await;
    assert_eq!(read.map(|_| ()).unwrap_err().protocol().mysql_errno, 1265);
    let err = e.verify_next(TENANT.0, &dw, 64).await.unwrap_err();
    assert_eq!(err.protocol().mysql_errno, job.failed.as_ref().unwrap().0);
    // The switch refuses too.
    let rw = Arc::new(Mutex::new(Rewrite {
        switch: true,
        ..Rewrite::default()
    }));
    assert!(
        change(&e, &mut f, &target, sql, Some(&rw), None)
            .await
            .is_err()
    );
    // Rolled back: the state goes, then the generation's keys.
    for st in [Some(GenState::DeleteOnly), None] {
        let now = match st {
            Some(s) => in_state(WITH_K, s),
            None => WITH_K.to_owned(),
        };
        change(
            &e,
            &mut f,
            &now,
            "ALTER TABLE sbtest1 LOCK=NONE",
            None,
            Some(st),
        )
        .await
        .unwrap();
    }
    e.discard_building(TENANT.0, object).await.unwrap();
    assert!(keys_under(&e, &next_rows).is_empty());
    e.end_ddl_job(TENANT.0, object, "rolled_back")
        .await
        .unwrap();
    let o = run(&e, &f, "SELECT pad FROM sbtest1 WHERE id = 3", &[])
        .await
        .unwrap();
    assert_eq!(o.rows, vec![vec![s("much too long for eight")]]);
    // The table changes as usual again.
    change(
        &e,
        &mut f,
        &WITH_K.replace(",\n  KEY `k_1` (`k`)", ""),
        "ALTER TABLE sbtest1 DROP INDEX k_1",
        None,
        None,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_row_the_backfill_cant_convert_fails_the_rewrite() {
    let (e, mut f, _d) = sysbench(50).await;
    change(
        &e,
        &mut f,
        WITH_K,
        "ALTER TABLE sbtest1 ADD INDEX k_1 (k)",
        None,
        None,
    )
    .await
    .unwrap();
    // 'pad-10' and longer don't fit in five characters.
    let target = padded("char(5) NOT NULL DEFAULT ''");
    let sql = "ALTER TABLE sbtest1 MODIFY pad char(5) NOT NULL DEFAULT ''";
    prepare(&e, &mut f, &target, sql).await;
    let dw = def_of(&f);
    let version = dw.version;
    let current = move || Some(version);
    let err = e
        .backfill_at(
            TENANT.0,
            &dw,
            nextgen::ROWS,
            64,
            Duration::ZERO,
            &current,
            false,
            None,
        )
        .await
        .unwrap_err();
    // As the copy answered it: the row's number in the table.
    assert!(
        err.message.contains("at row 10"),
        "{} {}",
        err.protocol().mysql_errno,
        err.message
    );
}

/// SE2002: a node a version behind the switch holds `backfilled`. Its
/// statements see the switch at their read view and get 1412, and its
/// writes find a row the new definition changed, or wrote, and get 1412,
/// instead of reading the old generation or overwriting the new one.
#[tokio::test]
#[allow(clippy::too_many_lines)] // the states, the switch, then each check
async fn a_statement_a_version_behind_the_switch_is_refused() {
    let (e, mut f, _d) = sysbench(40).await;
    change(
        &e,
        &mut f,
        WITH_K,
        "ALTER TABLE sbtest1 ADD INDEX k_1 (k)",
        None,
        None,
    )
    .await
    .unwrap();
    let target = padded("char(40) NOT NULL DEFAULT ''");
    let sql = "ALTER TABLE sbtest1 MODIFY pad char(40) NOT NULL DEFAULT ''";
    prepare(&e, &mut f, &target, sql).await;
    let dw = def_of(&f);
    let version = dw.version;
    let current = move || Some(version);
    let (rows, _) = e
        .backfill_at(
            TENANT.0,
            &dw,
            nextgen::ROWS,
            16,
            Duration::ZERO,
            &current,
            false,
            None,
        )
        .await
        .unwrap();
    e.verify_next(TENANT.0, &dw, 16).await.unwrap();
    change(
        &e,
        &mut f,
        &in_state(WITH_K, GenState::Backfilled),
        "ALTER TABLE sbtest1 LOCK=NONE",
        None,
        Some(Some(GenState::Backfilled)),
    )
    .await
    .unwrap();
    let d0 = def_of(&f);
    assert_eq!(d0.next_gen, Some(GenState::Backfilled));
    // Writes at `backfilled` keep both generations, as in `write_only`.
    run(&e, &f, "UPDATE sbtest1 SET pad = 'kept' WHERE id = 4", &[])
        .await
        .unwrap();
    run(&e, &f, "DELETE FROM sbtest1 WHERE id = 5", &[])
        .await
        .unwrap();
    // What the node behind keeps: the definition's next generation, and
    // rows as it read them from the old one.
    let (g, old) = {
        let sp = e.space(TENANT.0, &d0).await.unwrap();
        let g = sp.layout.next.clone().unwrap();
        assert_eq!(g.state, GenState::Backfilled);
        let p = sp.rows();
        let mut tx = e.begin(TxnOptions::default()).unwrap();
        let mut old = std::collections::BTreeMap::new();
        for (k, v) in tx.scan(&p, &keys::prefix_end(&p), false, 1_000).unwrap() {
            let r = crate::engine::row::decode(&d0, &sp, &k, &v).unwrap();
            old.insert(rows_now_id(&r), r);
        }
        let mut tx2 = e.begin(TxnOptions::default()).unwrap();
        g.fence(&mut tx2).unwrap();
        tx2.rollback();
        tx.rollback();
        (g, old)
    };
    // Before the switch a write's copy is its row's conversion.
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    g.removed(&mut tx, &d0, &old[&4]).await.unwrap();
    tx.rollback();
    // The switch.
    let rw = Arc::new(Mutex::new(Rewrite {
        switch: true,
        rows,
        ..Rewrite::default()
    }));
    change(&e, &mut f, &target, sql, Some(&rw), None)
        .await
        .unwrap();
    assert_eq!(def_of(&f).next_gen, None);
    // Writes under the new definition.
    run(&e, &f, "UPDATE sbtest1 SET pad = 'new' WHERE id = 9", &[])
        .await
        .unwrap();
    run(
        &e,
        &f,
        "INSERT INTO sbtest1(id, k, c, pad) VALUES (5, 1, 'c', 'again')",
        &[],
    )
    .await
    .unwrap();
    // A statement at `backfilled` sees the switch at its view: 1412.
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let err = g.fence(&mut tx).unwrap_err();
    assert_eq!(err.protocol().mysql_errno, 1412);
    tx.rollback();
    // A write that read row 9 from the old generation finds its copy
    // changed; one inserting row 5 again finds the new definition's row.
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let err = g.removed(&mut tx, &d0, &old[&9]).await.unwrap_err();
    assert_eq!(err.protocol().mysql_errno, 1412);
    tx.rollback();
    let mut five = old[&6].clone();
    five[0] = Datum::Int(5);
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    let err = g.written(&mut tx, &d0, &five).await.unwrap_err();
    assert_eq!(err.protocol().mysql_errno, 1412);
    tx.rollback();
    // A row nobody changed after the switch still is its conversion.
    let mut tx = e.begin(TxnOptions::default()).unwrap();
    g.removed(&mut tx, &d0, &old[&10]).await.unwrap();
    tx.rollback();
    let o = run(
        &e,
        &f,
        "SELECT pad FROM sbtest1 WHERE id IN (4, 5, 9) ORDER BY id",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        o.rows,
        vec![vec![s("kept")], vec![s("again")], vec![s("new")]]
    );
}

/// A sysbench row's id.
fn rows_now_id(r: &[Datum]) -> i64 {
    match &r[0] {
        Datum::Int(n) => *n,
        d => panic!("id {d:?}"),
    }
}

#[test]
fn the_state_reads_from_the_primary_key_of_stored_text_only() {
    let d = table::parse(ObjectId(10), 3, DB, &in_state(WITH_K, GenState::WriteOnly)).unwrap();
    assert_eq!(d.next_gen, Some(GenState::WriteOnly));
    let d = table::parse(ObjectId(10), 3, DB, &in_state(WITH_K, GenState::Backfilled)).unwrap();
    assert_eq!(d.next_gen, Some(GenState::Backfilled));
    let d = table::parse(ObjectId(10), 3, DB, WITH_K).unwrap();
    assert_eq!(d.next_gen, None);
    // Users never see it.
    let def = crate::engine::define::parse_stored(&in_state(WITH_K, GenState::DeleteOnly)).unwrap();
    let shown = crate::engine::define::render(&crate::engine::show::visible(def, false));
    assert!(!shown.contains("sprig_state"), "{shown}");
    assert!(shown.contains("PRIMARY KEY (`id`),"), "{shown}");
}

/// SE2058: outside strict mode a narrowing is built online too. The
/// backfill counts the warnings its conversions raise and lists the first
/// 64 in key order; the switch reports them; a writer's conversion meanwhile
/// raises nothing that counts and fails nothing.
#[tokio::test]
async fn a_non_strict_rewrite_counts_its_warnings_and_reports_them_at_the_switch() {
    let (e, mut f, _d) = sysbench(120).await;
    let mut lax = sess();
    lax.env.strict = false;
    // `pad-1` .. `pad-9` fit five characters; `pad-10` and on are cut.
    let target = padded("char(5) NOT NULL DEFAULT ''");
    let sql = "ALTER TABLE sbtest1 MODIFY pad char(5) NOT NULL DEFAULT ''";
    prepare_as(&e, &mut f, &target, sql, &lax).await;
    let dw = def_of(&f);
    let object = u32::try_from(dw.object.0).unwrap();
    let version = dw.version;
    let current = move || Some(version);
    let b = e
        .backfill_noting(
            TENANT.0,
            &dw,
            nextgen::ROWS,
            16,
            Duration::ZERO,
            &current,
            false,
            None,
        )
        .await
        .unwrap();
    assert_eq!(b.rows, 120);
    assert_eq!(b.conds.len(), 64);
    assert_eq!(b.more, 111 - 64, "every cut row counts");
    for (i, c) in b.conds.iter().enumerate() {
        assert_eq!(
            (c.level, c.code),
            (crate::engine::assign::Level::Warning, 1265)
        );
        assert_eq!(
            c.message,
            format!("Data truncated for column 'pad' at row {}", i + 10),
            "in key order"
        );
    }
    // A writer's value that doesn't fit: cut, the write goes on, and the
    // change neither fails nor counts it.
    run(
        &e,
        &f,
        "UPDATE sbtest1 SET pad = 'muchtoolong' WHERE id = 3",
        &[],
    )
    .await
    .unwrap();
    assert!(
        e.ddl_job(TENANT.0, object)
            .unwrap()
            .unwrap()
            .failed
            .is_none()
    );
    e.verify_next(TENANT.0, &dw, 64).await.unwrap();
    // The switch reports what the backfill counted.
    let d0 = def_of(&f);
    let d1 = table::parse(d0.object, d0.version + 1, DB, &target).unwrap();
    let a = alter::read(sql).unwrap();
    let rw = Arc::new(Mutex::new(Rewrite {
        switch: true,
        rows: b.rows,
        conds: b.conds.clone(),
        more: b.more,
        ..Rewrite::default()
    }));
    let staged = REWRITE
        .scope(Arc::clone(&rw), e.alter_stage(TENANT.0, &d0, &d1, &a, &lax))
        .await
        .unwrap();
    assert_eq!(staged.conds, b.conds);
    assert_eq!(staged.more, b.more);
    e.alter_apply(staged, &d1).await.unwrap();
    f.tables.insert("sbtest1".into(), Arc::new(Ok(d1)));
    let o = run(
        &e,
        &f,
        "SELECT pad FROM sbtest1 WHERE id IN (3, 9, 10, 120) ORDER BY id",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        o.rows,
        vec![
            vec![s("mucht")],
            vec![s("pad-9")],
            vec![s("pad-1")],
            vec![s("pad-1")]
        ]
    );
}
