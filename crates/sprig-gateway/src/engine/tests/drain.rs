//! Older table definitions drained before a gateway acknowledges a newer
//! one, and refused at commit past the drain (SE2535).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use sprig_engine::txn::TxnOptions as O;

use super::super::defdrain;
use super::*;

/// `sbtest1` at catalog version 2 (the same columns and indexes): what
/// the gateway loads once a change of the table is published.
fn newer() -> Fake {
    let mut f = Fake::new();
    f.tables.insert(
        "sbtest1".into(),
        Arc::new(table::parse(ObjectId(10), 2, DB, SBTEST)),
    );
    f
}

fn v2() -> HashMap<u32, u64> {
    HashMap::from([(10, 2)])
}

fn errno(r: sprig_common::Result<()>) -> u16 {
    r.err().map_or(0, |e| e.protocol().mysql_errno)
}

async fn k_of(e: &Engine, f: &Fake, id: i64) -> String {
    let o = run(e, f, &format!("SELECT k FROM sbtest1 WHERE id = {id}"), &[])
        .await
        .unwrap();
    format!("{:?}", o.rows)
}

/// (1) A transaction that wrote under the older definition and commits
/// within the drain's bound: the drain waits for it, the commit goes
/// through. Later writes under the older definition fail with 1412 (2).
#[tokio::test]
async fn the_drain_waits_for_a_transaction_on_the_older_definition() {
    let (e, f, _d) = sysbench(3).await;
    let f2 = newer();
    let mut tx = e.begin_session(O::default()).unwrap();
    let p = bind(&f, "UPDATE sbtest1 SET k = 11 WHERE id = 1")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &p, &[], false, &mut tx).await.unwrap();
    // A statement on the newer definition works its keyspace out: the
    // older entry, with the transaction on it, is retired, not forgotten.
    run(&e, &f2, "SELECT k FROM sbtest1 WHERE id = 2", &[])
        .await
        .unwrap();
    let newest = v2();
    let started = Instant::now();
    let (left, committed) = tokio::join!(
        defdrain::settle_on(&e, TENANT.0, &newest, Some(Duration::from_secs(10))),
        async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            tx.finish().await
        }
    );
    committed.unwrap();
    assert_eq!(left, 0, "nobody on the older definition once it is done");
    assert!(
        started.elapsed() >= Duration::from_millis(150),
        "the drain waited for the transaction"
    );
    assert!(k_of(&e, &f2, 1).await.contains("11"));
    // Noted: a write under the older definition can't commit (1412),
    // in a session's transaction or on its own; reads may.
    let mut tx = e.begin_session(O::default()).unwrap();
    let p = bind(&f, "UPDATE sbtest1 SET k = 12 WHERE id = 1")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &p, &[], false, &mut tx).await.unwrap();
    assert_eq!(errno(tx.finish().await), 1412);
    let r = run(&e, &f, "UPDATE sbtest1 SET k = 13 WHERE id = 1", &[]).await;
    assert_eq!(code(r), 1412);
    let mut tx = e.begin_session(O::default()).unwrap();
    let q = bind(&f, "SELECT k FROM sbtest1 WHERE id = 1")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &q, &[], false, &mut tx).await.unwrap();
    tx.finish().await.unwrap();
    assert!(k_of(&e, &f2, 1).await.contains("11"));
    // The newer definition writes.
    run(&e, &f2, "UPDATE sbtest1 SET k = 14 WHERE id = 1", &[])
        .await
        .unwrap();
    assert!(k_of(&e, &f2, 1).await.contains("14"));
}

/// (1) past its bound: the drain gives up on the transaction, which then
/// ends with 1412 at COMMIT; its write never shows.
#[tokio::test]
async fn past_the_drain_an_older_definition_transaction_ends_with_1412() {
    let (e, f, _d) = sysbench(3).await;
    let mut tx = e.begin_session(O::default()).unwrap();
    let p = bind(&f, "UPDATE sbtest1 SET k = 11 WHERE id = 1")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &p, &[], false, &mut tx).await.unwrap();
    let started = Instant::now();
    let left = defdrain::settle_on(&e, TENANT.0, &v2(), Some(Duration::from_millis(200))).await;
    assert_eq!(left, 1, "the transaction outlived the drain");
    assert!(started.elapsed() >= Duration::from_millis(200));
    // The change's next step doesn't wait for it again: its commit fails.
    let started = Instant::now();
    let v3 = HashMap::from([(10, 3)]);
    let left = defdrain::settle_on(&e, TENANT.0, &v3, Some(Duration::from_secs(5))).await;
    assert_eq!(left, 0);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(errno(tx.finish().await), 1412);
    assert!(k_of(&e, &newer(), 1).await.contains("10"));
}

/// (2) The commit check on its own (no drain): a transaction that wrote
/// under an older definition than the one noted gets 1412 at COMMIT.
#[tokio::test]
async fn a_commit_under_an_older_definition_than_noted_gets_1412() {
    let (e, f, _d) = sysbench(3).await;
    let mut tx = e.begin_session(O::default()).unwrap();
    let p = bind(&f, "DELETE FROM sbtest1 WHERE id = 2")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &p, &[], false, &mut tx).await.unwrap();
    defdrain::settle_on(&e, TENANT.0, &v2(), None).await;
    assert_eq!(errno(tx.finish().await), 1412);
    assert!(k_of(&e, &newer(), 2).await.contains("20"));
    // Another table's definition is not this one's.
    let mut tx = e.begin_session(O::default()).unwrap();
    let p = bind(&f, "INSERT INTO named (name, k) VALUES ('x', 1)")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &p, &[], false, &mut tx).await.unwrap();
    tx.finish().await.unwrap();
}

/// The definition of `sbtest1` at catalog version 1 (`Fake::new`).
fn d1(f: &Fake) -> Arc<table::TableDef> {
    match &**f.tables.get("sbtest1").unwrap() {
        Ok(d) => Arc::clone(d),
        Err(e) => unreachable!("sbtest1 parses: {e:?}"),
    }
}

/// review19 M1 (SE2630): a commit that passed its check before this
/// gateway first noted the tenant (no entry for it yet) holds the first
/// note until it is done, as any other checked commit does.
#[tokio::test]
async fn a_commit_checked_before_the_first_note_holds_it() {
    let (e, _f, _d) = sysbench(3).await;
    // As a commit of a write to sbtest1 (object 10) under version 1: its
    // check passed; what it returned is kept until it is durable.
    let passed = defdrain::check(e.addr(), [(TENANT.0, 10, 1)]).unwrap();
    let (noted_after, ()) = tokio::join!(
        async {
            let started = Instant::now();
            defdrain::settle_on(&e, TENANT.0, &v2(), None).await;
            started.elapsed()
        },
        async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop(passed);
        }
    );
    assert!(
        noted_after >= Duration::from_millis(290),
        "the first note returned after {noted_after:?}, while a commit that passed its check was still in flight"
    );
}

/// review19 L1 (SE2633): an engine transaction a MongoDB transaction lent
/// to SQL statements, which wrote a table under catalog version 1, can't
/// commit on the MongoDB side once the gateway noted version 2.
#[tokio::test]
async fn a_mongodb_transactions_sql_write_is_checked_at_its_commit() {
    let (e, f, _d) = sysbench(3).await;
    let t = e.eng.begin(O::default()).unwrap();
    let mut tx = super::super::store::Tx::lent(&e, t);
    let p = bind(&f, "UPDATE sbtest1 SET k = 11 WHERE id = 1")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &p, &[], false, &mut tx).await.unwrap();
    let dt = lent_back(tx);
    // Given back, its tables still count as used: the drain waits for it.
    let left = defdrain::settle_on(&e, TENANT.0, &v2(), Some(Duration::from_millis(100))).await;
    assert_eq!(left, 1, "the MongoDB transaction counts as a user");
    let r = dt.commit().await;
    assert!(
        r.is_err(),
        "a write under the older definition committed from the MongoDB side"
    );
    assert!(k_of(&e, &newer(), 1).await.contains("10"));
}

/// review19 L2 (SE2634): a change whose own keyspace's cache entry a newer
/// definition retired counts itself once: it waits for the entry's other
/// users only.
#[tokio::test]
async fn quiesce_counts_its_caller_once_when_its_entry_was_retired() {
    let (e, f, _d) = sysbench(3).await;
    // Another user of version 1: a transaction that wrote.
    let mut tx = e.begin_session(O::default()).unwrap();
    let p = bind(&f, "UPDATE sbtest1 SET k = 11 WHERE id = 1")
        .unwrap()
        .unwrap();
    e.run_in(TENANT.0, &p, &[], false, &mut tx).await.unwrap();
    // The change's own keyspace of version 1, then a statement on version 2
    // retires the entry both use.
    let sp0 = e.space(TENANT.0, &d1(&f)).await.unwrap();
    run(&e, &newer(), "SELECT k FROM sbtest1 WHERE id = 2", &[])
        .await
        .unwrap();
    let r = e.quiesce_for_test(&sp0, Duration::from_millis(300)).await;
    assert_eq!(
        r.err().map(|e| e.protocol().mysql_errno),
        Some(1205),
        "the other user counts"
    );
    tx.rollback();
    let started = Instant::now();
    let r = e.quiesce_for_test(&sp0, Duration::from_millis(300)).await;
    assert!(
        r.is_ok() && started.elapsed() < Duration::from_millis(200),
        "alone, the change waited {:?} and got {:?}",
        started.elapsed(),
        r.err().map(|e| e.protocol().mysql_errno)
    );
}

/// The lent transaction back on the MongoDB side, as `mongo::tables`
/// takes it back.
fn lent_back(tx: super::super::store::Tx) -> sprig_doc::docstore::DocTxn {
    let (t, check) = tx.into_lent();
    let mut dt = sprig_doc::docstore::DocTxn::adopt(t, false);
    if let Some(c) = check {
        dt.add_commit_check(c);
    }
    dt
}
