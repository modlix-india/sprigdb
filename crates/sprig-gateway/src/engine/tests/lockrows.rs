//! Locking `SELECT`s on the one-table path (`FOR UPDATE`, `FOR SHARE`,
//! SERIALIZABLE reads) read their rows a store batch at a time and keep only
//! the answer's columns, charged to the memory governor (SE1235): the same
//! rows and the same locks as before, and a large one is refused with 39003
//! instead of growing past the governor.

use super::*;
use sprig_engine::txn::{Isolation, Wait};

const LR: &str = "CREATE TABLE `lr` (\n  `id` int(11) NOT NULL,\n  `k` int(11) NOT NULL,\n  `s` varchar(20) NOT NULL,\n  `v` varchar(2000) NOT NULL,\n  PRIMARY KEY (`id`),\n  KEY `k` (`k`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

fn fake() -> Fake {
    let mut f = Fake::new();
    let t = table::parse(ObjectId(60), 1, DB, LR);
    assert!(t.is_ok(), "{t:?}");
    f.tables.insert("lr".into(), Arc::new(t));
    f
}

/// `lr` with ids 1..=n: `k` = id * 10, `s` = 's-<id>', `v` = `width` x 'v'.
async fn fill(e: &Engine, f: &Fake, n: i64, width: usize) {
    let v = "v".repeat(width);
    let rows: Vec<String> = (1..=n)
        .map(|i| format!("({i}, {}, 's-{i}', '{v}')", i * 10))
        .collect();
    for chunk in rows.chunks(2_000) {
        let sql = format!("INSERT INTO lr VALUES {}", chunk.join(","));
        run(e, f, &sql, &[]).await.unwrap();
    }
}

/// `sql` as a locking read (`exclusive`: `FOR UPDATE`, else `FOR SHARE`).
fn locking(f: &Fake, sql: &str, exclusive: bool, wait: Wait) -> Plan {
    let mut p = bind(f, sql).unwrap().unwrap();
    p.lock = Some(plan::RowLock { exclusive, wait });
    p
}

/// Runs `p` in `s`'s open transaction.
async fn run_locked(s: &mut Sess, e: &Engine, p: &Plan) -> sprig_common::Result<Outcome> {
    let r = e
        .run_in(TENANT.0, p, &[], false, s.txn.statement().unwrap())
        .await;
    s.txn.statement_done();
    r
}

fn ids(rows: &[Vec<Datum>]) -> Vec<i64> {
    rows.iter()
        .map(|r| match r[0] {
            Datum::Int(v) => v,
            _ => panic!("an id first"),
        })
        .collect()
}

/// The ids of `lr` another transaction can't lock now: every id up to `n`
/// but those a `FOR UPDATE SKIP LOCKED` of the whole table gets.
async fn locked_ids(e: &Engine, f: &Fake, n: i64) -> Vec<i64> {
    let mut d = Sess::mariadb();
    d.begin(e);
    let lock = locking(f, "SELECT id FROM lr", true, Wait::SkipLocked);
    let free = ids(&run_locked(&mut d, e, &lock).await.unwrap().rows);
    d.txn.rollback();
    (1..=n).filter(|i| !free.contains(i)).collect()
}

/// Each shape over several store batches (256 rows), at REPEATABLE READ
/// and READ COMMITTED: the rows a plain read gives, and exactly the rows it
/// reached locked (the rows an `OFFSET` passes over included), as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn locking_reads_give_the_same_rows_and_locks_a_batch_at_a_time() {
    const N: i64 = 900;
    let (e, _d) = mem();
    let f = fake();
    fill(&e, &f, N, 10).await;
    let range = |lo: i64, hi: i64| -> Vec<i64> { (lo..=hi).collect() };
    // (statement, ids it locks at REPEATABLE READ, at READ COMMITTED)
    let same = |sql: &'static str, ids: Vec<i64>| (sql, ids.clone(), ids);
    let shapes: Vec<(&str, Vec<i64>, Vec<i64>)> = vec![
        same(
            "SELECT id, s FROM lr WHERE id BETWEEN 10 AND 700",
            range(10, 700),
        ),
        same("SELECT id, k, s, v FROM lr WHERE id <= 900", range(1, 900)),
        same(
            "SELECT id, s FROM lr WHERE id BETWEEN 1 AND 900 LIMIT 300 OFFSET 250",
            range(1, 550),
        ),
        same(
            "SELECT id FROM lr WHERE id BETWEEN 1 AND 900 LIMIT 257",
            range(1, 257),
        ),
        // The whole table read (no index range on this path): every row
        // locked at REPEATABLE READ, the matching ones kept at READ
        // COMMITTED.
        (
            "SELECT id, k FROM lr WHERE k BETWEEN 100 AND 6000",
            range(1, 900),
            range(10, 600),
        ),
        same("SELECT id, k, s FROM lr WHERE k = 3000", vec![300]),
        same(
            "SELECT id, v FROM lr WHERE id IN (5, 300, 899)",
            vec![5, 300, 899],
        ),
        same(
            "SELECT id, s, s FROM lr WHERE id BETWEEN 600 AND 610",
            range(600, 610),
        ),
    ];
    for level in [Isolation::RepeatableRead, Isolation::ReadCommitted] {
        for (sql, rr, rc) in &shapes {
            let want_locked = if level == Isolation::RepeatableRead {
                rr
            } else {
                rc
            };
            for exclusive in [true, false] {
                let plain = run(&e, &f, sql, &[]).await.unwrap().rows;
                let mut a = Sess::mariadb().level(level);
                a.begin(&e);
                let lock = locking(&f, sql, exclusive, Wait::Block);
                let got = run_locked(&mut a, &e, &lock).await.unwrap();
                let what = format!("{sql} ({level:?}, exclusive {exclusive})");
                assert_eq!(got.rows, plain, "{what}: the rows");
                assert!(got.held.is_none(), "{what}: a small answer charges nothing");
                assert_eq!(&locked_ids(&e, &f, N).await, want_locked, "{what}: locks");
                a.txn.rollback();
                assert!(locked_ids(&e, &f, N).await.is_empty(), "{what}: given back");
            }
        }
    }
    // A SERIALIZABLE transaction's plain read locks what it reads (shared).
    let mut a = Sess::mariadb().level(Isolation::Serializable);
    a.begin(&e);
    let sql = "SELECT id, s FROM lr WHERE id BETWEEN 100 AND 499";
    let got = a.run(&e, &f, sql).await.unwrap();
    assert_eq!(got.rows, run(&e, &f, sql, &[]).await.unwrap().rows);
    assert_eq!(locked_ids(&e, &f, N).await, range(100, 499));
    a.txn.rollback();
}

const CHILD: &str = "SPRIG_TEST_LOCKROWS_CHILD";

/// SE1235's gate: under a governor of 8 MiB (in a process of its own, as
/// the governor is the process's), a locking `SELECT` of 30,000 rows of
/// 500 bytes (about 19 MB of answer) is refused with 39003 (it used to
/// gather every row uncharged, twice over, and finish past the governor);
/// a plain read of them too; the same rows' ids and short columns (about
/// 5 MB) finish, charged while the answer is kept, with the same rows and
/// every row locked; the query class is back to 0 at the end.
#[test]
fn a_large_locking_read_is_charged_and_refused_under_a_small_governor() {
    if std::env::var(CHILD).is_ok() {
        large_locking_read_child();
        return;
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "engine::tests::lockrows::a_large_locking_read_is_charged_and_refused_under_a_small_governor",
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    for line in text.lines().filter(|l| l.starts_with("lockrows child:")) {
        println!("{line}");
    }
    assert!(out.status.success(), "{text}");
    assert!(text.contains("lockrows child: done"), "{text}");
}

fn large_locking_read_child() {
    use sprig_common::memgov::{self, Config, Governor};
    let _ = memgov::install(
        Governor::new(8 << 20, Config::default()),
        Duration::from_secs(3600),
    );
    let query = || memgov::global().unwrap().view(memgov::Class::Query).used;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        const N: i64 = 30_000;
        let (e, d) = mem();
        let f = fake();
        fill(&e, &f, N, 500).await;
        let wide = "SELECT id, v FROM lr WHERE id <= 30000";
        for (level, exclusive) in [
            (Isolation::RepeatableRead, true),
            (Isolation::ReadCommitted, false),
        ] {
            let mut a = Sess::mariadb().level(level);
            a.begin(&e);
            let started = std::time::Instant::now();
            let err = run_locked(&mut a, &e, &locking(&f, wide, exclusive, Wait::Block))
                .await
                .expect_err("a locking read of 30,000 rows of 500 bytes under 8 MiB");
            assert_eq!(
                err.code(),
                Some(sprig_common::SprigCode::MemoryLimit),
                "{err}"
            );
            assert!(err.retryable, "{err}");
            assert!(a.txn.is_open(), "the statement alone was rolled back");
            assert_eq!(query(), 0, "the refused answer's charge given back");
            println!(
                "lockrows child: {level:?} exclusive {exclusive} refused in {:?}: {err}",
                started.elapsed()
            );
            a.txn.rollback();
        }
        // A plain read of the same rows, the same way.
        let err = run(&e, &f, wide, &[])
            .await
            .expect_err("a plain read of 30,000 rows of 500 bytes under 8 MiB");
        assert_eq!(
            err.code(),
            Some(sprig_common::SprigCode::MemoryLimit),
            "{err}"
        );
        // The short columns: charged while kept, every row locked.
        let short = "SELECT id, k, s FROM lr WHERE id <= 30000";
        let mut a = Sess::mariadb();
        a.begin(&e);
        let started = std::time::Instant::now();
        let got = run_locked(&mut a, &e, &locking(&f, short, true, Wait::Block))
            .await
            .unwrap();
        let held = query();
        println!(
            "lockrows child: short answer of {} rows in {:?}, {held} bytes charged",
            got.rows.len(),
            started.elapsed()
        );
        assert_eq!(got.rows.len(), 30_000);
        assert!(held >= 4 << 20, "the answer is charged while kept: {held}");
        assert_eq!(locked_ids(&e, &f, N).await.len(), 30_000);
        drop(got);
        assert_eq!(query(), 0, "given back with the answer");
        a.txn.rollback();
        // (The plain read first: two 4 MiB answers kept at once don't fit
        // 8 MiB.)
        let plain = run(&e, &f, short, &[]).await.unwrap().rows;
        let mut other = Sess::mariadb();
        other.begin(&e);
        let got = run_locked(&mut other, &e, &locking(&f, short, true, Wait::Block))
            .await
            .unwrap();
        assert_eq!(got.rows, plain, "the same rows as a plain read");
        drop(got);
        other.txn.rollback();
        assert_eq!(query(), 0, "everything given back");
        drop(d);
        println!("lockrows child: done");
    });
}
