//! The uncertainty limit a read view takes (M12 step 3, SE1612) and what an
//! uncertainty conflict does to the statement (step 5, SE1613): a restart
//! with the view moved up, or 1213; observed timestamps narrowing the
//! window. Two engines with clocks of their own: a coordinator `A` whose
//! shard reads go to a leader `B` through a [`UnitReader`].

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::atomic::AtomicBool;

use super::*;
use crate::config::{EngineClock, EngineConfig, StoreKind};
use crate::keys::{KeyPrefix, kind};
use crate::log::SyncMode;
use crate::testutil::TempDir;
use crate::txn::hlc::Clock;
use crate::txn::{AbortReason, LockMode, LockRequest, Locked, ReadMode, Wait};
use crate::{Engine, Ts};

const TENANT: u64 = 7;

/// About now, in milliseconds since the epoch: the clocks below start here.
const T0: u64 = 1_790_000_000_000;

/// A clock the test sets.
struct Manual(AtomicU64);

impl Clock for Manual {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

fn engine(dir: &TempDir, clock: &Arc<Manual>) -> Engine {
    let mut c = EngineConfig::new(dir.path());
    c.store = StoreKind::Mem;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 64;
    c.clock = Some(EngineClock(Arc::clone(clock) as Arc<dyn Clock>));
    Engine::open(c).unwrap()
}

/// A physical key of `TENANT`'s table 1 in shard 2 (a unit of its own).
fn skey(s: &str) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard: 2,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(s.as_bytes());
    k
}

/// A key of `TENANT`'s own unit (read here, never routed).
fn lkey(s: &str) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard: 0,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(s.as_bytes());
    k
}

fn is_1213(e: &SprigError) -> bool {
    matches!(
        e.kind,
        sprig_common::ErrorKind::Standard { errno: 1213, .. }
    )
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn put(eng: &Engine, key: &[u8], val: &str) -> Ts {
    let mut txn = eng.begin(TxnOptions::mariadb()).unwrap();
    txn.put(key.to_vec(), b(val)).unwrap();
    let ticket = txn.commit().unwrap();
    let ts = ticket.commit_ts().unwrap();
    ticket.wait().unwrap();
    ts
}

/// `B` serving reads as a remote leader, counting them.
struct Leader {
    e: Engine,
    calls: AtomicU64,
    limits: std::sync::Mutex<Vec<Ts>>,
}

impl UnitReader for Leader {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.limits.lock().unwrap().push(at.uncertainty_limit);
        self.e.read_at_keys(at, keys)
    }
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.limits.lock().unwrap().push(at.uncertainty_limit);
        self.e.read_at_scan(at, req)
    }
}

/// `A` as a coordinator: its shard units' snapshot reads go to `B`.
struct Coord {
    local: Engine,
    leader: Arc<Leader>,
    on: AtomicBool,
    max_offset_ms: u64,
    /// This node's leader epoch of the tenant's own unit (0: the default
    /// path's "doesn't matter"); shard units are led elsewhere.
    local_epoch: AtomicU64,
}

impl CommitPath for Coord {
    fn store(&self) -> &dyn crate::store::SortedStore {
        CommitPath::store(&self.local)
    }
    fn shared(&self) -> &crate::txn::TxnShared {
        self.local.txn_shared()
    }
    fn propose(
        &self,
        payload: Vec<u8>,
        durability: Option<crate::log::Durability>,
    ) -> Result<crate::txn::DurableTicket> {
        CommitPath::propose(&self.local, payload, durability)
    }
    fn applied_index(&self) -> u64 {
        CommitPath::applied_index(&self.local)
    }
    fn unit_id(&self) -> u64 {
        CommitPath::unit_id(&self.local)
    }
    fn unit_of(&self, key: &[u8]) -> u64 {
        CommitPath::unit_of(&self.local, key)
    }
    fn notes_unit(&self) -> u64 {
        CommitPath::notes_unit(&self.local)
    }
    fn propose_many(
        &self,
        parts: Vec<(u64, Vec<u8>)>,
        durability: Option<crate::log::Durability>,
    ) -> Result<Vec<crate::txn::DurableTicket>> {
        CommitPath::propose_many(&self.local, parts, durability)
    }
    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<crate::log::Durability>,
    ) -> Result<crate::txn::DurableTicket> {
        CommitPath::propose_led(&self.local, unit, epoch, payload, durability)
    }
    fn applied_index_of(&self, unit: u64) -> u64 {
        CommitPath::applied_index_of(&self.local, unit)
    }
    fn durable_in_order(&self) -> bool {
        CommitPath::durable_in_order(&self.local)
    }
    fn settle(&self, ticket: &crate::txn::DurableTicket) -> Result<()> {
        CommitPath::settle(&self.local, ticket)
    }
    fn follows(&self) -> bool {
        true
    }
    fn follower_read(&self, unit: u64) -> Result<Option<Ts>> {
        CommitPath::follower_read(&self.local, unit)
    }
    fn leader_epoch_of(&self, unit: u64) -> u64 {
        if crate::shards::shard_of_unit(UnitId(unit)).is_some() {
            0
        } else {
            self.local_epoch.load(Ordering::Acquire)
        }
    }
    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        CommitPath::place_key(&self.local, key)
    }
    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        CommitPath::place_range(&self.local, range)
    }
    fn remote_reads(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        crate::shards::shard_of_unit(UnitId(unit))
            .map(|_| Arc::clone(&self.leader) as Arc<dyn UnitReader>)
    }
    fn max_offset_ms(&self) -> u64 {
        self.max_offset_ms
    }
}

/// Two engines: `A` (coordinator, clock at `T0`) and `B` (the shard's
/// leader, clock `skew_ms` ahead), with a 250 ms bound.
struct Pair {
    _da: TempDir,
    _db: TempDir,
    ca: Arc<Manual>,
    cb: Arc<Manual>,
    a: Engine,
    leader: Arc<Leader>,
    path: Arc<Coord>,
}

impl Pair {
    fn new(name: &str, skew_ms: u64) -> Self {
        let da = TempDir::new(&format!("{name}-a"));
        let db = TempDir::new(&format!("{name}-b"));
        let ca = Arc::new(Manual(AtomicU64::new(T0)));
        let cb = Arc::new(Manual(AtomicU64::new(T0 + skew_ms)));
        let a = engine(&da, &ca);
        let e = engine(&db, &cb);
        let leader = Arc::new(Leader {
            e,
            calls: AtomicU64::new(0),
            limits: std::sync::Mutex::new(Vec::new()),
        });
        let path = Arc::new(Coord {
            local: a.clone(),
            leader: Arc::clone(&leader),
            on: AtomicBool::new(true),
            max_offset_ms: 250,
            local_epoch: AtomicU64::new(0),
        });
        Self {
            _da: da,
            _db: db,
            ca,
            cb,
            a,
            leader,
            path,
        }
    }

    fn b(&self) -> &Engine {
        &self.leader.e
    }

    fn begin(&self, opts: TxnOptions) -> Txn {
        let p: Arc<dyn CommitPath> = self.path.clone();
        Txn::begin_on(p, opts)
    }

    fn tick(&self, ms: u64) {
        self.ca.0.fetch_add(ms, Ordering::Relaxed);
        self.cb.0.fetch_add(ms, Ordering::Relaxed);
    }
}

fn rc() -> TxnOptions {
    TxnOptions {
        isolation: Isolation::ReadCommitted,
        ..TxnOptions::mariadb()
    }
}

#[test]
fn a_view_records_its_uncertainty_limit_when_it_opens() {
    let p = Pair::new("unc-limit", 0);
    // A has committed something, so its views open at a real timestamp.
    put(&p.a, &lkey("x"), "1");
    p.tick(5);
    let mut t = p.begin(TxnOptions::mariadb());
    t.begin_statement();
    assert_eq!(t.uncertainty_limit(), Ts(0), "no view yet");
    let rts = t.read_ts();
    let limit = t.uncertainty_limit();
    // now + 250 ms, where now is A's clock (T0 + 5 ms) or above.
    assert!(limit.physical_ms() >= T0 + 5 + 250, "{limit:?}");
    assert!(limit.physical_ms() <= T0 + 5 + 250 + 1, "{limit:?}");
    // The view's timestamp stays this node's visible timestamp.
    assert_eq!(rts, p.a.txn_shared().visible_ts());
    assert!(rts < limit);
    // REPEATABLE READ: one view, one limit.
    p.tick(100);
    t.begin_statement();
    assert_eq!(t.read_ts(), rts);
    assert_eq!(t.uncertainty_limit(), limit);
    t.rollback();

    // READ COMMITTED: each statement's view takes its own.
    let mut t = p.begin(rc());
    t.begin_statement();
    let _ = t.read_ts();
    let l1 = t.uncertainty_limit();
    p.tick(10);
    t.begin_statement();
    assert_eq!(t.uncertainty_limit(), Ts(0));
    let _ = t.read_ts();
    assert!(t.uncertainty_limit() > l1);
    t.rollback();

    // A consistent snapshot takes it at BEGIN.
    let t = p.begin(TxnOptions {
        consistent_snapshot: true,
        ..TxnOptions::mariadb()
    });
    assert!(t.uncertainty_limit() > Ts(0));
    t.rollback();

    // Switch off (or SERIALIZABLE): no limit, nothing tracked.
    p.path.on.store(false, Ordering::Relaxed);
    let mut t = p.begin(TxnOptions::mariadb());
    let _ = t.read_ts();
    assert_eq!(t.uncertainty_limit(), Ts(0));
    t.rollback();
    p.path.on.store(true, Ordering::Relaxed);
    let mut t = p.begin(TxnOptions {
        isolation: Isolation::Serializable,
        ..TxnOptions::mariadb()
    });
    let _ = t.read_ts();
    assert_eq!(t.uncertainty_limit(), Ts(0));
    t.rollback();
}

/// `B`'s clock is 100 ms ahead: a row it committed just before `A`'s
/// transaction began has a timestamp above `A`'s view. Reading it at the
/// view would miss a commit acknowledged before the transaction started.
#[test]
fn a_version_in_the_window_restarts_the_statement_at_its_timestamp() {
    let p = Pair::new("unc-restart", 100);
    put(&p.a, &lkey("mine"), "a0");
    put(p.b(), &skey("x"), "1");
    p.tick(1);
    let committed = put(p.b(), &skey("x"), "2");
    p.tick(1);
    let mut t = p.begin(TxnOptions::mariadb());
    t.begin_statement();
    let rts = t.read_ts();
    assert!(committed > rts, "B's clock is ahead");
    let err = t.get_snapshot(&skey("x")).unwrap_err();
    assert!(is_1213(&err), "{err}");
    assert_eq!(uncertain_of(&err).map(|u| u.ts), Some(committed));
    assert!(t.restart_pending());
    assert!(t.state().is_open, "kept open for the restart");
    // The statement restarts with the view at the version's timestamp.
    assert_eq!(t.restart_statement().unwrap(), Some(committed));
    assert_eq!(t.read_view(), Some(committed));
    assert!(!t.restart_pending());
    assert_eq!(t.get_snapshot(&skey("x")).unwrap(), Some(b("2")));
    // Reads of units led here see the view too, and this node's clock is
    // above it, so a commit here after the restart lands above it.
    assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
    assert!(p.a.txn_shared().visible_ts() >= committed);
    let later = put(&p.a, &lkey("mine"), "a1");
    assert!(later > committed);
    assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
    assert_eq!(
        p.a.txn_shared()
            .stats
            .uncertain_restarts
            .load(Ordering::Relaxed),
        1
    );
    t.commit().unwrap().wait().unwrap();
    assert_eq!(
        p.a.txn_shared()
            .stats
            .uncertain_aborts
            .load(Ordering::Relaxed),
        0
    );
}

/// The same conflict met in a scan (the store merge of a remote scan).
#[test]
fn a_scan_restarts_too() {
    let p = Pair::new("unc-scan", 100);
    put(p.b(), &skey("a"), "1");
    p.tick(1);
    let committed = put(p.b(), &skey("b"), "2");
    p.tick(1);
    let mut t = p.begin(TxnOptions::mariadb());
    t.begin_statement();
    let range = crate::keys::shard_range(TENANT, 2);
    let err = t
        .scan(&range, Dir::Forward, 10, ReadMode::Snapshot)
        .unwrap_err();
    assert_eq!(uncertain_of(&err).map(|u| u.ts), Some(committed));
    assert_eq!(t.restart_statement().unwrap(), Some(committed));
    let rows = t
        .scan(&range, Dir::Forward, 10, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(rows.len(), 2);
}

/// REPEATABLE READ: once a statement read at the view, a later
/// statement's conflict can't move it (the client saw the old timestamp):
/// the transaction ends with 1213.
#[test]
fn a_conflict_after_an_earlier_statement_read_at_the_view_is_1213() {
    let p = Pair::new("unc-1213", 100);
    put(&p.a, &lkey("mine"), "a0");
    put(p.b(), &skey("x"), "1");
    p.tick(1);
    put(p.b(), &skey("y"), "1");
    p.tick(1);
    let mut t = p.begin(TxnOptions::mariadb());
    t.begin_statement();
    assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
    t.begin_statement();
    let err = t.get_snapshot(&skey("y")).unwrap_err();
    assert!(is_1213(&err));
    assert!(!t.restart_pending());
    assert_eq!(t.state().aborted_by, Some(AbortReason::Uncertain));
    assert_eq!(t.restart_statement().unwrap(), None);
    assert_eq!(
        p.a.txn_shared()
            .stats
            .uncertain_aborts
            .load(Ordering::Relaxed),
        1
    );

    // READ COMMITTED: every statement has a view of its own, so it may.
    let mut t = p.begin(rc());
    t.begin_statement();
    assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
    t.begin_statement();
    let err = t.get_snapshot(&skey("y")).unwrap_err();
    assert!(uncertain_of(&err).is_some());
    assert!(t.restart_pending());
    assert!(t.restart_statement().unwrap().is_some());
    assert_eq!(t.get_snapshot(&skey("y")).unwrap(), Some(b("1")));
    t.rollback();
}

/// The caller sent rows of the statement before the conflict: it doesn't
/// restart, and the statement's rollback ends the transaction (1213), as do
/// the next statement and a commit.
#[test]
fn a_conflict_left_pending_ends_the_transaction() {
    let p = Pair::new("unc-pending", 100);
    put(p.b(), &skey("x"), "1");
    p.tick(1);
    let aborts = || {
        p.a.txn_shared()
            .stats
            .uncertain_aborts
            .load(Ordering::Relaxed)
    };
    let fresh = |p: &Pair| {
        let mut t = p.begin(TxnOptions::mariadb());
        t.begin_statement();
        let _ = t.read_ts();
        // A new version inside the window.
        let _ = put(p.b(), &skey("x"), "2");
        assert!(t.get_snapshot(&skey("x")).is_err());
        assert!(t.restart_pending());
        t
    };
    let mut t = fresh(&p);
    t.rollback_statement();
    assert_eq!(t.state().aborted_by, Some(AbortReason::Uncertain));
    assert_eq!(aborts(), 1);
    let mut t = fresh(&p);
    t.begin_statement();
    assert_eq!(t.state().aborted_by, Some(AbortReason::Uncertain));
    assert_eq!(aborts(), 2);
    let t = fresh(&p);
    let err = t.commit().unwrap_err();
    assert!(is_1213(&err));
    assert_eq!(aborts(), 3);
    drop(fresh(&p));
    assert_eq!(aborts(), 4);
}

/// A restart undoes the statement's writes and keeps every lock taken.
#[test]
fn a_restart_keeps_the_locks_and_undoes_the_statements_writes() {
    let p = Pair::new("unc-locks", 100);
    put(&p.a, &lkey("before"), "0");
    put(p.b(), &skey("x"), "1");
    p.tick(1);
    let mut t = p.begin(TxnOptions::mariadb());
    t.begin_statement();
    t.put(lkey("stmt1"), b("kept")).unwrap();
    t.begin_statement();
    let req = LockRequest {
        mode: LockMode::Exclusive,
        wait: Wait::NoWait,
        check_snapshot: false,
    };
    assert!(matches!(
        t.lock_get_blocking(&Bytes::from(lkey("before")), req)
            .unwrap(),
        Locked::Row(_)
    ));
    t.put(lkey("stmt2"), b("undone")).unwrap();
    let _ = put(p.b(), &skey("x"), "2");
    assert!(t.get_snapshot(&skey("x")).is_err());
    assert!(t.restart_statement().unwrap().is_some());
    assert_eq!(t.get_snapshot(&lkey("stmt1")).unwrap(), Some(b("kept")));
    assert_eq!(t.get_snapshot(&lkey("stmt2")).unwrap(), None);
    // Another transaction can't take the lock the first attempt took.
    let mut o = p.a.begin(TxnOptions::mariadb()).unwrap();
    assert!(
        o.lock_get_blocking(&Bytes::from(lkey("before")), req)
            .is_err()
    );
    drop(o);
    assert_eq!(t.get_snapshot(&skey("x")).unwrap(), Some(b("2")));
    t.rollback();
}

/// Observed timestamps: after a read on `B`, `B`'s clock reading caps the
/// window for the view's later reads of that unit. A version committed on
/// `B` after that read is above the cap, and isn't uncertain (it came after
/// the view opened); one at or below the cap still is.
#[test]
fn observed_timestamps_narrow_the_window() {
    let p = Pair::new("unc-observed", 100);
    put(p.b(), &skey("x"), "1");
    put(p.b(), &skey("y"), "1");
    // A's clock has seen B's (a message from B, say): its views open above
    // those versions.
    p.a.txn_shared().observe(p.b().txn_shared().now());
    p.tick(5);
    let mut t = p.begin(TxnOptions::mariadb());
    t.begin_statement();
    let rts = t.read_ts();
    let limit = t.uncertainty_limit();
    assert_eq!(t.get_snapshot(&skey("x")).unwrap(), Some(b("1")));
    let observed = t.remote[0].observed;
    assert!(observed > rts);
    assert!(
        observed > Ts(0) && observed < limit,
        "{observed:?} {limit:?}"
    );
    // B commits y again, after the read: above what it reported.
    p.tick(10);
    let later = put(p.b(), &skey("y"), "2");
    assert!(later > observed && later <= limit);
    // The next read of the unit sends the capped limit and doesn't see it.
    assert_eq!(t.get_snapshot(&skey("y")).unwrap(), Some(b("1")));
    let sent = *p.leader.limits.lock().unwrap().last().unwrap();
    assert_eq!(sent, observed);
    assert!(t.read_view().unwrap() < later);

    // Without the read on B first, the same version is uncertain.
    let mut u = p.begin(TxnOptions::mariadb());
    u.begin_statement();
    let _ = u.read_ts();
    p.tick(1);
    let newest = put(p.b(), &skey("y"), "3");
    let err = u.get_snapshot(&skey("y")).unwrap_err();
    assert_eq!(uncertain_of(&err).map(|x| x.ts), Some(newest));
    assert!(p.leader.calls.load(Ordering::Relaxed) >= 3);
}

/// The window is pure arithmetic: capped by the observed timestamp, and
/// none at or below the read timestamp.
#[test]
fn the_limit_sent_is_capped_and_never_below_the_read() {
    assert_eq!(capped_limit(Ts(10), Ts(50), Ts(0)), Ts(50));
    assert_eq!(capped_limit(Ts(10), Ts(50), Ts(30)), Ts(30));
    assert_eq!(capped_limit(Ts(10), Ts(50), Ts(70)), Ts(50));
    assert_eq!(capped_limit(Ts(10), Ts(50), Ts(10)), Ts(0));
    assert_eq!(capped_limit(Ts(10), Ts(0), Ts(0)), Ts(0));
}

/// A view doomed by a step-down (SE1611: a unit it read while this node
/// led it changed epoch) while an uncertainty conflict is pending ends with
/// 1213 for the step-down; it is never restarted as only uncertain. Both
/// orders: the doom seen at the restart, and seen by a read first.
#[test]
fn a_view_doomed_by_a_step_down_is_not_restarted() {
    for doom_seen_by_a_read in [false, true] {
        let p = Pair::new("unc-doom", 100);
        p.path.local_epoch.store(1, Ordering::Release);
        put(&p.a, &lkey("mine"), "a0");
        put(p.b(), &skey("x"), "1");
        p.tick(1);
        let mut t = p.begin(TxnOptions::mariadb());
        t.begin_statement();
        // Read here under epoch 1, then an uncertain read on B.
        assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
        let _ = put(p.b(), &skey("x"), "2");
        let err = t.get_snapshot(&skey("x")).unwrap_err();
        assert!(uncertain_of(&err).is_some());
        assert!(t.restart_pending());
        // This node steps down: the epoch, then the count.
        p.path.local_epoch.store(0, Ordering::Release);
        p.a.txn_shared().count_leader_change();
        if doom_seen_by_a_read {
            let err = t.get_snapshot(&lkey("mine")).unwrap_err();
            assert!(is_1213(&err), "{err}");
            assert!(uncertain_of(&err).is_none());
            assert_eq!(t.restart_statement().unwrap(), None);
        } else {
            let err = t.restart_statement().unwrap_err();
            assert!(is_1213(&err), "{err}");
            assert!(uncertain_of(&err).is_none());
        }
        assert!(!t.restart_pending());
        assert_eq!(t.state().aborted_by, Some(AbortReason::LeaderChange));
        assert_eq!(
            p.a.txn_shared()
                .stats
                .uncertain_restarts
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            p.a.txn_shared()
                .stats
                .uncertain_aborts
                .load(Ordering::Relaxed),
            1,
            "the pending conflict ended unrestarted"
        );
    }
}

fn restarts(p: &Pair) -> u64 {
    p.a.txn_shared()
        .stats
        .uncertain_restarts
        .load(Ordering::Relaxed)
}

/// `B`'s clock 100 ms ahead; `x` and `y` written there twice, the second
/// time just before `A`'s transaction begins: their newest versions are
/// inside `A`'s window (the second write's timestamp is returned).
fn own_pair(name: &str) -> (Pair, Ts) {
    let p = Pair::new(name, 100);
    put(&p.a, &lkey("mine"), "a0");
    put(p.b(), &skey("x"), "1");
    put(p.b(), &skey("y"), "1");
    p.tick(1);
    put(p.b(), &skey("x"), "2");
    let committed = put(p.b(), &skey("y"), "2");
    p.tick(1);
    (p, committed)
}

/// The server's own read (a transaction running no statements, such as a
/// stream's or a catalog record's lookup) of a shard led elsewhere, just
/// after a write there on a node whose clock is ahead: the read restarts
/// itself at the version's timestamp and sees it (SE2260). Before, it
/// failed with 1213 that nothing retried: a stream's first INSERT.
#[test]
fn a_servers_own_read_restarts_itself() {
    let (p, committed) = own_pair("own-get");
    let mut t = p.begin(rc());
    assert_eq!(t.get_snapshot(&skey("y")).unwrap(), Some(b("2")));
    assert!(t.read_view() >= Some(committed));
    assert!(!t.restart_pending());
    assert_eq!(restarts(&p), 1);
    t.rollback();
}

/// The same for a snapshot scan (stream outbox rows, a stream's topics, a
/// document collection's records) and a multi-key read (SE2260).
#[test]
fn a_servers_own_scan_and_multi_read_restart_themselves() {
    let (p, _) = own_pair("own-scan");
    let mut t = p.begin(rc());
    let rows = t
        .scan(
            &crate::keys::shard_range(TENANT, 2),
            Dir::Forward,
            10,
            ReadMode::Snapshot,
        )
        .unwrap();
    let vals: Vec<Bytes> = rows.into_iter().map(|(_, v)| v).collect();
    assert_eq!(vals, vec![b("2"), b("2")]);
    t.rollback();
    let (p, _) = own_pair("own-many");
    let mut t = p.begin(rc());
    let got = t
        .get_snapshot_many(&[skey("x").as_slice(), skey("y").as_slice()])
        .unwrap();
    assert_eq!(got, vec![Some(b("2")), Some(b("2"))]);
    assert!(restarts(&p) >= 1);
    t.rollback();
}

/// Never after a write: an own transaction that wrote gets the 1213 (its
/// message names the uncertainty, SE2261), its write kept for the caller
/// to restart or roll back.
#[test]
fn an_own_read_after_a_write_does_not_restart_itself() {
    let (p, _) = own_pair("own-wrote");
    let mut t = p.begin(rc());
    t.put(lkey("w"), b("1")).unwrap();
    let err = t.get_snapshot(&skey("y")).unwrap_err();
    assert!(is_1213(&err), "{err}");
    assert!(
        err.message.contains("uncertainty window"),
        "{}",
        err.message
    );
    assert!(t.restart_pending());
    assert_eq!(restarts(&p), 0);
    t.rollback();
}

/// Nor once a read's result went back to the caller: that result was read
/// at the old view. [`Txn::restarting`] runs the whole read again instead.
#[test]
fn an_own_read_after_a_served_read_restarts_only_through_restarting() {
    let (p, _) = own_pair("own-served");
    let mut t = p.begin(rc());
    assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
    let err = t.get_snapshot(&skey("y")).unwrap_err();
    assert!(is_1213(&err), "{err}");
    assert_eq!(restarts(&p), 0);
    t.rollback();
    let mut t = p.begin(rc());
    let mut runs = 0;
    let v = t
        .restarting(|t| {
            runs += 1;
            let mine = t.get_snapshot(&lkey("mine"))?;
            Ok((mine, t.get_snapshot(&skey("y"))?))
        })
        .unwrap();
    assert_eq!(v, (Some(b("a0")), Some(b("2"))));
    assert_eq!(runs, 2, "one restart of the whole read");
    assert_eq!(restarts(&p), 1);
    t.rollback();
}

/// A conflict the transaction can't restart from (an earlier statement read
/// at the view, REPEATABLE READ) ends it with 1213 through
/// [`Txn::restarting`] too, the message naming the uncertainty (SE2261).
#[test]
fn restarting_gives_up_where_a_statement_could_not_restart() {
    let p = Pair::new("unc-own-rr", 100);
    put(&p.a, &lkey("mine"), "a0");
    put(p.b(), &skey("x"), "1");
    p.tick(1);
    put(p.b(), &skey("x"), "2");
    p.tick(1);
    let mut t = p.begin(TxnOptions::mariadb());
    t.begin_statement();
    assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
    t.begin_statement();
    let err = t.restarting(|t| t.get_snapshot(&skey("x"))).unwrap_err();
    assert!(is_1213(&err), "{err}");
    assert!(
        err.message.contains("uncertainty window"),
        "{}",
        err.message
    );
    assert!(!t.state().is_open);
}

/// Two reads: the tenant's own unit, then the shard led elsewhere.
fn mine_then_y(t: &mut Txn) -> Result<(Option<Bytes>, Option<Bytes>)> {
    let mine = t.get_snapshot(&lkey("mine"))?;
    Ok((mine, t.get_snapshot(&skey("y"))?))
}

/// The form of [`Txn::restarting`] for a read that awaits (SE2262): the
/// caller takes a mark, and after the read failed asks
/// [`Txn::restart_read`] whether to run it again. It refuses when a result
/// went back before the mark, and after a write.
#[test]
fn restart_read_runs_a_read_again_from_its_mark() {
    let (p, _) = own_pair("own-mark");
    let mut t = p.begin(rc());
    let mark = t.read_mark();
    let mut runs = 0;
    let v = loop {
        runs += 1;
        match mine_then_y(&mut t) {
            Ok(v) => break v,
            Err(e) => assert!(t.restart_read(mark).unwrap(), "{e}"),
        }
    };
    assert_eq!(v, (Some(b("a0")), Some(b("2"))));
    assert_eq!(runs, 2, "one restart of the whole read");
    assert_eq!(restarts(&p), 1);
    // A failure that is no uncertainty conflict: nothing to restart.
    assert!(!t.restart_read(mark).unwrap());
    t.rollback();

    // A result went back before the mark: no restart, the 1213 stays.
    let (p, _) = own_pair("own-mark-late");
    let mut t = p.begin(rc());
    assert_eq!(t.get_snapshot(&lkey("mine")).unwrap(), Some(b("a0")));
    let mark = t.read_mark();
    let err = t.get_snapshot(&skey("y")).unwrap_err();
    assert!(is_1213(&err), "{err}");
    assert!(!t.restart_read(mark).unwrap());
    assert_eq!(restarts(&p), 0);
    t.rollback();

    // After a write: no restart either.
    let (p, _) = own_pair("own-mark-wrote");
    let mut t = p.begin(rc());
    let mark = t.read_mark();
    t.put(lkey("w"), b("1")).unwrap();
    let err = mine_then_y(&mut t).unwrap_err();
    assert!(is_1213(&err), "{err}");
    assert!(!t.restart_read(mark).unwrap());
    assert_eq!(restarts(&p), 0);
    t.rollback();
}

/// The test path the callers' tests use ([`crate::txn::testing::UncertainReads`]):
/// the chosen read answers uncertain once, the second read of a
/// transaction then fails with 1213, and [`Txn::restarting`] reads both
/// again (SE2262).
#[test]
fn the_uncertain_reads_path_fails_the_chosen_read_once() {
    let dir = TempDir::new("unc-path");
    let clock = Arc::new(Manual(AtomicU64::new(T0)));
    let e = engine(&dir, &clock);
    put(&e, &lkey("mine"), "a0");
    put(&e, &skey("y"), "1");
    let path = crate::txn::testing::UncertainReads::new(e.clone());
    let begin = || Txn::begin_on(Arc::clone(&path) as Arc<dyn CommitPath>, rc());
    let mut t = begin();
    path.fail_read(2);
    let err = mine_then_y(&mut t).unwrap_err();
    assert!(is_1213(&err), "{err}");
    t.rollback();
    let mut t = begin();
    path.fail_read(2);
    let before = path.reads();
    let v = t.restarting(mine_then_y).unwrap();
    assert_eq!(v, (Some(b("a0")), Some(b("1"))));
    assert_eq!(path.reads() - before, 4, "two reads, twice");
    assert_eq!(path.restarts(), 1);
    t.rollback();
    // The first read failing restarts itself (SE2260).
    let mut t = begin();
    path.fail_read(1);
    assert_eq!(t.get_snapshot(&skey("y")).unwrap(), Some(b("1")));
    assert_eq!(path.restarts(), 2);
    t.rollback();
}
