//! The remote participant (S2) between two engines in one process: the
//! coordinator's engine routes a shard unit to the other engine through an
//! in-process [`UnitParticipant`], the way the gateway's `UnitPeer` does.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::*;
use crate::config::{EngineConfig, StoreKind};
use crate::keys::{KeyPrefix, kind};
use crate::log::SyncMode;
use crate::testutil::TempDir;
use crate::txn::{CrossFault, CrossStage, Isolation, TxnOptions, Wait};
use crate::{Engine, WeakEngine};

const TENANT: u64 = 7;

fn open(dir: &TempDir) -> Engine {
    let mut c = EngineConfig::new(dir.path());
    c.store = StoreKind::Mem;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 64;
    Engine::open(c).unwrap()
}

/// A physical key of `TENANT`'s table 1 in `shard` (0: the tenant's unit;
/// 2 and up: a unit of its own).
fn key_in(shard: u32, s: &str) -> Bytes {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(s.as_bytes());
    Bytes::from(k)
}

fn shard_unit(shard: u32) -> u64 {
    crate::shards::shard_unit(TENANT, shard).unwrap().0
}

fn tenant_unit() -> u64 {
    Engine::unit_of_tenant(TENANT).0
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

/// Another engine reached in process: it serves `far` units for the engine
/// it is installed on. `drop_resolves` loses every resolution on the way
/// (kept in `dropped`).
struct InProc {
    to: WeakEngine,
    far: Vec<u64>,
    drop_resolves: AtomicBool,
    dropped: Mutex<Vec<ResolveReq>>,
    calls: Mutex<Vec<&'static str>>,
}

impl InProc {
    fn new(to: &Engine, far: Vec<u64>) -> Arc<Self> {
        Arc::new(Self {
            to: to.downgrade(),
            far,
            drop_resolves: AtomicBool::new(false),
            dropped: Mutex::new(Vec::new()),
            calls: Mutex::new(Vec::new()),
        })
    }
    fn to(&self) -> Engine {
        self.to.upgrade().expect("the other engine is open")
    }
    fn note(&self, c: &'static str) {
        self.calls.lock().unwrap().push(c);
    }
    fn count(&self, c: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|x| **x == c)
            .count()
    }
}

impl UnitParticipant for InProc {
    fn lock(
        &self,
        at: &PartRef,
        op: LockOp,
        _interrupted: &(dyn Fn() -> bool + Sync),
    ) -> PartResult<LockReply> {
        self.note("lock");
        self.to().part_lock(at, op)
    }
    fn prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<Ts> {
        self.note(if req.one_phase {
            "one_phase"
        } else {
            "prepare"
        });
        self.to().part_prepare(at, req)
    }
    fn release(&self, at: &PartRef, interrupt_only: bool) {
        self.note("release");
        self.to().part_release(at, interrupt_only);
    }
    fn resolve(&self, req: ResolveReq, done: Done<bool>) {
        self.note("resolve");
        if self.drop_resolves.load(Ordering::Acquire) {
            self.dropped.lock().unwrap().push(req);
            return;
        }
        done(self.to().part_resolve(&req).unwrap_or(false));
    }
    fn outcome(&self, req: OutcomeReq, done: Done<Option<RemoteOutcome>>) {
        self.note("outcome");
        done(self.to().anchor_outcome(&req).ok());
    }
    fn serves(&self, unit: u64) -> Option<bool> {
        Some(self.far.contains(&unit))
    }
}

/// C coordinates and holds the tenant's unit; P holds shard 2's unit.
struct Pair {
    _dc: TempDir,
    _dp: TempDir,
    c: Engine,
    p: Engine,
    to_p: Arc<InProc>,
    to_c: Arc<InProc>,
}

fn pair() -> Pair {
    let (dc, dp) = (TempDir::new("s2-c"), TempDir::new("s2-p"));
    let (c, p) = (open(&dc), open(&dp));
    let to_p = InProc::new(&p, vec![shard_unit(2), shard_unit(3)]);
    let to_c = InProc::new(&c, vec![tenant_unit()]);
    c.set_unit_participant(Some(to_p.clone()));
    c.set_remote_participant(true);
    p.set_unit_participant(Some(to_c.clone()));
    p.set_remote_participant(true);
    Pair {
        _dc: dc,
        _dp: dp,
        c,
        p,
        to_p,
        to_c,
    }
}

/// Writes rows straight into one engine (no routing: a fresh engine with
/// the switch off for the write).
fn seed(e: &Engine, rows: &[(Bytes, &str)]) {
    let on = e.remote_participant();
    e.set_remote_participant(false);
    let mut t = e.begin(TxnOptions::mariadb()).unwrap();
    for (k, v) in rows {
        t.put(k.to_vec(), b(v)).unwrap();
    }
    t.commit().unwrap().wait().unwrap();
    e.set_remote_participant(on);
}

/// The latest committed value of `k` in `e`'s own store.
fn latest(e: &Engine, k: &Bytes) -> Option<Bytes> {
    let on = e.remote_participant();
    e.set_remote_participant(false);
    let mut t = e.begin(TxnOptions::mariadb()).unwrap();
    let v = t.read_current(k).unwrap();
    t.rollback();
    e.set_remote_participant(on);
    v
}

fn settle_all(pr: &Pair) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        pr.c.resolve_cross_unit();
        pr.p.resolve_cross_unit();
        if pr.c.txn_shared().cross_unit_open() == 0 && pr.p.txn_shared().cross_unit_open() == 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "commits across nodes left open: C {} P {}",
            pr.c.txn_shared().cross_unit_open(),
            pr.p.txn_shared().cross_unit_open()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn a_transfer_across_nodes_commits_on_both() {
    let pr = pair();
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    seed(&pr.c, &[(a.clone(), "100")]);
    seed(&pr.p, &[(x.clone(), "5")]);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        t.lock_get_blocking(&a, LockRequest::for_update()).unwrap(),
        Locked::Row(Some(b("100")))
    );
    assert_eq!(
        t.lock_get_blocking(&x, LockRequest::for_update()).unwrap(),
        Locked::Row(Some(b("5")))
    );
    assert!(t.has_remote_parts());
    assert_eq!(pr.p.proxies_open(), 1);
    t.put(a.to_vec(), b("90")).unwrap();
    t.put(x.to_vec(), b("15")).unwrap();
    // Its own write is what it reads back.
    assert_eq!(
        t.lock_get_blocking(&x, LockRequest::for_update()).unwrap(),
        Locked::Row(Some(b("15")))
    );
    let ticket = t.commit().unwrap();
    let cts = ticket.cts();
    ticket.wait().unwrap();
    settle_all(&pr);
    assert_eq!(latest(&pr.c, &a), Some(b("90")));
    assert_eq!(latest(&pr.p, &x), Some(b("15")));
    // The coordinator's copy of the shard was never written.
    assert_eq!(latest(&pr.c, &x), None);
    assert_eq!(pr.to_p.count("prepare"), 1);
    assert!(pr.to_p.count("resolve") >= 1);
    assert_eq!(pr.p.proxies_open(), 0);
    // The participant's clock is past the commit (SE1608).
    assert!(pr.p.txn_shared().hlc.now() > cts);
    assert!(
        !crate::txn::has_prepare_records(&**pr.p.store(), shard_unit(2)).unwrap(),
        "the participant's prepare record is gone"
    );
}

/// A share finished on its participant puts its versions into that node's
/// overlay, and the node's commit sequence moves before the share's locks
/// go (SE2706). A locking scan there reads rows, then locks them, and reads
/// a row again only if it waited or the sequence moved: one that read a row
/// while the share was prepared and took its lock the moment the share's
/// locks went must find the sequence moved. Before: only a commit this node
/// coordinated moved it, so such a scan kept the row's old value and a
/// SERIALIZABLE transaction's two sums differed (SE2659).
#[test]
fn a_share_finished_on_its_participant_moves_that_nodes_commit_sequence_before_its_locks_go() {
    let pr = pair();
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    seed(&pr.c, &[(a.clone(), "100")]);
    seed(&pr.p, &[(x.clone(), "5")]);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.lock_get_blocking(&a, LockRequest::for_update()).unwrap();
    t.lock_get_blocking(&x, LockRequest::for_update()).unwrap();
    t.put(a.to_vec(), b("90")).unwrap();
    t.put(x.to_vec(), b("15")).unwrap();
    let before = pr.p.txn_shared().commit_seq();
    // P's commit sequence at each moment a finished commit's locks are
    // about to go there.
    let at_release = Arc::new(Mutex::new(Vec::new()));
    let (seen, weak) = (Arc::clone(&at_release), pr.p.downgrade());
    pr.p.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(move |s: CrossStage| {
            if s == CrossStage::Release
                && let Some(p) = weak.upgrade()
            {
                seen.lock().unwrap().push(p.txn_shared().commit_seq());
            }
            CrossFault::Go
        })));
    let ticket = t.commit().unwrap();
    ticket.wait().unwrap();
    settle_all(&pr);
    let seqs = at_release.lock().unwrap().clone();
    assert!(!seqs.is_empty(), "the share's locks never went on P");
    assert!(
        seqs.iter().all(|&q| q > before),
        "the share's locks went before P's commit sequence moved (sequence {seqs:?} at the releases, {before} before)"
    );
    // A row locked once they went is read as it is now.
    let mut r = pr.p.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        r.lock_get_blocking(&x, LockRequest::for_share()).unwrap(),
        Locked::Row(Some(b("15")))
    );
    r.rollback();
    assert_eq!(latest(&pr.p, &x), Some(b("15")));
}

/// Counts the entries of `unit` that finish a share (delete its prepare
/// record), as they are applied.
struct Finishes {
    unit: u64,
    n: std::sync::atomic::AtomicUsize,
}

impl crate::observe::ApplyObserver for Finishes {
    fn applied(&self, unit: crate::log::UnitId, entries: &[crate::log::LogEntry]) {
        if unit.0 != self.unit {
            return;
        }
        for e in entries {
            if crate::txn::cross_entry(unit.0, &e.data).finishes {
                self.n.fetch_add(1, Ordering::AcqRel);
            }
        }
    }
}

/// A resolution pushed again (the coordinator re-pushes every 200 ms while
/// the first is unanswered) that reaches the participant after its
/// finishing entry is durable and before the store has it. Before: the
/// participant forgot the share at durable, the second call read the
/// prepare record still in the store, loaded it again and finished the
/// share a second time (two finishing entries; a share with notes or plain
/// writes would apply them twice) (SE2347).
#[test]
fn a_resolution_pushed_again_before_the_finish_is_applied_finishes_once() {
    use crate::log::Consensus;
    let pr = pair();
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    seed(&pr.c, &[(a.clone(), "100")]);
    seed(&pr.p, &[(x.clone(), "5")]);
    let unit = crate::log::UnitId(shard_unit(2));
    let finishes = Arc::new(Finishes {
        unit: unit.0,
        n: std::sync::atomic::AtomicUsize::new(0),
    });
    pr.p.observe(finishes.clone(), u64::MAX - 1).unwrap();
    // The coordinator's own pushes are lost: the test pushes them.
    pr.to_p.drop_resolves.store(true, Ordering::Release);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        t.lock_get_blocking(&x, LockRequest::for_update()).unwrap(),
        Locked::Row(Some(b("5")))
    );
    t.put(a.to_vec(), b("90")).unwrap();
    t.put(x.to_vec(), b("15")).unwrap();
    t.commit().unwrap().wait().unwrap();
    let req = pr.to_p.dropped.lock().unwrap()[0].clone();
    // P's store now trails its log by 300 ms.
    pr.p.log().set_apply_delay_ms(300);
    let first = {
        let (p, req) = (pr.p.clone(), req.clone());
        std::thread::spawn(move || p.part_resolve(&req).unwrap())
    };
    // The finishing entry is durable and not yet in the store...
    let deadline = Instant::now() + Duration::from_secs(10);
    while pr.p.log().durable_index(unit) <= pr.p.log().applied_index(unit) {
        assert!(Instant::now() < deadline, "no finishing entry on its way");
        std::thread::sleep(Duration::from_millis(1));
    }
    // ...and the participant had a moment to drive its entry.
    let seen = Instant::now();
    while pr.p.txn_shared().cross_unit_open() > 0 && seen.elapsed() < Duration::from_millis(100) {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        pr.p.log().durable_index(unit) > pr.p.log().applied_index(unit),
        "the window closed before the second push"
    );
    // The push again.
    assert!(pr.p.part_resolve(&req).unwrap());
    assert!(first.join().unwrap());
    pr.p.log().set_apply_delay_ms(0);
    pr.to_p.drop_resolves.store(false, Ordering::Release);
    settle_all(&pr);
    // Everything P's log holds for the unit is in the store (a second
    // finishing entry would be in the group after the first).
    let deadline = Instant::now() + Duration::from_secs(10);
    while pr.p.log().applied_index(unit) < pr.p.log().proposed_index(unit) {
        assert!(Instant::now() < deadline, "P's log never applied");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(latest(&pr.p, &x), Some(b("15")));
    assert_eq!(
        finishes.n.load(Ordering::Acquire),
        1,
        "the share was finished more than once"
    );
}

/// The participant's prepare record is durable before it is in the store:
/// its log wakes waiters, then applies. A resolution that came in between
/// read the record as missing, took the share as finished, and dropped its
/// writes (the commit stood on the coordinator only). Here every group of
/// the participant's log reaches its store 300 ms after it is durable.
/// Before: P kept "5", with no prepare record left and its clock below the
/// commit.
#[test]
fn a_share_prepared_but_not_yet_in_the_store_still_commits() {
    let pr = pair();
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    seed(&pr.c, &[(a.clone(), "100")]);
    seed(&pr.p, &[(x.clone(), "5")]);
    pr.p.log().set_apply_delay_ms(300);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        t.lock_get_blocking(&x, LockRequest::for_update()).unwrap(),
        Locked::Row(Some(b("5")))
    );
    t.put(a.to_vec(), b("90")).unwrap();
    t.put(x.to_vec(), b("15")).unwrap();
    let ticket = t.commit().unwrap();
    let cts = ticket.cts();
    ticket.wait().unwrap();
    settle_all(&pr);
    pr.p.log().set_apply_delay_ms(0);
    assert_eq!(latest(&pr.c, &a), Some(b("90")));
    assert_eq!(latest(&pr.p, &x), Some(b("15")));
    assert_eq!(pr.to_p.count("prepare"), 1);
    assert!(pr.p.txn_shared().hlc.now() > cts);
    let deadline = Instant::now() + Duration::from_secs(10);
    while crate::txn::has_prepare_records(&**pr.p.store(), shard_unit(2)).unwrap() {
        assert!(Instant::now() < deadline, "the prepare record stayed");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn two_units_on_one_participant_node_prepare_into_one_entry() {
    // Shards 2 and 3 are both P's: the coordinator prepares both there;
    // P keeps one participant entry for the two (before SE1628's fix the
    // second prepare was refused).
    let pr = pair();
    let (a, x, z) = (key_in(0, "a"), key_in(2, "x"), key_in(3, "z"));
    seed(&pr.c, &[(a.clone(), "100")]);
    seed(&pr.p, &[(x.clone(), "5"), (z.clone(), "7")]);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    for k in [&a, &x, &z] {
        t.lock_get_blocking(k, LockRequest::for_update()).unwrap();
    }
    assert_eq!(pr.p.proxies_open(), 2);
    t.put(a.to_vec(), b("80")).unwrap();
    t.put(x.to_vec(), b("15")).unwrap();
    t.put(z.to_vec(), b("17")).unwrap();
    t.commit().unwrap().wait().unwrap();
    assert_eq!(pr.to_p.count("prepare"), 2);
    settle_all(&pr);
    assert_eq!(latest(&pr.c, &a), Some(b("80")));
    assert_eq!(latest(&pr.p, &x), Some(b("15")));
    assert_eq!(latest(&pr.p, &z), Some(b("17")));
    assert_eq!(pr.p.proxies_open(), 0);
    // Both units' locks are free again.
    pr.p.set_remote_participant(false);
    let mut local = pr.p.begin(TxnOptions::mariadb()).unwrap();
    let nowait = LockRequest {
        wait: Wait::NoWait,
        ..LockRequest::for_update()
    };
    for k in [&x, &z] {
        local.lock_get_blocking(k, nowait).unwrap();
    }
    local.rollback();
    for u in [shard_unit(2), shard_unit(3)] {
        assert!(!crate::txn::has_prepare_records(&**pr.p.store(), u).unwrap());
    }
}

#[test]
fn a_write_to_one_unit_elsewhere_commits_there_alone() {
    let pr = pair();
    let x = key_in(2, "x");
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.put(x.to_vec(), b("7")).unwrap();
    let ticket = t.commit().unwrap();
    let cts = ticket.cts();
    assert_eq!(pr.to_p.count("one_phase"), 1);
    assert_eq!(pr.to_p.count("prepare"), 0);
    assert_eq!(latest(&pr.p, &x), Some(b("7")));
    // The coordinator's next view sees it.
    assert!(pr.c.txn_shared().visible_ts() >= cts);
    assert_eq!(pr.p.proxies_open(), 0);
    assert_eq!(pr.c.txn_shared().cross_unit_open(), 0);
}

#[test]
fn a_lock_held_on_the_participant_makes_the_coordinator_wait_there() {
    let pr = pair();
    let x = key_in(2, "x");
    seed(&pr.p, &[(x.clone(), "1")]);
    // A local transaction on P holds the row.
    pr.p.set_remote_participant(false);
    let mut local = pr.p.begin(TxnOptions::mariadb()).unwrap();
    local.lock_blocking(&x, LockRequest::for_update()).unwrap();
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    let nowait = LockRequest {
        wait: Wait::NoWait,
        ..LockRequest::for_update()
    };
    let e = t.lock_get_blocking(&x, nowait).unwrap_err();
    assert_eq!(crate::txn::errors::errno(&e), Some(1205), "{e}");
    // Only the statement failed.
    assert!(t.state().is_open);
    local.put(x.to_vec(), b("2")).unwrap();
    local.commit().unwrap().wait().unwrap();
    pr.p.set_remote_participant(true);
    assert_eq!(
        t.lock_get_blocking(&x, LockRequest::for_update()).unwrap(),
        Locked::Row(Some(b("2")))
    );
    t.rollback();
    assert_eq!(pr.p.proxies_open(), 0);
}

#[test]
fn a_rollback_releases_the_participants_locks() {
    let pr = pair();
    let x = key_in(2, "x");
    seed(&pr.p, &[(x.clone(), "1")]);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.lock_get_blocking(&x, LockRequest::for_update()).unwrap();
    t.put(x.to_vec(), b("9")).unwrap();
    assert_eq!(pr.p.proxies_open(), 1);
    t.rollback();
    assert_eq!(pr.p.proxies_open(), 0);
    pr.p.set_remote_participant(false);
    let mut local = pr.p.begin(TxnOptions::mariadb()).unwrap();
    let nowait = LockRequest {
        wait: Wait::NoWait,
        ..LockRequest::for_update()
    };
    assert_eq!(
        local.lock_get_blocking(&x, nowait).unwrap(),
        Locked::Row(Some(b("1")))
    );
    local.rollback();
}

#[test]
fn a_lost_resolution_is_finished_from_the_anchors_outcome() {
    let pr = pair();
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    pr.to_p.drop_resolves.store(true, Ordering::Release);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.put(a.to_vec(), b("1")).unwrap();
    t.put(x.to_vec(), b("2")).unwrap();
    t.commit().unwrap().wait().unwrap();
    assert_eq!(latest(&pr.c, &a), Some(b("1")));
    // Prepared on P, its resolution lost: P asks the anchor's leader once
    // the coordinator stays silent, and finishes it.
    let deadline = Instant::now() + Duration::from_secs(10);
    while latest(&pr.p, &x).is_none() {
        assert!(Instant::now() < deadline, "the participant never finished");
        pr.p.resolve_cross_unit();
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(latest(&pr.p, &x), Some(b("2")));
    assert!(pr.to_c.count("outcome") >= 1);
    // The anchor's record goes once a push gets through.
    pr.to_p.drop_resolves.store(false, Ordering::Release);
    settle_all(&pr);
}

#[test]
fn a_coordinator_lost_after_the_prepare_aborts_the_participant() {
    let pr = pair();
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    seed(&pr.p, &[(x.clone(), "old")]);
    pr.c.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(|s: CrossStage| match s {
            CrossStage::Prepared => CrossFault::CoordinatorLost,
            _ => CrossFault::Go,
        })));
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.put(a.to_vec(), b("1")).unwrap();
    t.put(x.to_vec(), b("new")).unwrap();
    assert!(t.commit().is_err());
    pr.c.txn_shared().set_cross_unit_faults(None);
    pr.c.txn_shared().set_cross_unit_stale_ms(1);
    settle_all(&pr);
    assert_eq!(latest(&pr.p, &x), Some(b("old")));
    assert_eq!(latest(&pr.c, &a), None);
    // The participant's row is free again.
    pr.p.set_remote_participant(false);
    let mut local = pr.p.begin(TxnOptions::mariadb()).unwrap();
    let nowait = LockRequest {
        wait: Wait::NoWait,
        ..LockRequest::for_update()
    };
    local.lock_get_blocking(&x, nowait).unwrap();
    local.rollback();
}

#[test]
fn a_silent_coordinators_proxy_is_rolled_back_and_its_transaction_ends() {
    let pr = pair();
    let x = key_in(2, "x");
    seed(&pr.p, &[(x.clone(), "1")]);
    pr.p.txn_shared().set_cross_unit_stale_ms(1);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.lock_get_blocking(&x, LockRequest::for_update()).unwrap();
    assert_eq!(pr.p.proxies_open(), 1);
    // The sweep looks once a second.
    std::thread::sleep(Duration::from_millis(1_100));
    pr.p.resolve_cross_unit();
    assert_eq!(pr.p.proxies_open(), 0);
    // Its locks are gone: the next request ends the transaction (1213)
    // rather than making a new proxy.
    let e = t
        .lock_get_blocking(&key_in(2, "y"), LockRequest::for_update())
        .unwrap_err();
    assert_eq!(crate::txn::errors::errno(&e), Some(1213), "{e}");
    assert!(!t.state().is_open);
    assert_eq!(pr.p.proxies_open(), 0);
}

#[test]
fn the_anchor_aborts_a_transaction_nobody_coordinates() {
    let pr = pair();
    let req = OutcomeReq {
        tenant: TENANT,
        anchor: tenant_unit(),
        txid: 12_345,
    };
    assert_eq!(pr.c.anchor_outcome(&req).unwrap(), RemoteOutcome::Aborted);
    assert_eq!(pr.c.anchor_outcome(&req).unwrap(), RemoteOutcome::Aborted);
    settle_all(&pr);
}

#[test]
fn a_request_outside_the_tenant_is_refused() {
    let pr = pair();
    let at = PartRef {
        unit: shard_unit(2),
        tenant: TENANT + 1,
        gtxn: crate::locks::GlobalTxn {
            node: 1,
            id: 1,
            start: Ts(1),
        },
        coord_epoch: 0,
        opts: TxnOptions::mariadb().with_isolation(Isolation::RepeatableRead),
        view: None,
        stmt: 1,
        opened: false,
    };
    let e =
        pr.p.part_lock(
            &at,
            LockOp::Get {
                key: key_in(2, "x"),
                req: LockRequest::for_update(),
            },
        )
        .unwrap_err();
    assert!(e.ends_txn);
    assert_eq!(pr.p.proxies_open(), 0);
}

// ----- sessions on any node (SE1628): a coordinator leading none of its units

/// Routes each unit to the engine owning it, from any of the three engines
/// (the gateway's `PeerParticipant` routes by the unit's leader the same
/// way, this node included).
struct Router {
    me: usize,
    owners: Vec<(u64, usize)>,
    engines: Mutex<Vec<WeakEngine>>,
    calls: Mutex<Vec<&'static str>>,
}

impl Router {
    fn owner(&self, unit: u64) -> Option<usize> {
        self.owners
            .iter()
            .find(|(u, _)| *u == unit)
            .map(|(_, o)| *o)
    }
    fn to(&self, unit: u64) -> Engine {
        let o = self.owner(unit).expect("an owned unit");
        self.engines.lock().unwrap()[o]
            .upgrade()
            .expect("the owner is open")
    }
    fn count(&self, c: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|x| **x == c)
            .count()
    }
}

impl UnitParticipant for Router {
    fn lock(
        &self,
        at: &PartRef,
        op: LockOp,
        _interrupted: &(dyn Fn() -> bool + Sync),
    ) -> PartResult<LockReply> {
        self.to(at.unit).part_lock(at, op)
    }
    fn prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<Ts> {
        self.calls.lock().unwrap().push(if req.one_phase {
            "one_phase"
        } else {
            "prepare"
        });
        self.to(at.unit).part_prepare(at, req)
    }
    fn commit(&self, at: &PartRef, req: &PrepareReq, others: &[OtherShare]) -> PartResult<Ts> {
        self.calls.lock().unwrap().push("commit");
        self.to(at.unit).part_commit(at, req, others)
    }
    fn release(&self, at: &PartRef, interrupt_only: bool) {
        self.to(at.unit).part_release(at, interrupt_only);
    }
    fn resolve(&self, req: ResolveReq, done: Done<bool>) {
        done(self.to(req.unit).part_resolve(&req).unwrap_or(false));
    }
    fn outcome(&self, req: OutcomeReq, done: Done<Option<RemoteOutcome>>) {
        done(self.to(req.anchor).anchor_outcome(&req).ok());
    }
    fn serves(&self, unit: u64) -> Option<bool> {
        Some(self.owner(unit).is_some_and(|o| o != self.me))
    }
}

/// C (0) owns the tenant's unit, P (1) shards 2 and 3, D (2) shard 4: D's
/// sessions run there with sessions on any node.
struct Trio {
    _dirs: Vec<TempDir>,
    e: Vec<Engine>,
    r: Vec<Arc<Router>>,
}

fn trio() -> Trio {
    let dirs: Vec<TempDir> = ["s2-c", "s2-p", "s2-d"]
        .iter()
        .map(|n| TempDir::new(n))
        .collect();
    let e: Vec<Engine> = dirs.iter().map(open).collect();
    let owners = vec![
        (tenant_unit(), 0),
        (shard_unit(2), 1),
        (shard_unit(3), 1),
        (shard_unit(4), 2),
    ];
    let r: Vec<Arc<Router>> = (0..3)
        .map(|me| {
            Arc::new(Router {
                me,
                owners: owners.clone(),
                engines: Mutex::new(e.iter().map(Engine::downgrade).collect()),
                calls: Mutex::new(Vec::new()),
            })
        })
        .collect();
    for (x, h) in e.iter().zip(&r) {
        x.set_unit_participant(Some(h.clone()));
        x.set_remote_participant(true);
        x.set_sessions_anywhere(true);
    }
    Trio { _dirs: dirs, e, r }
}

/// Waits (up to 5 s) until `e`'s store has `k` = `v`.
fn eventually(e: &Engine, k: &Bytes, v: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let got = latest(e, k);
        if got == Some(b(v)) {
            return;
        }
        assert!(Instant::now() < deadline, "{k:?}: {got:?}, want {v}");
        e.resolve_cross_unit();
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn settle_trio(t: &Trio) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        for e in &t.e {
            e.resolve_cross_unit();
        }
        if t.e.iter().all(|e| e.txn_shared().cross_unit_open() == 0) {
            return;
        }
        assert!(Instant::now() < deadline, "commits across nodes left open");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn the_tenants_unit_is_locked_elsewhere_only_with_sessions_anywhere() {
    let t = trio();
    let (c, d) = (&t.e[0], &t.e[2]);
    let a = key_in(0, "a");
    seed(c, &[(a.clone(), "100")]);
    // Off: the tenant's unit is this node's (M7's rule), locked here.
    d.set_sessions_anywhere(false);
    assert!(!d.sessions_anywhere());
    let mut tx = d.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        tx.lock_get_blocking(&a, LockRequest::for_update()).unwrap(),
        Locked::Row(None)
    );
    assert!(!tx.has_remote_parts());
    tx.rollback();
    assert_eq!(c.proxies_open(), 0);
    // On: locked on its owner.
    d.set_sessions_anywhere(true);
    assert!(d.sessions_anywhere());
    let mut tx = d.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        tx.lock_get_blocking(&a, LockRequest::for_update()).unwrap(),
        Locked::Row(Some(b("100")))
    );
    assert!(tx.has_remote_parts());
    assert_eq!(c.proxies_open(), 1);
    tx.rollback();
    assert_eq!(c.proxies_open(), 0);
    // It needs S2.
    d.set_remote_participant(false);
    assert!(!d.sessions_anywhere());
}

#[test]
fn a_coordinator_leading_none_of_its_units_has_the_busiest_unit_commit_it() {
    let t = trio();
    let (c, p, d) = (&t.e[0], &t.e[1], &t.e[2]);
    // Keys stay prefix-free, as the engine's encodings are.
    let (a, a2, x) = (key_in(0, "a"), key_in(0, "b"), key_in(2, "x"));
    seed(c, &[(a.clone(), "100"), (a2.clone(), "1")]);
    seed(p, &[(x.clone(), "5")]);
    let mut tx = d.begin(TxnOptions::mariadb()).unwrap();
    for k in [&a, &a2, &x] {
        tx.lock_get_blocking(k, LockRequest::for_update()).unwrap();
    }
    assert_eq!(c.proxies_open(), 1);
    assert_eq!(p.proxies_open(), 1);
    tx.put(a.to_vec(), b("90")).unwrap();
    tx.put(a2.to_vec(), b("2")).unwrap();
    tx.put(x.to_vec(), b("15")).unwrap();
    let ticket = tx.commit().unwrap();
    let cts = ticket.cts();
    ticket.wait().unwrap();
    // The tenant's unit (two writes) coordinated it from C; C prepared
    // shard 2 on P.
    assert_eq!(t.r[2].count("commit"), 1);
    assert_eq!(t.r[0].count("prepare"), 1);
    assert_eq!(t.r[2].count("prepare"), 0);
    assert!(d.txn_shared().visible_ts() >= cts);
    settle_trio(&t);
    eventually(c, &a, "90");
    assert_eq!(latest(c, &a2), Some(b("2")));
    assert_eq!(latest(p, &x), Some(b("15")));
    assert_eq!(c.proxies_open() + p.proxies_open(), 0);
    assert_eq!(latest(d, &a), None);
    assert!(!crate::txn::has_prepare_records(&**p.store(), shard_unit(2)).unwrap());
}

#[test]
fn a_delegated_commit_prepares_another_unit_on_its_own_node_too() {
    let t = trio();
    let (c, p, d) = (&t.e[0], &t.e[1], &t.e[2]);
    let (a, x, y, z) = (
        key_in(0, "a"),
        key_in(2, "x"),
        key_in(2, "y"),
        key_in(3, "z"),
    );
    let mut tx = d.begin(TxnOptions::mariadb()).unwrap();
    tx.put(a.to_vec(), b("1")).unwrap();
    tx.put(x.to_vec(), b("2")).unwrap();
    tx.put(y.to_vec(), b("3")).unwrap();
    tx.put(z.to_vec(), b("4")).unwrap();
    tx.commit().unwrap().wait().unwrap();
    // Shard 2 (two writes) anchored on P; shard 3's share joined it there
    // (its proxy is P's too) and the tenant's unit (C) was prepared from P.
    assert_eq!(t.r[2].count("commit"), 1);
    assert_eq!(t.r[1].count("prepare"), 1);
    settle_trio(&t);
    assert_eq!(latest(c, &a), Some(b("1")));
    assert_eq!(latest(p, &y), Some(b("3")));
    assert_eq!(latest(p, &z), Some(b("4")));
    assert_eq!(c.proxies_open() + p.proxies_open(), 0);
}

#[test]
fn a_delegated_commit_that_fails_rolls_every_part_back() {
    let t = trio();
    let (c, p, d) = (&t.e[0], &t.e[1], &t.e[2]);
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    seed(c, &[(a.clone(), "100")]);
    seed(p, &[(x.clone(), "5")]);
    let mut tx = d.begin(TxnOptions::mariadb()).unwrap();
    tx.put(a.to_vec(), b("90")).unwrap();
    tx.put(x.to_vec(), b("15")).unwrap();
    // Shard 2's proxy goes away (its coordinator looked silent): the
    // anchor's prepare of it fails, and the commit with it.
    p.txn_shared().set_cross_unit_stale_ms(1);
    std::thread::sleep(Duration::from_millis(1_100));
    p.resolve_cross_unit();
    assert_eq!(p.proxies_open(), 0);
    let e = tx.commit().unwrap_err();
    assert_eq!(crate::txn::errors::errno(&e), Some(1213), "{e}");
    settle_trio(&t);
    assert_eq!(latest(c, &a), Some(b("100")));
    assert_eq!(latest(p, &x), Some(b("5")));
    assert_eq!(c.proxies_open() + p.proxies_open(), 0);
}

/// A writer of `k` on `e` gets its lock at once (`NOWAIT`), seeing `v`.
fn lock_free_now(e: &Engine, k: &Bytes, v: &str) {
    let mut w = e.begin(TxnOptions::mariadb()).unwrap();
    let nowait = LockRequest {
        wait: Wait::NoWait,
        ..LockRequest::for_update()
    };
    match w.lock_get_blocking(k, nowait) {
        Ok(got) => assert_eq!(got, Locked::Row(Some(b(v)))),
        Err(e) => panic!("the row's lock is still held: {e}"),
    }
    w.rollback();
}

/// SE2035: a transaction that share-locks a row of a unit led here (a
/// foreign key's parent) and writes only a unit led elsewhere commits there
/// alone, and its lock here goes with the commit. Before, the coordinator's
/// own lock stayed for good, and the next writer of the row waited for its
/// lock wait timeout (1205).
#[test]
fn a_one_phase_commit_elsewhere_releases_the_coordinators_own_locks() {
    let pr = pair();
    let (parent, child) = (key_in(0, "p"), key_in(2, "c"));
    seed(&pr.c, &[(parent.clone(), "parent")]);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        t.lock_get_blocking(&parent, LockRequest::for_share())
            .unwrap(),
        Locked::Row(Some(b("parent")))
    );
    t.put(child.to_vec(), b("child")).unwrap();
    let id = t.id;
    assert!(pr.c.txn_shared().locks().held_by(id) > 0);
    t.commit().unwrap().wait().unwrap();
    assert_eq!(pr.to_p.count("one_phase"), 1);
    assert_eq!(latest(&pr.p, &child), Some(b("child")));
    assert_eq!(
        pr.c.txn_shared().locks().held_by(id),
        0,
        "the committed transaction still holds locks on its coordinator"
    );
    lock_free_now(&pr.c, &parent, "parent");
    assert_eq!(pr.p.proxies_open(), 0);
}

/// SE2035: the same with sessions on any node, when the coordinator leads
/// none of the units it writes and the busiest one's leader commits it
/// (SE1628): the coordinator's lock of a row of its own shard goes too.
#[test]
fn a_delegated_commit_releases_the_coordinators_own_locks() {
    let t = trio();
    let (c, p, d) = (&t.e[0], &t.e[1], &t.e[2]);
    let (a, x, parent) = (key_in(0, "a"), key_in(2, "x"), key_in(4, "p"));
    seed(d, &[(parent.clone(), "parent")]);
    let mut tx = d.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        tx.lock_get_blocking(&parent, LockRequest::for_share())
            .unwrap(),
        Locked::Row(Some(b("parent")))
    );
    tx.put(a.to_vec(), b("1")).unwrap();
    tx.put(x.to_vec(), b("2")).unwrap();
    let id = tx.id;
    assert!(d.txn_shared().locks().held_by(id) > 0);
    tx.commit().unwrap().wait().unwrap();
    assert_eq!(t.r[2].count("commit"), 1);
    settle_trio(&t);
    eventually(c, &a, "1");
    assert_eq!(latest(p, &x), Some(b("2")));
    assert_eq!(
        d.txn_shared().locks().held_by(id),
        0,
        "the committed transaction still holds locks on its coordinator"
    );
    lock_free_now(d, &parent, "parent");
    assert_eq!(c.proxies_open() + p.proxies_open(), 0);
}

/// A physical key of `TENANT`'s `object` in `shard`.
fn okey(shard: u32, object: u32, s: &str) -> Bytes {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard,
        object,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(s.as_bytes());
    Bytes::from(k)
}

/// Runs a split step on `e`'s own log and waits until it applied.
fn split_step(e: &Engine, unit: crate::log::UnitId, cmd: &crate::shards::SplitCmd) {
    e.propose_split(unit, cmd, crate::log::Durability::Local)
        .unwrap()
        .wait_applied()
        .unwrap();
}

/// Builds and copies `spec` on `e` (the cutover not yet proposed).
fn split_build(e: &Engine, unit: crate::log::UnitId, spec: &crate::shards::SplitSpec) {
    use crate::shards::SplitCmd;
    split_step(e, unit, &SplitCmd::Build(spec.clone()));
    let mut after = Vec::new();
    while let Some((from, to)) = e.next_split_chunk(unit, &after, 1 << 20).unwrap() {
        split_step(
            e,
            unit,
            &SplitCmd::Chunk {
                job: spec.job,
                from,
                to: to.clone(),
            },
        );
        after = to;
    }
}

/// `spec`'s cutover on `e`: `Ok` once applied (a cutover held back is the
/// error).
fn split_cutover(e: &Engine, unit: crate::log::UnitId, job: u64) -> Result<()> {
    e.propose_cutover(unit, job, vec![1], 0, crate::log::Durability::Local)?
        .wait_applied()?;
    let cut = e
        .split_state(unit)
        .is_some_and(|s| s.spec.job == job && s.phase == crate::shards::Phase::Retired);
    if cut {
        Ok(())
    } else {
        Err(SprigError::new(
            SprigCode::ShardBusy,
            "the cutover applied as nothing",
        ))
    }
}

/// SE2190's limit under S2 (atomfix4): a transaction coordinated on C
/// share-locks row x of shard 2 through P's proxy, then writes y on C
/// from what it read, and commits. C's own checks look at C's maps and
/// hold C's cutovers only, so P can cut shard 2 over between C's check
/// and C's commit timestamp; a writer of x in its new shard on P then
/// commits below C's commit, though C read x before that writer changed
/// it: a read view between the two sees the writer's x without C's y.
/// C's commit must take its timestamp before P's cutover (or end with
/// 39424). C has applied the split's build (as a follower of shard 2's
/// unit would), not its cutover. The test holds C's commit latch to stop
/// the commit after its checks.
#[test]
fn a_commit_that_locked_a_row_on_a_participant_takes_its_timestamp_before_that_cutover() {
    use crate::shards::{SplitSpec, Target};
    let pr = pair();
    let tu = crate::log::UnitId(tenant_unit());
    // Object 1 split out of shard 0 into shards 2 and 3 on both nodes;
    // object 2's row y stays in shard 0.
    let ids: Vec<String> = (0..16).map(|i| format!("r{i:02}")).collect();
    let rows: Vec<(Bytes, &str)> = ids.iter().map(|i| (okey(0, 1, i), "1000")).collect();
    let y = okey(0, 2, "y");
    let first = SplitSpec {
        job: 1,
        tenant: TENANT,
        sources: vec![0],
        objects: vec![1],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    for e in [&pr.c, &pr.p] {
        let mut all = rows.clone();
        all.push((y.clone(), "1000"));
        seed(e, &all);
        let on = e.remote_participant();
        e.set_remote_participant(false);
        split_build(e, tu, &first);
        split_cutover(e, tu, 1).unwrap();
        e.set_remote_participant(on);
    }
    // x: a row of shard 2.
    let id = ids
        .iter()
        .find(|i| first.route(crate::shards::entry_hash(&okey(0, 1, i)).unwrap()) == 2)
        .unwrap();
    let x = okey(2, 1, id);
    // Shard 2 (the hash's lower half) splits into shards 6 and 7: built on
    // P, which leads it, and on C, which follows it.
    let second = SplitSpec {
        job: 2,
        tenant: TENANT,
        sources: vec![2],
        objects: Vec::new(),
        targets: vec![
            Target { lo: 0, shard: 6 },
            Target {
                lo: 1 << 62,
                shard: 7,
            },
        ],
        dist: Vec::new(),
    };
    let s2 = crate::log::UnitId(shard_unit(2));
    for e in [&pr.c, &pr.p] {
        let on = e.remote_participant();
        e.set_remote_participant(false);
        split_build(e, s2, &second);
        e.set_remote_participant(on);
    }
    let x_new = okey(second.route(crate::shards::entry_hash(&x).unwrap()), 1, id);
    // t1 on C: x FOR SHARE (on P), y FOR UPDATE (on C), y written.
    let mut t1 = pr.c.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(
        t1.lock_get_blocking(&x, LockRequest::for_share()).unwrap(),
        Locked::Row(Some(b("1000")))
    );
    assert!(t1.has_remote_parts());
    t1.lock_get_blocking(&y, LockRequest::for_update()).unwrap();
    t1.put(y.to_vec(), b("2000")).unwrap();
    let latch = pr.c.txn_shared().latch(tenant_unit());
    let held = latch.lock().unwrap();
    let committing = std::thread::spawn(move || {
        let c = t1.commit()?;
        let cts = c.cts();
        c.wait()?;
        Ok::<_, SprigError>(cts)
    });
    std::thread::sleep(Duration::from_millis(500));
    // P cuts shard 2 over while t1's commit waits, then a writer of x in
    // its new shard commits there.
    let p_local = |e: &Engine| {
        let on = e.remote_participant();
        e.set_remote_participant(false);
        let mut t2 = e.begin(TxnOptions::mariadb()).unwrap();
        assert_eq!(
            t2.lock_get_blocking(&x_new, LockRequest::for_update())
                .unwrap(),
            Locked::Row(Some(b("1000")))
        );
        t2.put(x_new.to_vec(), b("995")).unwrap();
        let c = t2.commit().unwrap();
        let cts = c.cts();
        c.wait().unwrap();
        e.set_remote_participant(on);
        cts
    };
    // The two engines' clocks run in step here only through the calls
    // between them: C's clock is raised to t2's commit, as a later commit
    // on C would be by wall time.
    let early = match split_cutover(&pr.p, s2, 2) {
        Ok(()) => {
            let cts = p_local(&pr.p);
            pr.c.txn_shared().observe(cts);
            Some(cts)
        }
        Err(err) => {
            assert!(err.retryable, "{err}");
            None
        }
    };
    drop(held);
    let t1_done = committing.join().unwrap();
    settle_all(&pr);
    let t2_cts = early.unwrap_or_else(|| {
        split_cutover(&pr.p, s2, 2).unwrap();
        p_local(&pr.p)
    });
    match t1_done {
        Ok(t1_cts) => assert!(
            t1_cts < t2_cts,
            "t1 share-locked x on P before t2 changed it, yet committed above t2 ({t1_cts:?} > {t2_cts:?}): a view at t2's timestamp sees t2's x without t1's y"
        ),
        Err(err) => {
            assert!(err.retryable, "{err}");
            assert_eq!(err.code(), Some(SprigCode::ShardMapChanged), "{err}");
        }
    }
}

/// A gate (SE2631) refusing every commit while `on`.
fn refusing(e: &Engine) -> Arc<AtomicBool> {
    let on = Arc::new(AtomicBool::new(false));
    let o = Arc::clone(&on);
    assert!(e.txn_shared().set_commit_gate(Arc::new(move |_| {
        if o.load(Ordering::SeqCst) {
            Err(sprig_common::SprigError::standard(
                1412,
                *b"HY000",
                "Table definition has changed, please retry transaction",
            ))
        } else {
            Ok(())
        }
    })));
    on
}

/// SE2631: a commit across nodes refused at its gate, after its prepare
/// was sent, aborts it there: no prepare record, lock or proxy is left on
/// the participant, and neither side's row changed.
#[test]
fn a_commit_refused_at_its_gate_after_the_prepare_leaves_nothing_on_the_participant() {
    let pr = pair();
    let refuse = refusing(&pr.c);
    let (a, x) = (key_in(0, "a"), key_in(2, "x"));
    seed(&pr.c, &[(a.clone(), "100")]);
    seed(&pr.p, &[(x.clone(), "5")]);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.lock_get_blocking(&a, LockRequest::for_update()).unwrap();
    t.lock_get_blocking(&x, LockRequest::for_update()).unwrap();
    t.put(a.to_vec(), b("90")).unwrap();
    t.put(x.to_vec(), b("15")).unwrap();
    refuse.store(true, Ordering::SeqCst);
    let Err(e) = t.commit() else {
        panic!("refused at its gate")
    };
    assert_eq!(crate::txn::errors::errno(&e), Some(1412), "{e}");
    assert_eq!(pr.to_p.count("prepare"), 1, "the prepare was sent first");
    refuse.store(false, Ordering::SeqCst);
    settle_all(&pr);
    assert_eq!(latest(&pr.c, &a), Some(b("100")));
    assert_eq!(latest(&pr.p, &x), Some(b("5")));
    assert!(
        !crate::txn::has_prepare_records(&**pr.p.store(), shard_unit(2)).unwrap(),
        "no prepare record is left on the participant"
    );
    assert_eq!(pr.p.proxies_open(), 0);
    pr.p.set_remote_participant(false);
    lock_free_now(&pr.p, &x, "5");
    pr.p.set_remote_participant(true);
    lock_free_now(&pr.c, &a, "100");
    // The next commit passes.
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.put(a.to_vec(), b("80")).unwrap();
    t.put(x.to_vec(), b("25")).unwrap();
    t.commit().unwrap().wait().unwrap();
    settle_all(&pr);
    assert_eq!(latest(&pr.p, &x), Some(b("25")));
}

/// SE2631: a commit decided on another node (one unit led there) is
/// refused at its gate before it is sent: the participant never sees it,
/// and its proxy goes.
#[test]
fn a_one_phase_commit_refused_at_its_gate_is_never_sent() {
    let pr = pair();
    let refuse = refusing(&pr.c);
    let x = key_in(2, "x");
    seed(&pr.p, &[(x.clone(), "5")]);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.lock_get_blocking(&x, LockRequest::for_update()).unwrap();
    t.put(x.to_vec(), b("7")).unwrap();
    refuse.store(true, Ordering::SeqCst);
    let Err(e) = t.commit() else {
        panic!("refused at its gate")
    };
    assert_eq!(crate::txn::errors::errno(&e), Some(1412), "{e}");
    assert_eq!(pr.to_p.count("one_phase"), 0);
    assert_eq!(latest(&pr.p, &x), Some(b("5")));
    assert_eq!(pr.p.proxies_open(), 0);
    pr.p.set_remote_participant(false);
    lock_free_now(&pr.p, &x, "5");
}

/// A gate (SE2631) recording the transaction id of every call.
fn recording(e: &Engine) -> Arc<Mutex<Vec<crate::locks::TxnId>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    assert!(e.txn_shared().set_commit_gate(Arc::new(move |t| {
        s.lock().unwrap().push(t);
        Ok(())
    })));
    seen
}

/// SE2631: every path a commit that writes takes passes its gate exactly
/// once, with the id of the transaction committed (`Txn::id`, what the
/// gateway keys its hand-over by): a local commit of one unit (batched
/// and not), across units led here (both protocols), one unit led
/// elsewhere (one-phase), across nodes, and coordinated elsewhere.
#[test]
fn every_commit_path_passes_its_gate_once_with_its_own_id() {
    use crate::locks::TxnId as Id;
    let check = |seen: &Arc<Mutex<Vec<Id>>>, id: Id, path: &str| {
        let got = std::mem::take(&mut *seen.lock().unwrap());
        assert_eq!(got, vec![id], "{path}: the gate's calls");
    };
    let pr = pair();
    let seen = recording(&pr.c);
    let (a, a1, x) = (key_in(0, "a"), key_in(1, "a"), key_in(2, "x"));
    for batching in [false, true] {
        pr.c.txn_shared().set_commit_batching(batching);
        let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
        t.put(a.to_vec(), b("1")).unwrap();
        let id = t.id();
        t.commit().unwrap().wait().unwrap();
        check(&seen, id, if batching { "local, batched" } else { "local" });
    }
    for wait in [false, true] {
        pr.c.txn_shared().set_cross_unit_wait(wait);
        let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
        t.put(a.to_vec(), b("2")).unwrap();
        t.put(a1.to_vec(), b("2")).unwrap();
        let id = t.id();
        t.commit().unwrap().wait().unwrap();
        check(
            &seen,
            id,
            if wait {
                "across units, waiting"
            } else {
                "across units"
            },
        );
    }
    pr.c.txn_shared().set_cross_unit_wait(false);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.put(x.to_vec(), b("3")).unwrap();
    let id = t.id();
    t.commit().unwrap().wait().unwrap();
    check(&seen, id, "one unit elsewhere");
    assert_eq!(pr.to_p.count("one_phase"), 1);
    let mut t = pr.c.begin(TxnOptions::mariadb()).unwrap();
    t.put(a.to_vec(), b("4")).unwrap();
    t.put(x.to_vec(), b("4")).unwrap();
    let id = t.id();
    t.commit().unwrap().wait().unwrap();
    check(&seen, id, "across nodes");
    assert_eq!(pr.to_p.count("prepare"), 1);
    settle_all(&pr);
    // Coordinated elsewhere: D leads none of its units.
    let tr = trio();
    let (c, p, d) = (&tr.e[0], &tr.e[1], &tr.e[2]);
    let seen = recording(d);
    let (a, a2, x) = (key_in(0, "a"), key_in(0, "b"), key_in(2, "x"));
    seed(c, &[(a.clone(), "100"), (a2.clone(), "1")]);
    seed(p, &[(x.clone(), "5")]);
    let mut tx = d.begin(TxnOptions::mariadb()).unwrap();
    for k in [&a, &a2, &x] {
        tx.lock_get_blocking(k, LockRequest::for_update()).unwrap();
    }
    tx.put(a.to_vec(), b("90")).unwrap();
    tx.put(a2.to_vec(), b("2")).unwrap();
    tx.put(x.to_vec(), b("15")).unwrap();
    let id = tx.id();
    tx.commit().unwrap().wait().unwrap();
    assert_eq!(tr.r[2].count("commit"), 1, "coordinated elsewhere");
    check(&seen, id, "coordinated elsewhere");
    settle_trio(&tr);
}
