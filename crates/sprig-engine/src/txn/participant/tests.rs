//! The remote participant (S2) between two engines in one process: the
//! coordinator's engine routes a shard unit to the other engine through an
//! in-process [`UnitParticipant`], the way the gateway's `UnitPeer` does.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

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
/// it is installed on. `drop_resolves` loses every resolution on the way.
struct InProc {
    to: WeakEngine,
    far: Vec<u64>,
    drop_resolves: AtomicBool,
    calls: Mutex<Vec<&'static str>>,
}

impl InProc {
    fn new(to: &Engine, far: Vec<u64>) -> Arc<Self> {
        Arc::new(Self {
            to: to.downgrade(),
            far,
            drop_resolves: AtomicBool::new(false),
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
