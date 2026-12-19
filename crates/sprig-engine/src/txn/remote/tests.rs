//! Reads at a timestamp on a unit's leader (`Engine::read_at_keys`,
//! `Engine::read_at_scan`) and a transaction routing a shard's snapshot
//! reads through a [`UnitReader`] (seam S3).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::*;
use crate::config::{EngineConfig, StoreKind};
use crate::keys::{KeyPrefix, kind};
use crate::log::SyncMode;
use crate::testutil::TempDir;
use crate::txn::{CrossFault, CrossStage, ReadMode};
use crate::{Engine, Ts};

const TENANT: u64 = 7;

fn open_with(dir: &TempDir, replicated: bool) -> Engine {
    let mut c = EngineConfig::new(dir.path());
    c.store = StoreKind::Mem;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 64;
    c.replicated = replicated;
    Engine::open(c).unwrap()
}

fn open(dir: &TempDir) -> Engine {
    open_with(dir, false)
}

/// A physical key of `TENANT`'s table 1 in shard `shard` (2 and up: a unit
/// of its own).
fn key_in(tenant: u64, shard: u32, s: &str) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(s.as_bytes());
    k
}

fn key(s: &str) -> Vec<u8> {
    key_in(TENANT, 2, s)
}

fn shard_unit() -> u64 {
    crate::shards::shard_unit(TENANT, 2).unwrap().0
}

fn shard_range() -> KeyRange {
    crate::keys::shard_range(TENANT, 2)
}

fn put(e: &Engine, rows: &[(&[u8], Option<&str>)]) {
    let mut t = e.begin(TxnOptions::mariadb()).unwrap();
    for (k, v) in rows {
        match v {
            Some(v) => t
                .put(k.to_vec(), Bytes::copy_from_slice(v.as_bytes()))
                .unwrap(),
            None => t.delete(k.to_vec()).unwrap(),
        }
    }
    t.commit().unwrap().wait().unwrap();
}

fn at(rts: Ts) -> ReadAt {
    ReadAt {
        unit: shard_unit(),
        tenant: TENANT,
        txn: 1,
        isolation: Isolation::RepeatableRead,
        rts,
        uncertainty_limit: Ts(0),
        observed: Ts(0),
    }
}

fn rows<T: std::fmt::Debug>(r: RemoteRead<T>) -> T {
    match r.outcome {
        ReadOutcome::Rows(x) => x,
        ReadOutcome::Uncertain(u) => panic!("uncertain at {}", u.ts.0),
    }
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn scan_all(e: &Engine, at: &ReadAt, reverse: bool, limit: usize) -> (Vec<(Bytes, Bytes)>, usize) {
    let range = shard_range();
    let mut out = Vec::new();
    let mut resume: Option<Bytes> = None;
    let mut pages = 0;
    loop {
        let req = ScanReq {
            range: &range,
            reverse,
            limit,
            resume_after: resume.as_deref(),
            keys_only: false,
            filter: None,
        };
        let page = rows(e.read_at_scan(at, &req).unwrap());
        pages += 1;
        out.extend(page.rows);
        if !page.more {
            return (out, pages);
        }
        resume = page.resume;
    }
}

#[test]
fn a_read_sees_the_unit_as_of_its_timestamp() {
    let dir = TempDir::new("readat-ts");
    let e = open(&dir);
    put(&e, &[(&key("a"), Some("1")), (&key("b"), Some("1"))]);
    let ts1 = e.txn_shared().visible_ts();
    put(
        &e,
        &[
            (&key("a"), Some("2")),
            (&key("b"), None),
            (&key("c"), Some("2")),
        ],
    );
    let ts2 = e.txn_shared().visible_ts();
    assert!(ts2 > ts1);

    let ka = key("a");
    let kb = key("b");
    let kc = key("c");
    let ks: Vec<&[u8]> = vec![&ka, &kb, &kc];
    assert_eq!(
        rows(e.read_at_keys(&at(ts1), &ks).unwrap()),
        vec![Some(b("1")), Some(b("1")), None]
    );
    assert_eq!(
        rows(e.read_at_keys(&at(ts2), &ks).unwrap()),
        vec![Some(b("2")), None, Some(b("2"))]
    );
    let (old, _) = scan_all(&e, &at(ts1), false, 0);
    assert_eq!(
        old,
        vec![
            (Bytes::from(ka.clone()), b("1")),
            (Bytes::from(kb.clone()), b("1"))
        ]
    );
    let (new, _) = scan_all(&e, &at(ts2), true, 0);
    assert_eq!(
        new,
        vec![(Bytes::from(kc), b("2")), (Bytes::from(ka), b("2"))]
    );
}

#[test]
fn scans_page_in_key_order_both_ways() {
    let dir = TempDir::new("readat-page");
    let e = open(&dir);
    let ks: Vec<Vec<u8>> = (0..10).map(|i| key(&format!("k{i:02}"))).collect();
    let rows_in: Vec<(&[u8], Option<&str>)> =
        ks.iter().map(|k| (k.as_slice(), Some("v"))).collect();
    put(&e, &rows_in);
    let rts = e.txn_shared().visible_ts();
    let (fwd, pages) = scan_all(&e, &at(rts), false, 3);
    assert_eq!(pages, 4, "3 + 3 + 3 + 1");
    assert_eq!(fwd.iter().map(|(k, _)| k.to_vec()).collect::<Vec<_>>(), ks);
    let (rev, _) = scan_all(&e, &at(rts), true, 4);
    let mut want = ks.clone();
    want.reverse();
    assert_eq!(
        rev.iter().map(|(k, _)| k.to_vec()).collect::<Vec<_>>(),
        want
    );
    // Keys only.
    let range = shard_range();
    let page = rows(
        e.read_at_scan(
            &at(rts),
            &ScanReq {
                range: &range,
                reverse: false,
                limit: 2,
                resume_after: None,
                keys_only: true,
                filter: None,
            },
        )
        .unwrap(),
    );
    assert_eq!(page.rows.len(), 2);
    assert!(page.rows.iter().all(|(_, v)| v.is_empty()));
    assert!(page.more);
    assert_eq!(page.resume.as_deref(), Some(ks[1].as_slice()));
}

#[test]
fn a_version_inside_the_window_answers_uncertain() {
    let dir = TempDir::new("readat-unc");
    let e = open(&dir);
    put(&e, &[(&key("a"), Some("1")), (&key("b"), Some("1"))]);
    let ts1 = e.txn_shared().visible_ts();
    put(&e, &[(&key("a"), Some("2"))]);
    let ts2 = e.txn_shared().visible_ts();
    put(&e, &[(&key("b"), None)]);
    let ts3 = e.txn_shared().visible_ts();
    let ka = key("a");
    let kb = key("b");

    // A window that holds the second commit only.
    let mut w = at(ts1);
    w.uncertainty_limit = ts2;
    match e.read_at_keys(&w, &[&ka]).unwrap().outcome {
        ReadOutcome::Uncertain(u) => {
            assert_eq!(u.ts, ts2);
            assert_eq!(u.key, ka);
        }
        ReadOutcome::Rows(r) => panic!("expected uncertain, got {r:?}"),
    }
    // The other key has nothing in that window.
    assert_eq!(
        rows(e.read_at_keys(&w, &[&kb]).unwrap()),
        vec![Some(b("1"))]
    );
    // A delete inside the window is uncertain too, and the newest wins.
    w.uncertainty_limit = ts3;
    match e.read_at_keys(&w, &[&ka, &kb]).unwrap().outcome {
        ReadOutcome::Uncertain(u) => assert_eq!(u.ts, ts3),
        ReadOutcome::Rows(r) => panic!("expected uncertain, got {r:?}"),
    }
    let range = shard_range();
    let req = ScanReq {
        range: &range,
        reverse: false,
        limit: 0,
        resume_after: None,
        keys_only: false,
        filter: None,
    };
    match e.read_at_scan(&w, &req).unwrap().outcome {
        ReadOutcome::Uncertain(u) => assert_eq!(u.ts, ts3),
        ReadOutcome::Rows(r) => panic!("expected uncertain, got {r:?}"),
    }
    // A limit at or below rts is no window.
    w.uncertainty_limit = ts1;
    assert_eq!(rows(e.read_at_scan(&w, &req).unwrap()).rows.len(), 2);
    // The typed error a coordinator gets.
    let err = uncertain_error(Uncertain { ts: ts2, key: ka });
    assert_eq!(crate::txn::errors::errno(&err), Some(1213));
    assert_eq!(uncertain_of(&err).map(|u| u.ts), Some(ts2));
    assert!(uncertain_of(&crate::txn::errors::deadlock()).is_none());
}

#[test]
fn the_timestamp_cache_puts_later_commits_above_the_read() {
    let dir = TempDir::new("readat-cache");
    let e = open(&dir);
    let ahead = Ts::from_parts(e.txn_shared().hlc.physical_ms() + 5_000, 0);
    let ka = key("a");
    let r = e.read_at_keys(&at(ahead), &[&ka]).unwrap();
    assert!(
        r.observed >= ahead,
        "the observed timestamp covers the read"
    );
    assert_eq!(rows(r), vec![None]);
    let mut t = e.begin(TxnOptions::mariadb()).unwrap();
    t.put(ka.clone(), b("1")).unwrap();
    let cts = t.commit().unwrap().cts();
    assert!(cts > ahead, "a commit after the read is above it");
    // And a read at that timestamp never sees the commit.
    assert_eq!(
        rows(e.read_at_keys(&at(ahead), &[&ka]).unwrap()),
        vec![None]
    );
}

#[test]
fn a_read_waits_for_a_commit_in_flight_at_or_below_its_timestamp() {
    let dir = TempDir::new("readat-wait");
    let e = open(&dir);
    // A commit across units held after its commit point took its
    // timestamp, before it is published.
    let (reached_tx, reached_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let reached = Mutex::new(reached_tx);
    let go = Mutex::new(go_rx);
    let held = AtomicBool::new(false);
    e.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(move |s| {
            if s == CrossStage::CommitPoint && !held.swap(true, Ordering::AcqRel) {
                let _ = reached.lock().unwrap().send(());
                let _ = go.lock().unwrap().recv_timeout(Duration::from_secs(10));
            }
            CrossFault::Go
        })));
    let ka = key("a");
    let other = key_in(TENANT + 1, 0, "b");
    let writer = {
        let e = e.clone();
        let (ka, other) = (ka.clone(), other.clone());
        std::thread::spawn(move || put(&e, &[(&ka, Some("1")), (&other, Some("1"))]))
    };
    reached_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let rts = e.txn_shared().now();
    let done = Arc::new(AtomicUsize::new(0));
    let reader = {
        let e = e.clone();
        let ka = ka.clone();
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let r = e.read_at_keys(&at(rts), &[&ka]).unwrap();
            done.store(1, Ordering::Release);
            r
        })
    };
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(
        done.load(Ordering::Acquire),
        0,
        "the read waits for the commit"
    );
    go_tx.send(()).unwrap();
    let r = reader.join().unwrap();
    writer.join().unwrap();
    e.txn_shared().set_cross_unit_faults(None);
    assert!(
        r.waited >= Duration::from_millis(100),
        "waited {:?}",
        r.waited
    );
    assert_eq!(rows(r), vec![Some(b("1"))], "and then sees it");
}

#[test]
fn a_node_that_does_not_lead_the_unit_refuses() {
    let dir = TempDir::new("readat-led");
    let e = open_with(&dir, true);
    let ka = key("a");
    let err = e
        .read_at_keys(&at(e.txn_shared().visible_ts()), &[&ka])
        .unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved));
    assert!(err.retryable);
    // Led here: served (nothing written yet).
    let _ = e.lead(UnitId(shard_unit()));
    let r = e
        .read_at_keys(&at(e.txn_shared().visible_ts()), &[&ka])
        .unwrap();
    assert_eq!(rows(r), vec![None]);
}

#[test]
fn routing_needs_the_switch_a_reader_and_a_shard_led_elsewhere() {
    struct Never;
    impl UnitReader for Never {
        fn get(&self, _: &ReadAt, _: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
            unreachable!()
        }
        fn scan(&self, _: &ReadAt, _: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
            unreachable!()
        }
    }
    let dir = TempDir::new("readat-route");
    let e = open_with(&dir, true);
    let shard = shard_unit();
    assert!(e.remote_reader_for(shard).is_none(), "off by default");
    e.set_global_snapshot(true);
    assert!(e.remote_reader_for(shard).is_none(), "no reader");
    e.set_unit_reader(Some(Arc::new(Never)));
    assert!(e.remote_reader_for(shard).is_some());
    assert!(
        e.remote_reader_for(TENANT).is_none(),
        "a tenant's own unit reads here"
    );
    let _ = e.lead(UnitId(shard));
    assert!(e.remote_reader_for(shard).is_none(), "led here");
    e.set_global_snapshot(false);
    assert!(!e.global_snapshot());
    // A one-node engine never routes.
    let dir1 = TempDir::new("readat-route1");
    let one = open(&dir1);
    one.set_global_snapshot(true);
    one.set_unit_reader(Some(Arc::new(Never)));
    assert!(one.remote_reader_for(shard).is_none());
}

/// SE2230: a reader session's statement reads a shard unit on this node's
/// copy when the installed reader says the copy is ready; anything else
/// (no reader session, a copy not ready, the tenant's own unit, a unit led
/// here) is routed as before.
#[test]
fn a_reader_session_reads_a_shard_on_a_ready_copy_here() {
    struct Copies {
        ready: AtomicBool,
        asked: AtomicUsize,
    }
    impl UnitReader for Copies {
        fn get(&self, _: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            Ok(RemoteRead {
                outcome: ReadOutcome::Rows(vec![None; keys.len()]),
                observed: Ts(0),
                waited: Duration::ZERO,
            })
        }
        fn scan(&self, _: &ReadAt, _: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
            unreachable!()
        }
        fn copy_ready(&self, _: u64) -> bool {
            self.ready.load(Ordering::Relaxed)
        }
    }
    let dir = TempDir::new("readat-copy");
    let e = open_with(&dir, true);
    let shard = shard_unit();
    let leader = Arc::new(Copies {
        ready: AtomicBool::new(true),
        asked: AtomicUsize::new(0),
    });
    let installed: Arc<dyn UnitReader> = leader.clone();
    e.set_global_snapshot(true);
    e.set_unit_reader(Some(Arc::clone(&installed)));
    let policy = || crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0);
    let routed = |e: &Engine| e.remote_reader_for(shard).unwrap();
    // Not a reader session: the leader's reader.
    assert!(Arc::ptr_eq(&routed(&e), &installed));
    // A reader session with the copy ready: the copy reader.
    let copy = crate::reads::sync_scope(policy(), || routed(&e));
    assert!(
        !Arc::ptr_eq(&copy, &installed),
        "a ready copy here is read here"
    );
    assert!(
        crate::reads::sync_scope(policy(), || e.remote_reader_for(TENANT)).is_none(),
        "a tenant's own unit reads here as before"
    );
    // The copy can't serve (this engine's replication never started): the
    // read goes to the leader's reader instead of failing.
    let ka = key("a");
    let r = crate::reads::sync_scope(policy(), || copy.get(&at(Ts(0)), &[&ka])).unwrap();
    assert_eq!(rows(r), vec![None]);
    assert_eq!(leader.asked.load(Ordering::Relaxed), 1);
    // A copy that isn't ready: the leader's reader.
    leader.ready.store(false, Ordering::Relaxed);
    let r = crate::reads::sync_scope(policy(), || routed(&e));
    assert!(Arc::ptr_eq(&r, &installed));
    // Led here: an ordinary statement isn't routed at all; a reader
    // session's statement reads through the installed reader itself, never
    // a copy reader (SE2645).
    leader.ready.store(true, Ordering::Relaxed);
    let _ = e.lead(UnitId(shard));
    assert!(e.remote_reader_for(shard).is_none());
    let led = crate::reads::sync_scope(policy(), || e.remote_reader_for(shard));
    assert!(
        led.as_ref().is_some_and(|r| Arc::ptr_eq(r, &installed)),
        "a reader session's read of a shard led here goes through the installed reader"
    );
}

/// The leader path on this engine, as the gateway's reader serves a unit
/// led here (`UnitPeer`'s route `Here`): `read_at_keys` / `read_at_scan` at
/// the view's timestamp with its window; counted. While `next` is set and
/// this engine refuses (it no longer leads), the read goes there instead,
/// as the route goes to the unit's new leader.
struct HereReader {
    e: Engine,
    next: Mutex<Option<Engine>>,
    reads: AtomicUsize,
    refused: AtomicUsize,
}

impl HereReader {
    fn new(e: &Engine) -> Arc<Self> {
        Arc::new(Self {
            e: e.clone(),
            next: Mutex::new(None),
            reads: AtomicUsize::new(0),
            refused: AtomicUsize::new(0),
        })
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }

    fn route<T>(&self, f: impl Fn(&Engine) -> Result<T>) -> Result<T> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        match f(&self.e) {
            Err(e) if e.retryable && e.code() == Some(SprigCode::ShardMoved) => {
                self.refused.fetch_add(1, Ordering::Relaxed);
                match self.next.lock().unwrap().as_ref() {
                    Some(n) => f(n),
                    None => Err(e),
                }
            }
            r => r,
        }
    }
}

impl UnitReader for HereReader {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.route(|e| e.read_at_keys(at, keys))
    }
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        self.route(|e| e.read_at_scan(at, req))
    }
}

/// An engine as a reader session's node sees it: the tenant's own unit is
/// a copy here (not led), whose read barrier answers `copy_ts`, the
/// highest version the copy applied (`Engine::follower_barrier`); every
/// other unit is the engine's own, led or not, and routed by it. It keeps
/// `hold_copy_at`'s default no-op: its store is the engine's own, so the
/// "copy" holds every version and SE2643's wait has nothing to wait for.
struct CopyHere {
    e: Engine,
    copy_ts: Ts,
}

impl CommitPath for CopyHere {
    fn store(&self) -> &dyn crate::store::SortedStore {
        CommitPath::store(&self.e)
    }
    fn shared(&self) -> &crate::txn::TxnShared {
        self.e.txn_shared()
    }
    fn propose(
        &self,
        payload: Vec<u8>,
        durability: Option<crate::log::Durability>,
    ) -> Result<crate::txn::DurableTicket> {
        CommitPath::propose(&self.e, payload, durability)
    }
    fn applied_index(&self) -> u64 {
        CommitPath::applied_index(&self.e)
    }
    fn unit_of(&self, key: &[u8]) -> u64 {
        CommitPath::unit_of(&self.e, key)
    }
    fn leader_epoch_of(&self, unit: u64) -> u64 {
        if unit == TENANT {
            0
        } else {
            CommitPath::leader_epoch_of(&self.e, unit)
        }
    }
    fn follows(&self) -> bool {
        true
    }
    fn follower_read_epoch(&self, unit: u64) -> Result<(Option<Ts>, u64)> {
        if unit == TENANT {
            Ok((Some(self.copy_ts), 0))
        } else {
            CommitPath::follower_read_epoch(&self.e, unit)
        }
    }
    fn remote_reads(&self) -> bool {
        CommitPath::remote_reads(&self.e)
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        CommitPath::remote_reader(&self.e, unit)
    }
    fn max_offset_ms(&self) -> u64 {
        CommitPath::max_offset_ms(&self.e)
    }
}

/// Waits (at most 5 s) until an ordinary read on `e` sees `key`.
fn shows(e: &Engine, key: &[u8]) {
    let t0 = std::time::Instant::now();
    loop {
        let mut t = e.begin(TxnOptions::mariadb()).unwrap();
        let got = t.get_snapshot(key).unwrap();
        t.rollback();
        if got.is_some() {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "the row never showed"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A replicated engine leading shard 2, with `rows` written into the shard
/// above `copy_ts` (on another engine, then restored here: this one has no
/// log to commit through); its reader is the leader path on itself.
fn led_with_rows_above(dir: &TempDir, rows: &[(&str, &str)]) -> (Engine, Arc<HereReader>, Ts) {
    let e = open_with(dir, true);
    let src_dir = TempDir::new("readat-ledhere-src");
    let src = open(&src_dir);
    let copy_ts = src.txn_shared().visible_ts();
    std::thread::sleep(Duration::from_millis(3));
    let ks: Vec<(Vec<u8>, &str)> = rows.iter().map(|(k, v)| (key(k), *v)).collect();
    let mut w = src.begin(TxnOptions::mariadb()).unwrap();
    for (k, v) in &ks {
        w.put(k.clone(), Bytes::copy_from_slice(v.as_bytes()))
            .unwrap();
    }
    let ticket = w.commit().unwrap();
    let row_ts = ticket.commit_ts().unwrap();
    ticket.wait().unwrap();

    // Applied to its store before it is exported: a commit's ticket is
    // durable before its versions are in the store, and a read sees them
    // earlier, from the pending overlay, so a read that shows the row
    // isn't enough (the export reads the store; it missed the rows about
    // once in 600 runs).
    let first = key(rows[0].0);
    shows(&src, &first);
    let t0 = std::time::Instant::now();
    while src.applied_max_ts() < row_ts {
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "the rows never reached the store"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let unit = UnitId(shard_unit());
    let mut buf = Vec::new();
    src.export_unit_to(unit, &mut buf).unwrap();
    e.replace_unit_from(unit, &mut buf.as_slice()).unwrap();
    let _ = e.lead(unit);
    // This node has made the rows visible, as a leader's own commits are
    // (restored rows carry the other engine's clock), and holds them.
    e.txn_shared().observe(row_ts);
    shows(&e, &first);
    assert!(
        e.txn_shared().visible_ts() >= row_ts && row_ts > copy_ts,
        "the rows are visible here, above the copy's timestamp"
    );
    e.set_global_snapshot(true);
    let reader = HereReader::new(&e);
    e.set_unit_reader(Some(Arc::clone(&reader) as Arc<dyn UnitReader>));
    (e, reader, copy_ts)
}

fn exact() -> crate::reads::ReadPolicy {
    crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0)
}

/// What a read the caller may restart gives: its rows, or (an uncertainty
/// conflict) the restart and the rows read again.
fn read_restarting<T>(t: &mut Txn, f: impl Fn(&mut Txn) -> Result<T>) -> T {
    for _ in 0..4 {
        match f(t) {
            Ok(v) => return v,
            Err(e) if uncertain_of(&e).is_some() => {
                assert!(t.restart_statement().unwrap().is_some(), "restarts: {e}");
            }
            Err(e) => panic!("read failed: {e}"),
        }
    }
    panic!("no answer after 4 restarts");
}

/// SE2645: a reader session's statement whose view a copy opened (at the
/// highest version the tenant unit's copy here applied) reads a shard led
/// here through the leader path: the rows this node committed to the shard
/// above the view restart the statement and are seen, never missed. Before
/// SE2645 the shard was read from the store at the view's timestamp and
/// the rows came back missing, with no error. An ordinary statement still
/// reads the shard led here from the store, through no reader.
#[test]
fn a_reader_sessions_view_sees_rows_a_unit_led_here_committed_above_it() {
    let dir = TempDir::new("readat-ledhere");
    let (e, reader, copy_ts) = led_with_rows_above(&dir, &[("a", "1"), ("b", "2")]);
    let path = || -> Arc<dyn CommitPath> {
        Arc::new(CopyHere {
            e: e.clone(),
            copy_ts,
        })
    };
    let own = key_in(TENANT, 0, "catalog");
    // A point read.
    let (got, limit, view) = crate::reads::sync_scope(exact(), || {
        let mut t = Txn::begin_on(path(), TxnOptions::mariadb());
        t.begin_statement();
        // The tenant's own unit first, as a statement's catalog read: the
        // view opens at the copy's timestamp.
        assert_eq!(t.get_snapshot(&own).unwrap(), None);
        assert_eq!(t.read_view(), Some(copy_ts), "the copy opened the view");
        let limit = t.uncertainty_limit();
        let v = read_restarting(&mut t, |t| t.get_snapshot(&key("a")));
        let view = t.read_view();
        t.rollback();
        (v, limit, view)
    });
    assert_eq!(
        got,
        Some(b("1")),
        "a reader's read of a unit led here missed a row committed above its view \
         (view {copy_ts:?} then {view:?}, limit {limit:?}, visible here {:?}, reader reads {})",
        e.txn_shared().visible_ts(),
        reader.reads()
    );
    assert!(reader.reads() >= 1, "read through the leader path");
    // A scan.
    let got = crate::reads::sync_scope(exact(), || {
        let mut t = Txn::begin_on(path(), TxnOptions::mariadb());
        t.begin_statement();
        assert_eq!(t.get_snapshot(&own).unwrap(), None);
        let v = read_restarting(&mut t, |t| {
            t.scan(&shard_range(), Dir::Forward, 100, ReadMode::Snapshot)
        });
        t.rollback();
        v
    });
    assert_eq!(got.len(), 2, "a reader's scan of a unit led here: {got:?}");
    // An ordinary statement (no read policy): this node's store, no reader.
    let before = reader.reads();
    let mut t = e.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(t.get_snapshot(&key("a")).unwrap(), Some(b("1")));
    t.rollback();
    assert_eq!(
        reader.reads(),
        before,
        "an ordinary read of a unit led here stays local"
    );
    e.set_unit_reader(None);
}

/// SE2645: the unit led here steps down in the middle of a reader
/// session's statement (after its first read of the unit). The next read
/// of it in the view goes through the same reader, which this engine now
/// refuses (39110, retryable, at once), so the read goes to the new leader
/// (as the gateway's route does) at the same view: the answer is the
/// rows, no stale or empty one, and nothing waits.
#[test]
fn a_reader_sessions_unit_led_here_moving_mid_statement_reads_on_its_new_leader() {
    let dir = TempDir::new("readat-ledhere-move");
    let (e, reader, copy_ts) = led_with_rows_above(&dir, &[("a", "1"), ("b", "2")]);
    // The new leader: another engine holding the same rows.
    let next_dir = TempDir::new("readat-ledhere-next");
    let next = open_with(&next_dir, true);
    let unit = UnitId(shard_unit());
    let mut buf = Vec::new();
    e.export_unit_to(unit, &mut buf).unwrap();
    next.replace_unit_from(unit, &mut buf.as_slice()).unwrap();
    let _ = next.lead(unit);
    let path: Arc<dyn CommitPath> = Arc::new(CopyHere {
        e: e.clone(),
        copy_ts,
    });
    let own = key_in(TENANT, 0, "catalog");
    let (a, b2, waited) = crate::reads::sync_scope(exact(), || {
        let mut t = Txn::begin_on(path, TxnOptions::mariadb());
        t.begin_statement();
        assert_eq!(t.get_snapshot(&own).unwrap(), None);
        let a = read_restarting(&mut t, |t| t.get_snapshot(&key("a")));
        assert_eq!(a, Some(b("1")), "the first read, on this node");
        // The leadership moves on.
        e.step_down(unit);
        *reader.next.lock().unwrap() = Some(next.clone());
        let t0 = std::time::Instant::now();
        let b2 = read_restarting(&mut t, |t| t.get_snapshot(&key("b")));
        let waited = t0.elapsed();
        t.rollback();
        (a, b2, waited)
    });
    assert_eq!(a, Some(b("1")));
    assert_eq!(b2, Some(b("2")), "read on the new leader at the view");
    assert!(
        reader.refused.load(Ordering::Relaxed) >= 1,
        "this engine refused once it no longer led"
    );
    assert!(waited < Duration::from_secs(1), "no wait: {waited:?}");
    // This engine alone, without a new leader: a typed retryable 39110 at
    // once, never rows.
    *reader.next.lock().unwrap() = None;
    let w = at(e.txn_shared().visible_ts());
    let err = reader.get(&w, &[&key("a")]).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved));
    assert!(err.retryable);
    e.set_unit_reader(None);
}

/// SE2645's cost, measured on demand (`--ignored --nocapture`), as
/// SE2599's was: a read of one key in a fresh view, 20,000 each,
/// interleaved; p50 and p99 in microseconds. A reader session's point read
/// of a unit led here, before (the plain local read: no read policy) and
/// after (a read policy in scope: through the installed reader, the leader
/// path on this engine).
#[test]
#[ignore = "a measurement, not a check"]
fn a_reader_sessions_read_of_a_unit_led_here_costs() {
    let dir = TempDir::new("readat-ledhere-cost");
    let (e, reader, _) = led_with_rows_above(&dir, &[("a", "1")]);
    let ka = key("a");
    let policy = || {
        crate::reads::ReadPolicy::new(
            crate::reads::ReadMode::Bounded {
                max_lag: Duration::from_secs(5),
            },
            Duration::ZERO,
            0,
        )
    };
    let (mut plain, mut through) = (Vec::new(), Vec::new());
    for _ in 0..20_000 {
        let t0 = std::time::Instant::now();
        let mut t = e.begin(TxnOptions::mariadb()).unwrap();
        assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("1")));
        t.rollback();
        plain.push(t0.elapsed());
        let t1 = std::time::Instant::now();
        crate::reads::sync_scope(policy(), || {
            let mut t = e.begin(TxnOptions::mariadb()).unwrap();
            assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("1")));
            t.rollback();
        });
        through.push(t1.elapsed());
    }
    assert!(reader.reads() >= 20_000, "the reader path was taken");
    let pct = |v: &mut Vec<Duration>, p: usize| {
        v.sort_unstable();
        v[(v.len() * p / 100).min(v.len() - 1)].as_secs_f64() * 1e6
    };
    eprintln!(
        "SE2645 cost: plain local read p50 {:.1} us p99 {:.1} us; through the reader p50 {:.1} us p99 {:.1} us",
        pct(&mut plain, 50),
        pct(&mut plain, 99),
        pct(&mut through, 50),
        pct(&mut through, 99)
    );
    e.set_unit_reader(None);
}

/// SE2230: a copy that lags (it hasn't applied the unit up to the read's
/// timestamp: here it holds nothing at all) never answers from what it
/// holds. It waits up to `COPY_CLOSE_WAIT` for the unit's timestamp to
/// close at or above the read's, then the read goes to the leader, whose
/// newer value comes back instead of the copy's empty one.
#[test]
fn a_lagging_copy_waits_then_asks_the_leader_never_answers_stale() {
    struct Leader(AtomicUsize);
    impl UnitReader for Leader {
        fn get(&self, _: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(RemoteRead {
                outcome: ReadOutcome::Rows(vec![Some(b("new")); keys.len()]),
                observed: Ts(0),
                waited: Duration::ZERO,
            })
        }
        fn scan(&self, _: &ReadAt, _: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
            unreachable!()
        }
        fn copy_ready(&self, _: u64) -> bool {
            true
        }
    }
    let dir = TempDir::new("readat-copy-lag");
    let e = open_with(&dir, true);
    let shard = shard_unit();
    let leader = Arc::new(Leader(AtomicUsize::new(0)));
    let installed: Arc<dyn UnitReader> = leader.clone();
    e.set_global_snapshot(true);
    e.set_unit_reader(Some(Arc::clone(&installed)));
    let policy = || crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0);
    let copy = crate::reads::sync_scope(policy(), || e.remote_reader_for(shard).unwrap());
    // A recent snapshot: above everything this copy applied of the unit.
    let rts = e.txn_shared().now();
    assert!(e.unit_readable_ts(UnitId(shard)) < rts.0);
    let ka = key("a");
    let t0 = std::time::Instant::now();
    let r = crate::reads::sync_scope(policy(), || copy.get(&at(rts), &[&ka])).unwrap();
    let took = t0.elapsed();
    assert_eq!(
        rows(r),
        vec![Some(b("new"))],
        "the leader's value, not the copy's"
    );
    assert_eq!(leader.0.load(Ordering::Relaxed), 1);
    assert!(
        took >= COPY_CLOSE_WAIT,
        "it waited for the copy first ({took:?})"
    );
    // The wait that ran out is the copy's measure: beyond the bound. After
    // COPY_SLOW_MEASURES such reads the next statement reads on the leader
    // at once, without waiting again.
    assert!(e.copy_lag(shard).is_some_and(|l| l > COPY_LAG_BOUND));
    for _ in 1..COPY_SLOW_MEASURES {
        let copy = crate::reads::sync_scope(policy(), || e.remote_reader_for(shard).unwrap());
        assert!(!Arc::ptr_eq(&copy, &installed), "not slow yet: the copy");
        let r = crate::reads::sync_scope(policy(), || copy.get(&at(e.txn_shared().now()), &[&ka]))
            .unwrap();
        assert_eq!(rows(r), vec![Some(b("new"))]);
    }
    let next = crate::reads::sync_scope(policy(), || e.remote_reader_for(shard).unwrap());
    assert!(Arc::ptr_eq(&next, &installed), "a slow copy isn't read");
    let t0 = std::time::Instant::now();
    let r =
        crate::reads::sync_scope(policy(), || next.get(&at(e.txn_shared().now()), &[&ka])).unwrap();
    assert_eq!(rows(r), vec![Some(b("new"))]);
    assert!(t0.elapsed() < COPY_CLOSE_WAIT, "{:?}", t0.elapsed());
}

/// SE2230 (b): a copy whose catch-up took longer than `COPY_LAG_BOUND`
/// `COPY_SLOW_MEASURES` times in a row serves no reader session; its reads
/// go to the leader at once (one slow measure among fast ones doesn't). A
/// fast measure brings it back. Once its measure is older than
/// `COPY_RECHECK`, routing starts one recheck in the background (here
/// replication never started, so the copy stays slow) and still sends the
/// read to the leader.
#[test]
fn a_copy_slower_than_the_bound_is_read_on_the_leader_until_it_keeps_up() {
    struct Ready;
    impl UnitReader for Ready {
        fn get(&self, _: &ReadAt, _: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
            unreachable!()
        }
        fn scan(&self, _: &ReadAt, _: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
            unreachable!()
        }
        fn copy_ready(&self, _: u64) -> bool {
            true
        }
    }
    let dir = TempDir::new("readat-copy-bound");
    let e = open_with(&dir, true);
    let shard = shard_unit();
    let installed: Arc<dyn UnitReader> = Arc::new(Ready);
    e.set_global_snapshot(true);
    e.set_unit_reader(Some(Arc::clone(&installed)));
    let policy = || crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0);
    let on_copy = |e: &Engine| {
        let r = crate::reads::sync_scope(policy(), || e.remote_reader_for(shard).unwrap());
        !Arc::ptr_eq(&r, &installed)
    };
    let slow = |e: &Engine| {
        for _ in 0..COPY_SLOW_MEASURES {
            e.note_copy_lag(shard, COPY_LAG_BOUND * 15);
        }
    };
    assert!(on_copy(&e), "never measured: the copy");
    e.note_copy_lag(shard, COPY_LAG_BOUND);
    assert!(on_copy(&e), "at the bound: the copy");
    for _ in 1..COPY_SLOW_MEASURES {
        e.note_copy_lag(shard, COPY_LAG_BOUND * 15);
        assert!(
            on_copy(&e),
            "one slow measure among fast ones: still the copy"
        );
    }
    e.note_copy_lag(shard, COPY_LAG_BOUND);
    slow(&e);
    assert!(
        !on_copy(&e),
        "slower than the bound, again and again: the leader"
    );
    assert_eq!(
        e.age_copy_lag(shard, Duration::ZERO),
        Some(false),
        "no recheck yet"
    );
    e.note_copy_lag(shard, Duration::from_millis(1));
    assert!(on_copy(&e), "fast again: the copy");
    slow(&e);
    assert_eq!(e.age_copy_lag(shard, COPY_RECHECK), Some(false));
    assert!(!on_copy(&e), "a recheck runs; meanwhile the leader");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let checking = e.age_copy_lag(shard, Duration::ZERO).unwrap();
        if !checking && e.copy_lag(shard) == Some(COPY_LAG_BOUND * 2) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the recheck never noted"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!on_copy(&e), "no replication: still slow");
}

/// `TENANT`'s reference unit (SE2466).
fn reference_unit() -> u64 {
    crate::shards::reference_unit(TENANT).unwrap().0
}

/// A read of `TENANT`'s reference unit at `rts`.
fn ref_at(rts: Ts) -> ReadAt {
    ReadAt {
        unit: reference_unit(),
        ..at(rts)
    }
}

/// A reader for the reference unit's leader: its policy, whether a copy
/// here is ready, the values its leader answers, and how each read was
/// served (`UnitReader::reference_read`).
struct RefLeader {
    policy: Mutex<ReferencePolicy>,
    ready: AtomicBool,
    asked: AtomicUsize,
    served: Mutex<Vec<(ReferenceServed, Duration)>>,
}

impl RefLeader {
    fn new(policy: ReferencePolicy) -> Arc<Self> {
        Arc::new(Self {
            policy: Mutex::new(policy),
            ready: AtomicBool::new(true),
            asked: AtomicUsize::new(0),
            served: Mutex::new(Vec::new()),
        })
    }

    fn served(&self) -> Vec<ReferenceServed> {
        self.served
            .lock()
            .unwrap()
            .iter()
            .map(|(s, _)| *s)
            .collect()
    }
}

impl UnitReader for RefLeader {
    fn get(&self, _: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        Ok(RemoteRead {
            outcome: ReadOutcome::Rows(vec![Some(b("primary")); keys.len()]),
            observed: Ts(0),
            waited: Duration::ZERO,
        })
    }
    fn scan(&self, _: &ReadAt, _: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        unreachable!()
    }
    fn copy_ready(&self, _: u64) -> bool {
        self.ready.load(Ordering::Relaxed)
    }
    fn reference_policy(&self, unit: u64) -> ReferencePolicy {
        assert_eq!(unit, reference_unit());
        *self.policy.lock().unwrap()
    }
    fn reference_read(&self, unit: u64, served: ReferenceServed, waited: Duration) {
        assert_eq!(unit, reference_unit());
        self.served.lock().unwrap().push((served, waited));
    }
}

/// SE2569 (SE2466 4(a)): an ordinary statement (no read policy: not a
/// reader session) reads a tenant's reference unit on this node's ready
/// copy; a shard unit beside it still goes to its leader. With
/// `sharding.reference_reads = primary`, or no ready copy here, the
/// reference unit is read on its leader too, and the reader is told why.
#[test]
fn an_ordinary_statement_reads_the_reference_unit_on_a_ready_copy_here() {
    let dir = TempDir::new("readat-ref-copy");
    let e = open_with(&dir, true);
    let r = reference_unit();
    let leader = RefLeader::new(ReferencePolicy::default());
    let installed: Arc<dyn UnitReader> = leader.clone();
    e.set_global_snapshot(true);
    e.set_unit_reader(Some(Arc::clone(&installed)));
    assert!(crate::reads::current().is_none(), "not a reader session");
    let routed = e
        .remote_reader_for(r)
        .expect("a reference unit led elsewhere");
    assert!(
        !Arc::ptr_eq(&routed, &installed),
        "an ordinary statement reads the reference unit on the copy here"
    );
    // Nothing is noted until the copy's waits run (at the first read).
    assert!(leader.served().is_empty());
    // A shard unit: only a reader session reads its copy (SE2230).
    assert!(Arc::ptr_eq(
        &e.remote_reader_for(shard_unit()).unwrap(),
        &installed
    ));
    // `primary`: the leader, noted.
    leader.policy.lock().unwrap().local = false;
    assert!(Arc::ptr_eq(&e.remote_reader_for(r).unwrap(), &installed));
    assert_eq!(leader.served(), vec![ReferenceServed::Primary]);
    // No ready copy here: the leader, noted.
    leader.policy.lock().unwrap().local = true;
    leader.ready.store(false, Ordering::Relaxed);
    assert!(Arc::ptr_eq(&e.remote_reader_for(r).unwrap(), &installed));
    assert_eq!(
        leader.served(),
        vec![ReferenceServed::Primary, ReferenceServed::NotReady]
    );
    // A reader session reads the reference unit under the same policy.
    leader.ready.store(true, Ordering::Relaxed);
    let policy = || crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0);
    leader.policy.lock().unwrap().local = false;
    let p = crate::reads::sync_scope(policy(), || e.remote_reader_for(r).unwrap());
    assert!(
        Arc::ptr_eq(&p, &installed),
        "primary for reader sessions too"
    );
    // Led here: read here, no routing at all.
    let _ = e.lead(UnitId(r));
    assert!(e.remote_reader_for(r).is_none());
}

/// SE2569: a reference copy that lags (it holds nothing of the unit at the
/// read's timestamp) never answers from what it holds. It waits up to
/// `sharding.reference_max_lag_ms` (here 150 ms, three times a shard
/// copy's `COPY_CLOSE_WAIT`), then the read goes to the primary, whose
/// value comes back; the reader is told `Behind` with the wait. That one
/// catch-up beyond the lag makes the copy stale: the next statement reads
/// the primary at once (`Stale`), until a measure within the lag.
#[test]
fn a_lagging_reference_copy_waits_its_lag_then_reads_the_primary() {
    let dir = TempDir::new("readat-ref-lag");
    let e = open_with(&dir, true);
    let r = reference_unit();
    let lag = Duration::from_millis(150);
    let leader = RefLeader::new(ReferencePolicy {
        local: true,
        max_lag: lag,
    });
    let installed: Arc<dyn UnitReader> = leader.clone();
    e.set_global_snapshot(true);
    e.set_unit_reader(Some(Arc::clone(&installed)));
    let copy = e.remote_reader_for(r).unwrap();
    assert!(!Arc::ptr_eq(&copy, &installed), "the copy first");
    let rts = e.txn_shared().now();
    assert!(e.unit_readable_ts(UnitId(r)) < rts.0);
    let ka = key_in(TENANT, crate::shards::REFERENCE_SHARD, "a");
    let t0 = std::time::Instant::now();
    let got = copy.get(&ref_at(rts), &[&ka]).unwrap();
    let took = t0.elapsed();
    assert_eq!(
        rows(got),
        vec![Some(b("primary"))],
        "the primary's value, not the copy's"
    );
    assert_eq!(leader.asked.load(Ordering::Relaxed), 1);
    assert!(took >= lag, "it waited the policy's lag first ({took:?})");
    let noted = leader.served.lock().unwrap().clone();
    assert_eq!(noted.len(), 1, "{noted:?}");
    assert_eq!(noted[0].0, ReferenceServed::Behind);
    assert!(noted[0].1 >= lag, "{noted:?}");
    // A second read at the same timestamp doesn't wait again.
    let t0 = std::time::Instant::now();
    copy.get(&ref_at(rts), &[&ka]).unwrap();
    assert!(t0.elapsed() < lag, "{:?}", t0.elapsed());
    assert_eq!(leader.served().len(), 1);
    // Stale after one catch-up beyond the lag: the primary at once.
    assert!(e.copy_lag(r).is_some_and(|l| l > lag));
    let next = e.remote_reader_for(r).unwrap();
    assert!(Arc::ptr_eq(&next, &installed), "a stale copy isn't read");
    assert_eq!(
        leader.served(),
        vec![ReferenceServed::Behind, ReferenceServed::Stale]
    );
    // A catch-up within the lag (a recheck's) makes it serve again.
    e.note_copy_lag_within(
        r,
        Duration::from_millis(5),
        CopyBound::reference(&ReferencePolicy {
            local: true,
            max_lag: lag,
        }),
    );
    assert!(!Arc::ptr_eq(&e.remote_reader_for(r).unwrap(), &installed));
}

/// SE2569: a reference copy's catch-up is judged against the policy's lag,
/// not a shard copy's 20 ms bound: catch-ups of 25 ms (beyond
/// `COPY_LAG_BOUND`, again and again) keep it serving under a 2 s lag; one
/// beyond the lag makes it stale, and its recheck notes a failed barrier
/// beyond the lag (not a shard's mark, which is below it).
#[test]
fn a_reference_copy_is_judged_by_its_policys_lag() {
    let dir = TempDir::new("readat-ref-bound");
    let e = open_with(&dir, true);
    let r = reference_unit();
    let leader = RefLeader::new(ReferencePolicy::default());
    let installed: Arc<dyn UnitReader> = leader.clone();
    e.set_global_snapshot(true);
    e.set_unit_reader(Some(Arc::clone(&installed)));
    let bound = CopyBound::reference(&ReferencePolicy::default());
    let on_copy = |e: &Engine| !Arc::ptr_eq(&e.remote_reader_for(r).unwrap(), &installed);
    for _ in 0..(COPY_SLOW_MEASURES * 2) {
        e.note_copy_lag_within(r, COPY_LAG_BOUND + Duration::from_millis(5), bound);
    }
    assert!(on_copy(&e), "well within the reference lag: the copy");
    e.note_copy_lag_within(
        r,
        DEFAULT_REFERENCE_MAX_LAG + Duration::from_millis(1),
        bound,
    );
    assert!(!on_copy(&e), "one catch-up beyond the lag: stale");
    // The recheck (replication never started here: its barrier fails)
    // keeps it stale.
    assert_eq!(e.age_copy_lag(r, COPY_RECHECK), Some(false));
    assert!(!on_copy(&e));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let checking = e.age_copy_lag(r, Duration::ZERO).unwrap();
        if !checking && e.copy_lag(r) == Some(DEFAULT_REFERENCE_MAX_LAG * 2) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the recheck never noted ({:?})",
            e.copy_lag(r)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!on_copy(&e), "a failed recheck: still stale");
}

/// SE2230: a unit that isn't replicated here (a copy outside the
/// replicated log) is never read on this node's copy, ready or not: its
/// reads go to the leader, whose answer comes back.
#[test]
fn a_copy_outside_the_replicated_log_is_never_read() {
    struct Leader(AtomicUsize);
    impl UnitReader for Leader {
        fn get(&self, _: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(RemoteRead {
                outcome: ReadOutcome::Rows(vec![Some(b("leader")); keys.len()]),
                observed: Ts(0),
                waited: Duration::ZERO,
            })
        }
        fn scan(&self, _: &ReadAt, _: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
            unreachable!()
        }
        fn copy_ready(&self, _: u64) -> bool {
            true
        }
    }
    let dir = TempDir::new("readat-copy-local");
    let e = open(&dir);
    let ka = key("a");
    put(&e, &[(&ka, Some("stale"))]);
    let leader = Arc::new(Leader(AtomicUsize::new(0)));
    let policy = || crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0);
    let r = crate::reads::sync_scope(policy(), || {
        let copy = e.with_copy_reads(shard_unit(), leader.clone());
        copy.get(&at(e.txn_shared().now()), &[&ka])
    })
    .unwrap();
    assert_eq!(
        rows(r),
        vec![Some(b("leader"))],
        "never the local copy's row"
    );
    assert_eq!(leader.0.load(Ordering::Relaxed), 1);
}

#[test]
fn the_tenant_wall_holds() {
    let a = at(Ts(1));
    let mine = key("a");
    let theirs = key_in(TENANT + 1, 2, "a");
    let other_shard = key_in(TENANT, 3, "a");
    assert!(check_scope(&a, &[&mine], None).is_ok());
    assert!(check_scope(&a, &[&theirs], None).is_err());
    assert!(check_scope(&a, &[&other_shard], None).is_err());
    let mut wrong = a;
    wrong.tenant = TENANT + 1;
    assert!(
        check_scope(&wrong, &[&theirs], None).is_err(),
        "not that tenant's unit"
    );
    let mut own = a;
    own.unit = TENANT;
    assert!(check_scope(&own, &[&key_in(TENANT, 0, "x")], None).is_ok());
    own.unit = TENANT + 1;
    assert!(check_scope(&own, &[], None).is_err());
    let r = shard_range();
    assert!(check_scope(&a, &[], Some(&r)).is_ok());
    let open_end = KeyRange {
        start: r.start.clone(),
        end: None,
    };
    assert!(check_scope(&a, &[], Some(&open_end)).is_err());
    let wide = KeyRange::new(
        r.start.clone(),
        crate::keys::shard_range(TENANT, 3).end.unwrap(),
    );
    assert!(check_scope(&a, &[], Some(&wide)).is_err());
    // The engine refuses too.
    let dir = TempDir::new("readat-wall");
    let e = open(&dir);
    let err = e.read_at_keys(&a, &[&theirs]).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::RemoteAccessDenied));
}

#[test]
fn the_view_is_registered_and_old_timestamps_are_refused() {
    let dir = TempDir::new("readat-gc");
    let e = open(&dir);
    put(&e, &[(&key("a"), Some("1"))]);
    let old = e.txn_shared().visible_ts();
    put(&e, &[(&key("a"), Some("2"))]);
    let later_ms = e.txn_shared().hlc.physical_ms() + 1_000_000;
    let t = e.read_at_txn(&at(old)).unwrap();
    assert_eq!(
        e.txn_shared().gc_watermark(later_ms),
        old,
        "GC keeps what the read needs"
    );
    drop(t);
    assert!(e.txn_shared().gc_watermark(later_ms) > old);
    e.set_gc_watermark(e.txn_shared().visible_ts());
    let ka = key("a");
    let err = e.read_at_keys(&at(old), &[&ka]).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved));
    assert!(err.retryable);
}

#[test]
fn begin_at_reads_one_timestamp_keeps_it_and_refuses_writes_and_locks() {
    let dir = TempDir::new("beginat");
    let e = open(&dir);
    let ka = key("a");
    put(&e, &[(&ka, Some("1"))]);
    let ts = e.txn_shared().visible_ts();
    put(&e, &[(&ka, Some("2"))]);
    let later_ms = e.txn_shared().hlc.physical_ms() + 1_000_000;
    let mut t = e
        .begin_at(
            TxnOptions {
                isolation: Isolation::ReadCommitted,
                ..TxnOptions::mariadb()
            },
            ts,
        )
        .unwrap();
    assert_eq!(t.read_view(), Some(ts));
    assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("1")));
    // READ COMMITTED reads as REPEATABLE READ: statements keep the view.
    t.begin_statement();
    put(&e, &[(&ka, Some("3"))]);
    assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("1")));
    let rows = t
        .scan(&shard_range(), Dir::Forward, 10, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(rows, vec![(ka.clone(), b("1"))]);
    assert_eq!(
        e.txn_shared().gc_watermark(later_ms),
        ts,
        "GC keeps the view"
    );
    let errno = |r: Result<()>| crate::txn::errors::errno(&r.unwrap_err());
    assert_eq!(errno(t.put(ka.clone(), b("x"))), Some(1792));
    assert_eq!(errno(t.delete(ka.clone())), Some(1792));
    assert_eq!(errno(t.add_note(b"n".to_vec())), Some(1792));
    let locked = t.get(&ka, ReadMode::ForUpdate).map(|_| ());
    assert_eq!(errno(locked), Some(1792));
    let locked = t
        .scan(&shard_range(), Dir::Forward, 10, ReadMode::ForShare)
        .map(|_| ());
    assert_eq!(errno(locked), Some(1792));
    t.rollback();
    assert!(
        e.txn_shared().gc_watermark(later_ms) > ts,
        "released at the end"
    );
    // Below the versions kept: refused, retryable.
    e.set_gc_watermark(e.txn_shared().visible_ts());
    let err = e.begin_at(TxnOptions::mariadb(), ts).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved));
    assert!(err.retryable);
}

// ----- a transaction reading a shard through a UnitReader ----------------

/// Engine `B` serving reads as a remote leader would.
struct Direct {
    leader: Engine,
    calls: AtomicUsize,
}

impl UnitReader for Direct {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.leader.read_at_keys(at, keys)
    }
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.leader.read_at_scan(at, req)
    }
}

/// Engine `A` as a coordinator whose shard units are led elsewhere: every
/// call goes to `A`, except that shard units' snapshot reads go to the
/// reader.
struct Routed {
    local: Engine,
    reader: Arc<Direct>,
    on: AtomicBool,
}

impl CommitPath for Routed {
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
            .map(|_| Arc::clone(&self.reader) as Arc<dyn UnitReader>)
    }
}

#[test]
fn a_transaction_reads_a_shard_led_elsewhere_through_the_reader() {
    let da = TempDir::new("readat-a");
    let db = TempDir::new("readat-b");
    let a = open(&da);
    let leader = open(&db);
    let ks: Vec<Vec<u8>> = (0..6).map(|i| key(&format!("r{i}"))).collect();
    let rows_in: Vec<(&[u8], Option<&str>)> =
        ks.iter().map(|k| (k.as_slice(), Some("b"))).collect();
    put(&leader, &rows_in);
    // The coordinator's clock is ahead of the leader's commits (step 3's
    // uncertainty window covers a coordinator behind them).
    a.txn_shared().observe(leader.txn_shared().now());
    let reader = Arc::new(Direct {
        leader: leader.clone(),
        calls: AtomicUsize::new(0),
    });
    let path = Arc::new(Routed {
        local: a.clone(),
        reader: Arc::clone(&reader),
        on: AtomicBool::new(true),
    });
    let p: Arc<dyn CommitPath> = path.clone();

    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    assert_eq!(t.get_snapshot(&ks[0]).unwrap(), Some(b("b")));
    let refs: Vec<&[u8]> = ks.iter().map(Vec::as_slice).collect();
    assert_eq!(t.get_snapshot_many(&refs).unwrap(), vec![Some(b("b")); 6]);
    let all = t
        .scan(&shard_range(), Dir::Forward, usize::MAX, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(all.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(), ks);
    let last2 = t
        .scan(&shard_range(), Dir::Reverse, 2, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(last2.len(), 2);
    assert_eq!(last2[0].0, ks[5]);
    // The transaction's own writes win, in point reads and scans.
    t.put(ks[1].clone(), b("mine")).unwrap();
    t.delete(ks[2].clone()).unwrap();
    assert_eq!(t.get_snapshot(&ks[1]).unwrap(), Some(b("mine")));
    let merged = t
        .scan(&shard_range(), Dir::Forward, usize::MAX, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(merged.len(), 5);
    assert_eq!(merged[1], (ks[1].clone(), b("mine")));
    // One view: a commit on the leader after the view opened stays unseen
    // (the leader observed the view's timestamp, so it commits above it).
    put(&leader, &[(&ks[3], Some("later"))]);
    assert_eq!(t.get_snapshot(&ks[3]).unwrap(), Some(b("b")));
    let calls = reader.calls.load(Ordering::Relaxed);
    assert!(calls >= 5, "{calls}");
    t.rollback();

    // A's own store holds none of it.
    let mut local = a.begin(TxnOptions::mariadb()).unwrap();
    assert_eq!(local.get_snapshot(&ks[0]).unwrap(), None);

    // Locking reads and SERIALIZABLE keep reading here (SE142 until S2).
    let before = reader.calls.load(Ordering::Relaxed);
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    let locked = t
        .scan(
            &shard_range(),
            Dir::Forward,
            usize::MAX,
            ReadMode::ForUpdate,
        )
        .unwrap();
    assert!(locked.is_empty());
    t.rollback();
    let mut t = Txn::begin_on(
        Arc::clone(&p),
        TxnOptions {
            isolation: Isolation::Serializable,
            ..TxnOptions::mariadb()
        },
    );
    assert_eq!(t.get_snapshot(&ks[0]).unwrap(), None);
    t.rollback();
    // With the switch off, nothing routes.
    path.on.store(false, Ordering::Relaxed);
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    assert_eq!(t.get_snapshot(&ks[0]).unwrap(), None);
    t.rollback();
    assert_eq!(reader.calls.load(Ordering::Relaxed), before);
}

/// A leader that applies a scan's filter as "the value equals the filter's
/// bytes" (the engine carries filters it doesn't read), recording each
/// page's filter and counting the rows its pages read.
struct Filtering {
    leader: Engine,
    seen: Mutex<Vec<Option<Vec<u8>>>>,
    read: AtomicUsize,
}

impl UnitReader for Filtering {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.leader.read_at_keys(at, keys)
    }
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        self.seen
            .lock()
            .unwrap()
            .push(req.filter.map(<[u8]>::to_vec));
        let mut r = self.leader.read_at_scan(at, req)?;
        if let ReadOutcome::Rows(page) = &r.outcome {
            self.read.fetch_add(page.rows.len(), Ordering::Relaxed);
        }
        if let (Some(f), ReadOutcome::Rows(page)) = (req.filter, &mut r.outcome) {
            page.scanned = page.rows.len();
            page.rows.retain(|(_, v)| v.as_ref() == f);
        }
        Ok(r)
    }
}

/// [`Routed`]'s calls, with a [`Filtering`] reader for the shard units.
struct FilterPath {
    inner: Routed,
    reader: Arc<Filtering>,
    /// A range of table 1 in shard 0 is placed in two parts: shard 0
    /// (read here) and shard 2 (a unit led elsewhere).
    split: AtomicBool,
    /// With `split`: shard 3 too (another part led elsewhere).
    wide: AtomicBool,
}

impl CommitPath for FilterPath {
    fn store(&self) -> &dyn crate::store::SortedStore {
        self.inner.store()
    }
    fn shared(&self) -> &crate::txn::TxnShared {
        self.inner.shared()
    }
    fn propose(
        &self,
        payload: Vec<u8>,
        durability: Option<crate::log::Durability>,
    ) -> Result<crate::txn::DurableTicket> {
        self.inner.propose(payload, durability)
    }
    fn applied_index(&self) -> u64 {
        self.inner.applied_index()
    }
    fn unit_id(&self) -> u64 {
        self.inner.unit_id()
    }
    fn unit_of(&self, key: &[u8]) -> u64 {
        self.inner.unit_of(key)
    }
    fn notes_unit(&self) -> u64 {
        self.inner.notes_unit()
    }
    fn propose_many(
        &self,
        parts: Vec<(u64, Vec<u8>)>,
        durability: Option<crate::log::Durability>,
    ) -> Result<Vec<crate::txn::DurableTicket>> {
        self.inner.propose_many(parts, durability)
    }
    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<crate::log::Durability>,
    ) -> Result<crate::txn::DurableTicket> {
        self.inner.propose_led(unit, epoch, payload, durability)
    }
    fn applied_index_of(&self, unit: u64) -> u64 {
        self.inner.applied_index_of(unit)
    }
    fn durable_in_order(&self) -> bool {
        self.inner.durable_in_order()
    }
    fn settle(&self, ticket: &crate::txn::DurableTicket) -> Result<()> {
        self.inner.settle(ticket)
    }
    fn follows(&self) -> bool {
        true
    }
    fn follower_read(&self, unit: u64) -> Result<Option<Ts>> {
        self.inner.follower_read(unit)
    }
    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.inner.place_key(key)
    }
    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        if self.split.load(Ordering::Relaxed)
            && range.start.get(8..12) == Some(&[0u8; 4][..])
            && range.start.len() >= 16
        {
            let part = |shard| KeyRange {
                start: crate::shards::with_shard(&range.start, shard),
                end: range
                    .end
                    .as_ref()
                    .map(|e| crate::shards::with_shard(e, shard)),
            };
            let mut parts = vec![range.clone(), part(2)];
            if self.wide.load(Ordering::Relaxed) {
                parts.push(part(3));
            }
            return Some(parts);
        }
        self.inner.place_range(range)
    }
    fn remote_reads(&self) -> bool {
        self.inner.remote_reads()
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        crate::shards::shard_of_unit(UnitId(unit))
            .map(|_| Arc::clone(&self.reader) as Arc<dyn UnitReader>)
    }
}

#[test]
fn a_filtered_scan_sends_its_filter_with_each_remote_page_only() {
    let da = TempDir::new("readat-filter-a");
    let db = TempDir::new("readat-filter-b");
    let a = open(&da);
    let leader = open(&db);
    let ks: Vec<Vec<u8>> = (0..9).map(|i| key(&format!("r{i}"))).collect();
    let rows_in: Vec<(&[u8], Option<&str>)> = ks
        .iter()
        .enumerate()
        .map(|(i, k)| (k.as_slice(), Some(if i % 3 == 0 { "x" } else { "y" })))
        .collect();
    put(&leader, &rows_in);
    a.txn_shared().observe(leader.txn_shared().now());
    let reader = Arc::new(Filtering {
        leader: leader.clone(),
        seen: Mutex::new(Vec::new()),
        read: AtomicUsize::new(0),
    });
    let routed = Routed {
        local: a.clone(),
        reader: Arc::new(Direct {
            leader: leader.clone(),
            calls: AtomicUsize::new(0),
        }),
        on: AtomicBool::new(true),
    };
    let path = Arc::new(FilterPath {
        inner: routed,
        reader: Arc::clone(&reader),
        split: AtomicBool::new(false),
        wide: AtomicBool::new(false),
    });
    let p: Arc<dyn CommitPath> = path.clone();
    let x = b("x");
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    assert!(t.reads_remotely(&shard_range()));
    // Every page carries the filter; the left-out rows are counted once.
    let (got, left_out) = t
        .scan_filtered(&shard_range(), Dir::Forward, usize::MAX, &x)
        .unwrap();
    let want: Vec<Vec<u8>> = vec![ks[0].clone(), ks[3].clone(), ks[6].clone()];
    assert_eq!(got.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(), want);
    assert_eq!(left_out, 6);
    assert!(
        reader
            .seen
            .lock()
            .unwrap()
            .iter()
            .all(|f| f.as_deref() == Some(&b"x"[..]))
    );
    // A short batch goes on past pages the filter emptied.
    let (two, _) = t
        .scan_filtered(&shard_range(), Dir::Reverse, 2, &x)
        .unwrap();
    assert_eq!(
        two.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
        vec![ks[6].clone(), ks[3].clone()]
    );
    // The transaction's own writes are never filtered by the leader.
    t.put(ks[1].clone(), b("mine")).unwrap();
    let (merged, _) = t
        .scan_filtered(&shard_range(), Dir::Forward, usize::MAX, &x)
        .unwrap();
    assert_eq!(merged.len(), 4);
    assert_eq!(merged[1], (ks[1].clone(), b("mine")));
    // A plain scan sends none, also right after a filtered one.
    let stale = t.scan_filtered(&KeyRange::new(key("r5"), key("r1")), Dir::Forward, 10, &x);
    assert!(stale.is_ok_and(|(r, _)| r.is_empty()));
    reader.seen.lock().unwrap().clear();
    let plain = t
        .scan(&shard_range(), Dir::Forward, usize::MAX, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(plain.len(), 9);
    assert!(reader.seen.lock().unwrap().iter().all(Option::is_none));
    t.rollback();
    // A locking scan reads here: no page, no filter.
    reader.seen.lock().unwrap().clear();
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    let locked = t
        .scan(
            &shard_range(),
            Dir::Forward,
            usize::MAX,
            ReadMode::ForUpdate,
        )
        .unwrap();
    assert!(locked.is_empty());
    t.rollback();
    // SERIALIZABLE reads nothing remotely.
    let mut t = Txn::begin_on(
        Arc::clone(&p),
        TxnOptions {
            isolation: Isolation::Serializable,
            ..TxnOptions::mariadb()
        },
    );
    assert!(!t.reads_remotely(&shard_range()));
    t.rollback();
    assert!(reader.seen.lock().unwrap().is_empty());
    // With remote reads off, nothing is remote.
    path.inner.on.store(false, Ordering::Relaxed);
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    assert!(!t.reads_remotely(&shard_range()));
    t.rollback();
}

/// A filtered scan of a range placed in a part read here and a part on a
/// leader elsewhere, batch by batch as the SQL layer reads it: the rows of
/// each batch go up to where the first part that filled the batch
/// stopped, and the leader's part reads no further, so its rows are read
/// about once over the whole scan, not once for each batch (SE2240).
#[test]
fn a_filtered_scan_of_a_split_range_reads_each_remote_row_about_once() {
    let da = TempDir::new("readat-cut-a");
    let db = TempDir::new("readat-cut-b");
    let a = open(&da);
    let leader = open(&db);
    // Rows 0..200: the even ones here (shard 0), the odd ones on the
    // leader (shard 2), where one in ten passes the filter.
    let name = |i: usize| format!("r{i:03}");
    let here: Vec<Vec<u8>> = (0..200)
        .step_by(2)
        .map(|i| key_in(TENANT, 0, &name(i)))
        .collect();
    let there: Vec<(Vec<u8>, &str)> = (1..200)
        .step_by(2)
        .map(|i| {
            (
                key_in(TENANT, 2, &name(i)),
                if i % 20 == 1 { "x" } else { "y" },
            )
        })
        .collect();
    put(
        &a,
        &here
            .iter()
            .map(|k| (k.as_slice(), Some("y")))
            .collect::<Vec<_>>(),
    );
    put(
        &leader,
        &there
            .iter()
            .map(|(k, v)| (k.as_slice(), Some(*v)))
            .collect::<Vec<_>>(),
    );
    a.txn_shared().observe(leader.txn_shared().now());
    let reader = Arc::new(Filtering {
        leader: leader.clone(),
        seen: Mutex::new(Vec::new()),
        read: AtomicUsize::new(0),
    });
    let path = Arc::new(FilterPath {
        inner: Routed {
            local: a.clone(),
            reader: Arc::new(Direct {
                leader: leader.clone(),
                calls: AtomicUsize::new(0),
            }),
            on: AtomicBool::new(true),
        },
        reader: Arc::clone(&reader),
        split: AtomicBool::new(true),
        wide: AtomicBool::new(false),
    });
    let shared: Arc<dyn CommitPath> = path.clone();
    let lo0 = KeyPrefix {
        tenant: TENANT,
        shard: 0,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    let hi0 = crate::keys::prefix_end(&lo0).unwrap();
    let want: Vec<Vec<u8>> = (0..200)
        .filter(|i| i % 2 == 0 || i % 20 == 1)
        .map(|i| key_in(TENANT, 0, &name(i)))
        .collect();
    let kept = b("x");
    for dir in [Dir::Forward, Dir::Reverse] {
        reader.read.store(0, Ordering::Relaxed);
        let mut t = Txn::begin_on(Arc::clone(&shared), TxnOptions::mariadb());
        let (mut lo, mut hi) = (lo0.clone(), hi0.clone());
        let mut got = Vec::new();
        let mut batches = 0;
        loop {
            let (batch, _) = t
                .scan_filtered(&KeyRange::new(lo.clone(), hi.clone()), dir, 8, &kept)
                .unwrap();
            batches += 1;
            let full = batch.len() >= 8;
            got.extend(batch.iter().map(|(k, _)| k.clone()));
            match batch.last() {
                Some((k, _)) if full && dir == Dir::Reverse => hi.clone_from(k),
                Some((k, _)) if full => {
                    lo.clone_from(k);
                    lo.push(0);
                }
                _ => break,
            }
        }
        t.rollback();
        let mut want = want.clone();
        if dir == Dir::Reverse {
            want.reverse();
        }
        assert_eq!(got, want, "{dir:?}");
        // 100 rows there, read once (the last batch may look once more);
        // cut at the batch's first `limit` only, each batch read on to
        // the end of the leader's part.
        let read = reader.read.load(Ordering::Relaxed);
        assert!(
            read <= 110,
            "{dir:?}: {read} rows read there in {batches} batches"
        );
        assert!(batches >= 12, "{dir:?}: {batches} batches");
    }
}

/// A scan without a filter of a range placed in a part read here and two
/// parts led elsewhere, batch by batch as the SQL layer reads it: the
/// batches are cut as a filtered scan's are, and a page isn't fetched only
/// to look at its first row, so each row there is read about once over the
/// whole scan. A batch of [`Txn::scan`] reads `limit` rows of each part and
/// keeps `limit` of them (SE2242).
#[test]
fn an_unfiltered_scan_of_a_split_range_reads_each_remote_row_about_once() {
    let da = TempDir::new("readat-cut-plain-a");
    let db = TempDir::new("readat-cut-plain-b");
    let a = open(&da);
    let leader = open(&db);
    // Rows 0..300: one in ten here (shard 0); of the rest, the odd ones on
    // shard 2 and the even ones on shard 3, both led elsewhere.
    let name = |i: usize| format!("r{i:03}");
    let shard_of = |i: usize| match (i % 10, i % 2) {
        (0, _) => 0,
        (_, 1) => 2,
        _ => 3,
    };
    let here: Vec<Vec<u8>> = (0..300)
        .filter(|i| shard_of(*i) == 0)
        .map(|i| key_in(TENANT, 0, &name(i)))
        .collect();
    let there: Vec<Vec<u8>> = (0..300)
        .filter(|i| shard_of(*i) != 0)
        .map(|i| key_in(TENANT, shard_of(i), &name(i)))
        .collect();
    put(
        &a,
        &here
            .iter()
            .map(|k| (k.as_slice(), Some("y")))
            .collect::<Vec<_>>(),
    );
    put(
        &leader,
        &there
            .iter()
            .map(|k| (k.as_slice(), Some("y")))
            .collect::<Vec<_>>(),
    );
    a.txn_shared().observe(leader.txn_shared().now());
    let reader = Arc::new(Filtering {
        leader: leader.clone(),
        seen: Mutex::new(Vec::new()),
        read: AtomicUsize::new(0),
    });
    let path = Arc::new(FilterPath {
        inner: Routed {
            local: a.clone(),
            reader: Arc::new(Direct {
                leader: leader.clone(),
                calls: AtomicUsize::new(0),
            }),
            on: AtomicBool::new(true),
        },
        reader: Arc::clone(&reader),
        split: AtomicBool::new(true),
        wide: AtomicBool::new(true),
    });
    let shared: Arc<dyn CommitPath> = path.clone();
    let lo0 = KeyPrefix {
        tenant: TENANT,
        shard: 0,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    let hi0 = crate::keys::prefix_end(&lo0).unwrap();
    let want: Vec<Vec<u8>> = (0..300).map(|i| key_in(TENANT, 0, &name(i))).collect();
    let none = Bytes::new();
    for dir in [Dir::Forward, Dir::Reverse] {
        reader.read.store(0, Ordering::Relaxed);
        reader.seen.lock().unwrap().clear();
        let mut t = Txn::begin_on(Arc::clone(&shared), TxnOptions::mariadb());
        assert!(t.reads_remotely(&KeyRange::new(lo0.clone(), hi0.clone())));
        let (mut lo, mut hi) = (lo0.clone(), hi0.clone());
        let mut got = Vec::new();
        let mut batches = 0;
        loop {
            let (batch, left_out) = t
                .scan_filtered(&KeyRange::new(lo.clone(), hi.clone()), dir, 8, &none)
                .unwrap();
            assert_eq!(left_out, 0);
            batches += 1;
            let full = batch.len() >= 8;
            got.extend(batch.iter().map(|(k, _)| k.clone()));
            match batch.last() {
                Some((k, _)) if full && dir == Dir::Reverse => hi.clone_from(k),
                Some((k, _)) if full => {
                    lo.clone_from(k);
                    lo.push(0);
                }
                _ => break,
            }
        }
        t.rollback();
        let mut want = want.clone();
        if dir == Dir::Reverse {
            want.reverse();
        }
        assert_eq!(got, want, "{dir:?}");
        // No page carries a filter.
        assert!(reader.seen.lock().unwrap().iter().all(Option::is_none));
        // 270 rows there, each read about once: at most 1.3 times.
        let read = reader.read.load(Ordering::Relaxed);
        assert!(
            read * 10 <= there.len() * 13,
            "{dir:?}: {read} rows read there for {} in {batches} batches",
            there.len()
        );
        assert!(batches >= 10, "{dir:?}: {batches} batches");
    }
}

#[test]
fn an_uncertain_remote_read_is_a_typed_error() {
    struct Unsure;
    impl UnitReader for Unsure {
        fn get(&self, at: &ReadAt, _: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
            Ok(RemoteRead {
                outcome: ReadOutcome::Uncertain(Uncertain {
                    ts: Ts(at.rts.0 + 5),
                    key: Vec::new(),
                }),
                observed: Ts(at.rts.0 + 9),
                waited: Duration::ZERO,
            })
        }
        fn scan(&self, at: &ReadAt, _: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
            Ok(RemoteRead {
                outcome: ReadOutcome::Uncertain(Uncertain {
                    ts: Ts(at.rts.0 + 7),
                    key: Vec::new(),
                }),
                observed: at.rts,
                waited: Duration::ZERO,
            })
        }
    }
    let da = TempDir::new("readat-unsure");
    let a = open(&da);
    let path: Arc<dyn CommitPath> = Arc::new(RoutedTo {
        local: a,
        reader: Arc::new(Unsure),
    });
    let mut t = Txn::begin_on(path, TxnOptions::mariadb());
    // A statement's reads: the caller restarts them (a transaction that
    // runs none restarts its first read itself, SE2260).
    t.begin_statement();
    let rts = t.read_ts();
    let err = t.get_snapshot(&key("a")).unwrap_err();
    assert_eq!(uncertain_of(&err).map(|u| u.ts), Some(Ts(rts.0 + 5)));
    let err = t
        .scan(&shard_range(), Dir::Forward, 10, ReadMode::Snapshot)
        .unwrap_err();
    assert_eq!(uncertain_of(&err).map(|u| u.ts), Some(Ts(rts.0 + 7)));
    assert_eq!(
        t.remote[0].observed,
        Ts(rts.0 + 9),
        "observed timestamps are kept"
    );
}

/// [`Routed`] with any reader.
struct RoutedTo {
    local: Engine,
    reader: Arc<dyn UnitReader>,
}

impl CommitPath for RoutedTo {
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
    fn unit_of(&self, key: &[u8]) -> u64 {
        CommitPath::unit_of(&self.local, key)
    }
    fn follows(&self) -> bool {
        true
    }
    fn remote_reads(&self) -> bool {
        true
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        crate::shards::shard_of_unit(UnitId(unit)).map(|_| Arc::clone(&self.reader))
    }
}

/// Engine `A` leading the shard (epoch 1) until a test steps it down
/// (epoch 0); then the shard's snapshot reads go to the reader.
struct SteppedDown {
    local: Engine,
    reader: Arc<Direct>,
    epoch: std::sync::atomic::AtomicU64,
}

impl CommitPath for SteppedDown {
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
    fn unit_of(&self, key: &[u8]) -> u64 {
        CommitPath::unit_of(&self.local, key)
    }
    fn leader_epoch_of(&self, unit: u64) -> u64 {
        if crate::shards::shard_of_unit(UnitId(unit)).is_some() {
            self.epoch.load(Ordering::Acquire)
        } else {
            1
        }
    }
    fn follows(&self) -> bool {
        true
    }
    fn remote_reads(&self) -> bool {
        true
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        (crate::shards::shard_of_unit(UnitId(unit)).is_some()
            && self.epoch.load(Ordering::Acquire) == 0)
            .then(|| Arc::clone(&self.reader) as Arc<dyn UnitReader>)
    }
}

#[test]
fn a_shard_read_here_goes_to_the_leader_once_this_node_steps_down() {
    let da = TempDir::new("readat-step-a");
    let db = TempDir::new("readat-step-b");
    let a = open(&da);
    let leader = open(&db);
    let ka = key("a");
    // Different values on purpose, to tell where a read was served.
    put(&a, &[(&ka, Some("here"))]);
    put(&leader, &[(&ka, Some("leader"))]);
    a.txn_shared().observe(leader.txn_shared().now());
    let reader = Arc::new(Direct {
        leader: leader.clone(),
        calls: AtomicUsize::new(0),
    });
    let path = Arc::new(SteppedDown {
        local: a.clone(),
        reader: Arc::clone(&reader),
        epoch: std::sync::atomic::AtomicU64::new(1),
    });
    let p: Arc<dyn CommitPath> = path.clone();
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("here")));
    let rows = t
        .scan(&shard_range(), Dir::Forward, 10, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(rows, vec![(ka.clone(), b("here"))]);
    assert_eq!(reader.calls.load(Ordering::Relaxed), 0);
    // This node steps down (as `Engine::step_down` does: the epoch, then
    // the count). The view read the shard here under the old epoch: it
    // ends at its next read with 1213 (SE1611), whatever that read is.
    path.epoch.store(0, Ordering::Release);
    a.txn_shared().count_leader_change();
    let err = t.get_snapshot(&ka).unwrap_err();
    assert!(
        matches!(
            err.kind,
            sprig_common::ErrorKind::Standard { errno: 1213, .. }
        ),
        "{err}"
    );
    assert!(t.get_snapshot(&ka).is_err(), "the transaction is over");
    assert_eq!(reader.calls.load(Ordering::Relaxed), 0);
    // The same for a multi-key read and a scan in views of their own.
    for how in 0..2 {
        path.epoch.store(1, Ordering::Release);
        a.txn_shared().count_leader_change();
        let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
        assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("here")));
        path.epoch.store(0, Ordering::Release);
        a.txn_shared().count_leader_change();
        let r = if how == 0 {
            t.get_snapshot_many(&[&ka]).map(|_| ())
        } else {
            t.scan(&shard_range(), Dir::Forward, 10, ReadMode::Snapshot)
                .map(|_| ())
        };
        assert!(r.is_err(), "read {how} after the step-down");
    }
    // A new transaction reads the shard on its leader.
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("leader")));
    assert_eq!(
        t.get_snapshot_many(&[&ka]).unwrap(),
        vec![Some(b("leader"))]
    );
    let rows = t
        .scan(&shard_range(), Dir::Forward, 10, ReadMode::Snapshot)
        .unwrap();
    assert_eq!(rows, vec![(ka.clone(), b("leader"))]);
    assert!(reader.calls.load(Ordering::Relaxed) >= 3);
    // A view that reads the shard on its leader isn't ended by a change
    // of this node's leaderships.
    a.txn_shared().count_leader_change();
    assert_eq!(t.get_snapshot(&ka).unwrap(), Some(b("leader")));
}

// ----- a statement over several shards readies their copies side by side --

/// A reader of every shard unit on engine `leader`, whose `prepare` takes
/// 100 ms per unit and read timestamp (a copy's catch-up), counting how
/// many ran at once and whether each ran under the statement's policy.
struct SlowCopies {
    leader: Engine,
    prepared: Mutex<Vec<(u64, Ts)>>,
    running: AtomicUsize,
    most: AtomicUsize,
    in_policy: AtomicUsize,
    in_runtime: AtomicUsize,
}

impl UnitReader for SlowCopies {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.leader.read_at_keys(at, keys)
    }
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        self.leader.read_at_scan(at, req)
    }
    fn wants_prepare(&self, at: &ReadAt) -> bool {
        !self.prepared.lock().unwrap().contains(&(at.unit, at.rts))
    }
    fn prepare(&self, at: &ReadAt) {
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        if crate::reads::current().is_some() {
            self.in_policy.fetch_add(1, Ordering::SeqCst);
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            self.in_runtime.fetch_add(1, Ordering::SeqCst);
        }
        std::thread::sleep(Duration::from_millis(100));
        self.prepared.lock().unwrap().push((at.unit, at.rts));
        self.running.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Engine `local` as a coordinator whose shard units are all read through
/// `reader`.
struct ThroughCopies<R: UnitReader + 'static = SlowCopies> {
    local: Engine,
    reader: Arc<R>,
}

impl<R: UnitReader + 'static> CommitPath for ThroughCopies<R> {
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
    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        CommitPath::place_key(&self.local, key)
    }
    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        CommitPath::place_range(&self.local, range)
    }
    fn remote_reads(&self) -> bool {
        true
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        crate::shards::shard_of_unit(UnitId(unit))
            .map(|_| Arc::clone(&self.reader) as Arc<dyn UnitReader>)
    }
}

/// `TENANT`'s table 1 under its logical shard 0.
fn logical(id: u32) -> Vec<u8> {
    key_in(TENANT, 0, &format!("{id:04}"))
}

/// Splits `TENANT`'s table 1 out of the tenant's unit into shards 2 to 5
/// (build, copy, cutover), each a quarter of the routing hash.
fn split_in_four(e: &Engine) {
    use crate::shards::{SplitCmd, SplitSpec, Target};
    let settle = |t: crate::log::Ticket| {
        t.wait().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while e.consensus().applied_index(t.unit()) < t.index() {
            assert!(
                std::time::Instant::now() < deadline,
                "apply didn't catch up"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    let tu = UnitId(TENANT);
    let spec = SplitSpec {
        job: 1,
        tenant: TENANT,
        sources: vec![0],
        objects: vec![1],
        targets: (0..4u32)
            .map(|i| Target {
                lo: u64::from(i) << 62,
                shard: i + 2,
            })
            .collect(),
        dist: Vec::new(),
    };
    settle(
        e.propose_split(tu, &SplitCmd::Build(spec), crate::log::Durability::Local)
            .unwrap(),
    );
    let mut after = Vec::new();
    while let Some((from, to)) = e.next_split_chunk(tu, &after, 4_096).unwrap() {
        settle(
            e.propose_split(
                tu,
                &SplitCmd::Chunk {
                    job: 1,
                    from,
                    to: to.clone(),
                },
                crate::log::Durability::Local,
            )
            .unwrap(),
        );
        after = to;
    }
    settle(
        e.propose_cutover(tu, 1, vec![1], 0, crate::log::Durability::Local)
            .unwrap(),
    );
}

/// SE2230: a reader session's scan of a table split in four shards, each
/// read through a reader whose copy takes 100 ms to catch up, readies the
/// four side by side before it reads them: about 100 ms, not 400, every
/// copy readied once and under the statement's read policy.
#[test]
fn a_scan_readies_its_shards_copies_side_by_side() {
    let dir = TempDir::new("readat-copies-parallel");
    let e = open(&dir);
    let ks: Vec<Vec<u8>> = (0..64).map(logical).collect();
    let rows_in: Vec<(&[u8], Option<&str>)> =
        ks.iter().map(|k| (k.as_slice(), Some("v"))).collect();
    put(&e, &rows_in);
    split_in_four(&e);
    let reader = Arc::new(SlowCopies {
        leader: e.clone(),
        prepared: Mutex::new(Vec::new()),
        running: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
        in_policy: AtomicUsize::new(0),
        in_runtime: AtomicUsize::new(0),
    });
    let p: Arc<dyn CommitPath> = Arc::new(ThroughCopies {
        local: e.clone(),
        reader: Arc::clone(&reader),
    });
    let table = KeyRange::prefix(&logical(0)[..logical(0).len() - 4]);
    let policy = crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0);
    let t0 = std::time::Instant::now();
    let got = crate::reads::sync_scope(policy, || {
        let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
        t.scan(&table, Dir::Forward, usize::MAX, ReadMode::Snapshot)
    })
    .unwrap();
    let took = t0.elapsed();
    assert_eq!(got.len(), ks.len(), "every row, from the four shards");
    let prepared = reader.prepared.lock().unwrap().clone();
    let mut units: Vec<u64> = prepared.iter().map(|(u, _)| *u).collect();
    units.sort_unstable();
    units.dedup();
    assert_eq!(units.len(), 4, "each shard's copy readied: {prepared:?}");
    assert_eq!(prepared.len(), 4, "once each: {prepared:?}");
    assert_eq!(reader.most.load(Ordering::SeqCst), 4, "side by side");
    assert_eq!(
        reader.in_policy.load(Ordering::SeqCst),
        4,
        "under the policy"
    );
    assert!(
        took < Duration::from_millis(250),
        "{took:?} (one after another: 400 ms)"
    );
}

/// SE2450's follow-up: the copies' waits a statement runs side by side
/// run in the caller's runtime context, each of the four (so time reads
/// as on the caller: a paused test or simulation clock is the runtime's).
/// Before, only the first, on the caller's own thread, did.
#[test]
fn a_scans_copy_waits_run_in_the_callers_runtime() {
    let dir = TempDir::new("readat-copies-runtime");
    let e = open(&dir);
    let ks: Vec<Vec<u8>> = (0..64).map(logical).collect();
    let rows_in: Vec<(&[u8], Option<&str>)> =
        ks.iter().map(|k| (k.as_slice(), Some("v"))).collect();
    put(&e, &rows_in);
    split_in_four(&e);
    let reader = Arc::new(SlowCopies {
        leader: e.clone(),
        prepared: Mutex::new(Vec::new()),
        running: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
        in_policy: AtomicUsize::new(0),
        in_runtime: AtomicUsize::new(0),
    });
    let p: Arc<dyn CommitPath> = Arc::new(ThroughCopies {
        local: e.clone(),
        reader: Arc::clone(&reader),
    });
    let table = KeyRange::prefix(&logical(0)[..logical(0).len() - 4]);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let got = {
        let _in = rt.enter();
        let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
        t.scan(&table, Dir::Forward, usize::MAX, ReadMode::Snapshot)
    }
    .unwrap();
    assert_eq!(got.len(), ks.len(), "every row, from the four shards");
    assert_eq!(
        reader.prepared.lock().unwrap().len(),
        4,
        "each copy readied"
    );
    assert_eq!(reader.most.load(Ordering::SeqCst), 4, "side by side");
    assert_eq!(
        reader.in_runtime.load(Ordering::SeqCst),
        4,
        "every wait in the caller's runtime"
    );
}

// ----- a batch of keys over several shards asks their units at once -------

/// A reader of every shard unit on engine `leader` whose gets take 100 ms
/// (a round trip to another node), counting how many ran at once and
/// whether each ran under the statement's read policy.
struct SlowGets {
    leader: Engine,
    gets: Mutex<Vec<u64>>,
    running: AtomicUsize,
    most: AtomicUsize,
    in_policy: AtomicUsize,
}

impl UnitReader for SlowGets {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        if crate::reads::current().is_some() {
            self.in_policy.fetch_add(1, Ordering::SeqCst);
        }
        std::thread::sleep(Duration::from_millis(100));
        self.gets.lock().unwrap().push(at.unit);
        let r = self.leader.read_at_keys(at, keys);
        self.running.fetch_sub(1, Ordering::SeqCst);
        r
    }
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        self.leader.read_at_scan(at, req)
    }
}

/// SE2450 (SE2408's follow-up): a multi-key read whose keys sit in four
/// shard units led elsewhere asks the four leaders at once, not one after
/// another: about 100 ms, not 400, each get under the statement's read
/// policy, and the answers in the order the keys were given.
#[test]
fn a_batch_asks_its_remote_units_at_once() {
    let dir = TempDir::new("readat-gets-parallel");
    let e = open(&dir);
    let ids: Vec<u32> = (0..64).collect();
    let ks: Vec<Vec<u8>> = ids.iter().map(|&i| logical(i)).collect();
    let vals: Vec<String> = ids.iter().map(|i| format!("v{i}")).collect();
    let rows_in: Vec<(&[u8], Option<&str>)> = ks
        .iter()
        .zip(&vals)
        .map(|(k, v)| (k.as_slice(), Some(v.as_str())))
        .collect();
    put(&e, &rows_in);
    split_in_four(&e);
    let reader = Arc::new(SlowGets {
        leader: e.clone(),
        gets: Mutex::new(Vec::new()),
        running: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
        in_policy: AtomicUsize::new(0),
    });
    let p: Arc<dyn CommitPath> = Arc::new(ThroughCopies {
        local: e.clone(),
        reader: Arc::clone(&reader),
    });
    // Keys in reverse with a missing one in the middle: answers stay
    // aligned with the keys as given.
    let mut want: Vec<Vec<u8>> = ks.iter().rev().cloned().collect();
    want.insert(10, logical(9_999));
    let refs: Vec<&[u8]> = want.iter().map(Vec::as_slice).collect();
    let policy = crate::reads::ReadPolicy::new(crate::reads::ReadMode::Exact, Duration::ZERO, 0);
    let t0 = std::time::Instant::now();
    let got = crate::reads::sync_scope(policy, || {
        let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
        t.get_snapshot_many(&refs)
    })
    .unwrap();
    let took = t0.elapsed();
    let mut expect: Vec<Option<Bytes>> = vals.iter().rev().map(|v| Some(b(v))).collect();
    expect.insert(10, None);
    assert_eq!(got, expect, "every key's own row, in the order given");
    let mut units = reader.gets.lock().unwrap().clone();
    units.sort_unstable();
    let n = units.len();
    units.dedup();
    assert_eq!(units.len(), 4, "the four shards' leaders asked: {units:?}");
    assert_eq!(n, 4, "once each");
    assert_eq!(
        reader.most.load(Ordering::SeqCst),
        4,
        "asked one after another ({took:?})"
    );
    assert_eq!(
        reader.in_policy.load(Ordering::SeqCst),
        4,
        "under the policy"
    );
    eprintln!("a_batch_asks_its_remote_units_at_once: {took:?}");
}

/// SE2450: with the units asked at once, one unit's uncertainty answer is
/// the read's error, and the statement restarts from it as before (the
/// other units' answers are dropped with the read).
#[test]
fn an_uncertain_unit_in_a_batch_fails_the_read_as_before() {
    struct OneUnsure {
        leader: Engine,
        unsure: u64,
        calls: AtomicUsize,
    }
    impl UnitReader for OneUnsure {
        fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if at.unit == self.unsure {
                return Ok(RemoteRead {
                    outcome: ReadOutcome::Uncertain(Uncertain {
                        ts: Ts(at.rts.0 + 5),
                        key: Vec::new(),
                    }),
                    observed: at.rts,
                    waited: Duration::ZERO,
                });
            }
            self.leader.read_at_keys(at, keys)
        }
        fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
            self.leader.read_at_scan(at, req)
        }
    }
    let dir = TempDir::new("readat-gets-unsure");
    let e = open(&dir);
    let ks: Vec<Vec<u8>> = (0..64).map(logical).collect();
    let rows_in: Vec<(&[u8], Option<&str>)> =
        ks.iter().map(|k| (k.as_slice(), Some("v"))).collect();
    put(&e, &rows_in);
    split_in_four(&e);
    let unsure = crate::shards::shard_unit(TENANT, 4).unwrap().0;
    let reader = Arc::new(OneUnsure {
        leader: e.clone(),
        unsure,
        calls: AtomicUsize::new(0),
    });
    let p: Arc<dyn CommitPath> = Arc::new(ThroughCopies {
        local: e.clone(),
        reader: Arc::clone(&reader),
    });
    let refs: Vec<&[u8]> = ks.iter().map(Vec::as_slice).collect();
    let mut t = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    t.begin_statement();
    let rts = t.read_ts();
    let err = t.get_snapshot_many(&refs).unwrap_err();
    assert_eq!(
        uncertain_of(&err).map(|u| u.ts),
        Some(Ts(rts.0 + 5)),
        "{err}"
    );
    assert!(reader.calls.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        t.restart_statement().unwrap(),
        Some(Ts(rts.0 + 5)),
        "the statement restarts at the conflicting version"
    );
}

// ----- staleseq: a bounded reader's tenant copy under a view above it -----

/// Engine `local` as a node holding a copy of the tenant's unit that it
/// doesn't lead, applied up to `applied`: its follower read gives that
/// timestamp at once, as `Engine::follower_barrier` does for a bounded
/// read the copy may serve without a barrier (`bounded_barrier` answers
/// `Served::Local`). Shard units are read on their leader through
/// `reader`; nothing is led here.
struct LaggingTenant {
    local: Engine,
    reader: Arc<Direct>,
    applied: Ts,
    follows_asked: AtomicUsize,
    /// `hold_copy_at` calls; the copy never catches up, so any above
    /// `applied` fails (retryable), unless `catches_up` is set.
    holds_asked: AtomicUsize,
    /// The copy catches up during the wait: `hold_copy_at` runs the real
    /// `Engine::hold_copy_at` on this replicated engine (its readable
    /// timestamp of the tenant unit standing for the copy's), while a
    /// thread applies X's tenant half (`key` = `value` at `x`) to `local`'s
    /// store after `after`, then raises the readable timestamp past `x`.
    catches_up: Option<CatchUp>,
}

struct CatchUp {
    copy: Engine,
    key: Vec<u8>,
    value: &'static str,
    x: Ts,
    after: Duration,
}

impl CommitPath for LaggingTenant {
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
    fn leader_epoch_of(&self, _unit: u64) -> u64 {
        0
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
        Ok(self.follower_read_epoch(unit)?.0)
    }
    fn follower_read_epoch(&self, unit: u64) -> Result<(Option<Ts>, u64)> {
        if crate::shards::shard_of_unit(UnitId(unit)).is_some() {
            return Ok((None, 0));
        }
        self.follows_asked.fetch_add(1, Ordering::Relaxed);
        Ok((Some(self.applied), 0))
    }
    fn hold_copy_at(&self, unit: u64, ts: Ts) -> Result<()> {
        self.holds_asked.fetch_add(1, Ordering::Relaxed);
        if ts <= self.applied {
            return Ok(());
        }
        if let Some(c) = &self.catches_up {
            let unit = UnitId(unit);
            c.copy.test_set_readable(unit, self.applied);
            let local = self.local.clone();
            let copy = c.copy.clone();
            let (key, value, x, after) = (c.key.clone(), c.value, c.x, c.after);
            let applier = std::thread::spawn(move || {
                std::thread::sleep(after);
                let mut raw = Vec::new();
                crate::txn::mvcc::encode_value_into(&mut raw, Some(value.as_bytes()));
                let mut batch = crate::store::StoreBatch::new();
                batch.put(crate::store::Cf::Data, crate::keys::versioned(&key, x), raw);
                CommitPath::store(&local)
                    .write(&batch, crate::store::WalMode::Off)
                    .unwrap();
                copy.test_set_readable(unit, Ts(ts.0.max(x.0)));
            });
            let r = c.copy.hold_copy_at(unit, ts, Duration::from_secs(2));
            applier.join().unwrap();
            return r;
        }
        Err(SprigError::new(
            SprigCode::ShardMoved,
            "the copy doesn't hold the view's timestamp (test)",
        ))
    }
    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        CommitPath::place_key(&self.local, key)
    }
    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        CommitPath::place_range(&self.local, range)
    }
    fn remote_reads(&self) -> bool {
        true
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        crate::shards::shard_of_unit(UnitId(unit))
            .map(|_| Arc::clone(&self.reader) as Arc<dyn UnitReader>)
    }
}

/// The two halves of commit X: a row of the tenant's own unit (`t`) and a
/// row of shard 2 (`s`), both "old" before X and "new" after.
struct TornSetup {
    _dirs: (TempDir, TempDir),
    a: Engine,
    path: Arc<LaggingTenant>,
    t: Vec<u8>,
    s: Vec<u8>,
    /// X's commit timestamp (its shard half, on the shard's leader).
    x: Ts,
}

/// Engine `a` holds the tenant unit's copy with `t = old` (applied at
/// `a`'s visible timestamp then); engine `b` leads shard 2, `s = old`
/// below that and `s = new` (X's shard half) above it. X's tenant half
/// (`t = new`) is on the tenant unit's leader and not yet applied on
/// `a`'s copy. With `caught_up`, the copy holds X: `t = new` is applied
/// on `a` after X, and the copy's applied timestamp is above X's.
fn torn_setup(caught_up: bool) -> TornSetup {
    let da = TempDir::new("staleseq-a");
    let db = TempDir::new("staleseq-b");
    let copy_node = open(&da);
    let leader_node = open(&db);
    let tkey = key_in(TENANT, 0, "t");
    let skey = key("s");
    put(&leader_node, &[(&skey, Some("old"))]);
    copy_node
        .txn_shared()
        .observe(leader_node.txn_shared().now());
    put(&copy_node, &[(&tkey, Some("old"))]);
    let mut applied = copy_node.txn_shared().visible_ts();
    leader_node
        .txn_shared()
        .observe(copy_node.txn_shared().now());
    put(&leader_node, &[(&skey, Some("new"))]);
    let x_ts = leader_node.txn_shared().visible_ts();
    assert!(
        x_ts > applied,
        "X ({}) is above the copy's {}",
        x_ts.0,
        applied.0
    );
    if caught_up {
        copy_node.txn_shared().observe(x_ts);
        put(&copy_node, &[(&tkey, Some("new"))]);
        applied = copy_node.txn_shared().visible_ts();
    }
    let reader = Arc::new(Direct {
        leader: leader_node.clone(),
        calls: AtomicUsize::new(0),
    });
    let path = Arc::new(LaggingTenant {
        local: copy_node.clone(),
        reader,
        applied,
        follows_asked: AtomicUsize::new(0),
        holds_asked: AtomicUsize::new(0),
        catches_up: None,
    });
    TornSetup {
        _dirs: (da, db),
        a: copy_node,
        path,
        t: tkey,
        s: skey,
        x: x_ts,
    }
}

fn bounded_policy() -> crate::reads::ReadPolicy {
    crate::reads::ReadPolicy::new(
        crate::reads::ReadMode::Bounded {
            max_lag: Duration::from_secs(5),
        },
        Duration::ZERO,
        0,
    )
}

fn restarts_of(e: &Engine) -> u64 {
    e.txn_shared()
        .stats
        .uncertain_restarts
        .load(Ordering::Relaxed)
}

fn torn(t: Option<&[u8]>, s: Option<&[u8]>) -> bool {
    t != s
}

/// rt4's gap (b), variant (i): a bounded reader session reads the tenant
/// unit's row on its lagging copy (the view opens at the copy's applied
/// timestamp), then the shard row on its leader, which answers `Uncertain`
/// for X; the statement restarts at X's timestamp. Its second attempt must
/// not read X's shard half without X's tenant half: the copy doesn't hold
/// the unit at the restarted view, so the read waits for it or fails
/// (retryable), never answers from it.
#[test]
fn staleseq_a_restarted_bounded_view_never_reads_its_tenant_copy_below_it() {
    let st = torn_setup(false);
    let p: Arc<dyn CommitPath> = st.path.clone();
    let before = restarts_of(&st.a);
    let mut txn = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    let got = crate::reads::sync_scope(bounded_policy(), || {
        txn.restarting(|txn| {
            let tv = txn.get_snapshot(&st.t)?;
            let sv = txn.get_snapshot(&st.s)?;
            Ok((tv, sv))
        })
    });
    let restarts = restarts_of(&st.a) - before;
    let view = txn.read_view();
    txn.rollback();
    println!(
        "staleseq (i): restarts {restarts}, follows {}, holds {}, X at {}, view {:?}, answer {:?}",
        st.path.follows_asked.load(Ordering::Relaxed),
        st.path.holds_asked.load(Ordering::Relaxed),
        st.x.0,
        view.map(|v| v.0),
        got.as_ref().map(|(t, s)| (t.clone(), s.clone()))
    );
    assert!(restarts >= 1, "the shard read restarted the statement");
    assert_eq!(
        st.path.holds_asked.load(Ordering::Relaxed),
        1,
        "the restarted view waited for the copy"
    );
    match &got {
        Err(e) => assert_eq!(e.code(), Some(SprigCode::ShardMoved), "{e}"),
        Ok(_) => panic!("the copy never holds the restarted view: no answer from it"),
    }
    if let Ok((tv, sv)) = &got {
        assert!(
            !torn(tv.as_deref(), sv.as_deref()),
            "torn read after a restart: tenant row {tv:?}, shard row {sv:?} (X at {})",
            st.x.0
        );
    }
}

/// Variant (ii): the shard row is read first, so the view opens at this
/// node's visible timestamp (above X here, as after any reply that moved
/// its clock), then the tenant row on the lagging copy. No restart is
/// involved.
#[test]
fn staleseq_a_bounded_view_opened_by_a_remote_read_never_reads_its_tenant_copy_below_it() {
    let st = torn_setup(false);
    // This node's clock and views are past X (a reply observed it).
    st.a.txn_shared().observe(st.x);
    let p: Arc<dyn CommitPath> = st.path.clone();
    let mut txn = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
    let got = crate::reads::sync_scope(bounded_policy(), || {
        txn.restarting(|txn| {
            let sv = txn.get_snapshot(&st.s)?;
            let tv = txn.get_snapshot(&st.t)?;
            Ok((tv, sv))
        })
    });
    let view = txn.read_view();
    txn.rollback();
    assert_eq!(
        st.path.holds_asked.load(Ordering::Relaxed),
        1,
        "the view above the copy waited for it"
    );
    match &got {
        Err(e) => assert_eq!(e.code(), Some(SprigCode::ShardMoved), "{e}"),
        Ok(_) => panic!("the copy never holds the view: no answer from it"),
    }
    println!(
        "staleseq (ii): follows {}, holds {}, X at {}, view {:?}, answer {:?}",
        st.path.follows_asked.load(Ordering::Relaxed),
        st.path.holds_asked.load(Ordering::Relaxed),
        st.x.0,
        view.map(|v| v.0),
        got.as_ref().map(|(t, s)| (t.clone(), s.clone()))
    );
    if let Ok((tv, sv)) = &got {
        assert!(
            !torn(tv.as_deref(), sv.as_deref()),
            "torn read, view opened by the remote read: tenant row {tv:?}, shard row {sv:?} (X at {})",
            st.x.0
        );
    }
}

/// Control: with the copy holding X (its applied timestamp above X's),
/// both orders read X whole.
#[test]
fn staleseq_a_caught_up_tenant_copy_reads_whole_in_both_orders() {
    for tenant_first in [true, false] {
        let st = torn_setup(true);
        let p: Arc<dyn CommitPath> = st.path.clone();
        let mut txn = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
        let got = crate::reads::sync_scope(bounded_policy(), || {
            txn.restarting(|txn| {
                if tenant_first {
                    let tv = txn.get_snapshot(&st.t)?;
                    let sv = txn.get_snapshot(&st.s)?;
                    Ok((tv, sv))
                } else {
                    let sv = txn.get_snapshot(&st.s)?;
                    let tv = txn.get_snapshot(&st.t)?;
                    Ok((tv, sv))
                }
            })
        })
        .unwrap();
        txn.rollback();
        assert_eq!(
            got,
            (Some(b("new")), Some(b("new"))),
            "tenant first {tenant_first}"
        );
    }
}

/// SE2643: `Engine::hold_copy_at` returns at once when the copy holds the
/// unit at the timestamp, and otherwise waits for its readable timestamp
/// (asking the leader to close there) and fails retryably once `wait`
/// runs out, never answering early (here replication never started, so
/// nothing closes the unit).
#[test]
fn staleseq_holding_a_copy_at_a_view_waits_for_it_or_fails_retryably() {
    let dir = TempDir::new("staleseq-hold");
    let e = open_with(&dir, true);
    let unit = UnitId(shard_unit());
    let readable = Ts(e.unit_readable_ts(unit));
    e.hold_copy_at(unit, readable, Duration::from_millis(30))
        .unwrap();
    let ahead = e.txn_shared().now();
    assert!(readable < ahead);
    let t0 = std::time::Instant::now();
    let err = e
        .hold_copy_at(unit, ahead, Duration::from_millis(30))
        .unwrap_err();
    let took = t0.elapsed();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err}");
    assert!(
        took >= Duration::from_millis(30),
        "it waited first ({took:?})"
    );
    // Led here: nothing to wait for.
    let _ = e.lead(unit);
    e.hold_copy_at(unit, e.txn_shared().now(), Duration::from_millis(30))
        .unwrap();
}

/// SE2643's success path (review21 L5): a bounded view above the tenant
/// copy waits in the real `Engine::hold_copy_at` while the copy catches up
/// (X's tenant half is applied during the wait, then the copy's readable
/// timestamp passes the view), and the read comes back whole, in both
/// orders: after an uncertainty restart, and with the view opened by the
/// shard read.
#[test]
fn staleseq_a_view_above_its_tenant_copy_reads_whole_once_the_copy_catches_up() {
    for tenant_first in [true, false] {
        let st = torn_setup(false);
        if !tenant_first {
            st.a.txn_shared().observe(st.x);
        }
        let dc = TempDir::new("staleseq-copy");
        let copy = open_with(&dc, true);
        let path = Arc::new(LaggingTenant {
            local: st.a.clone(),
            reader: Arc::clone(&st.path.reader),
            applied: st.path.applied,
            follows_asked: AtomicUsize::new(0),
            holds_asked: AtomicUsize::new(0),
            catches_up: Some(CatchUp {
                copy,
                key: st.t.clone(),
                value: "new",
                x: st.x,
                after: Duration::from_millis(30),
            }),
        });
        let p: Arc<dyn CommitPath> = path.clone();
        let mut txn = Txn::begin_on(Arc::clone(&p), TxnOptions::mariadb());
        let t0 = std::time::Instant::now();
        let got = crate::reads::sync_scope(bounded_policy(), || {
            txn.restarting(|txn| {
                if tenant_first {
                    let tv = txn.get_snapshot(&st.t)?;
                    let sv = txn.get_snapshot(&st.s)?;
                    Ok((tv, sv))
                } else {
                    let sv = txn.get_snapshot(&st.s)?;
                    let tv = txn.get_snapshot(&st.t)?;
                    Ok((tv, sv))
                }
            })
        });
        let took = t0.elapsed();
        txn.rollback();
        let got = got.unwrap_or_else(|e| panic!("tenant first {tenant_first}: {e}"));
        assert_eq!(
            got,
            (Some(b("new")), Some(b("new"))),
            "tenant first {tenant_first}: whole once the copy caught up"
        );
        assert_eq!(path.holds_asked.load(Ordering::Relaxed), 1);
        assert!(
            took >= Duration::from_millis(30),
            "tenant first {tenant_first}: it waited for the copy ({took:?})"
        );
    }
}

/// Review21 L6: `Engine::hold_copy_at`'s wait for commits across units
/// prepared here runs off the runtime's worker and within the same bound
/// as the wait for the readable timestamp. On a runtime with one worker,
/// another task keeps running while it waits, and a record that never
/// finishes fails the wait at its bound, not `CROSS_READ_WAIT` later.
#[test]
fn staleseq_holding_a_copy_waits_for_prepared_commits_off_the_worker_within_its_bound() {
    let dir = TempDir::new("staleseq-hold-prepared");
    let e = open_with(&dir, true);
    let unit = UnitId(shard_unit());
    e.test_hold_prepared(unit, b"a prepare record".to_vec());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ticks = Arc::new(AtomicUsize::new(0));
    let (took, r, during) = rt.block_on(async {
        let t = Arc::clone(&ticks);
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(5)).await;
                t.fetch_add(1, Ordering::SeqCst);
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let before = ticks.load(Ordering::SeqCst);
        let e2 = e.clone();
        let held = tokio::spawn(async move {
            let t0 = std::time::Instant::now();
            let ts = Ts(e2.unit_readable_ts(unit));
            let r = e2.hold_copy_at(unit, ts, Duration::from_millis(300));
            (t0.elapsed(), r)
        });
        let (took, r) = held.await.unwrap();
        let during = ticks.load(Ordering::SeqCst) - before;
        ticker.abort();
        (took, r, during)
    });
    println!("staleseq L6: took {took:?}, other task's ticks meanwhile {during}");
    let err = r.unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardMoved), "{err}");
    assert!(
        took < Duration::from_secs(2),
        "one bound for the whole wait ({took:?})"
    );
    assert!(
        during >= 10,
        "the runtime's other task ran while it waited ({during} ticks in {took:?})"
    );
}
