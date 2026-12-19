//! `UnitPeer`'s server half on a one-node engine (every unit is led
//! here): the tenant wall, request checks, paging, and the reader's reply
//! and status handling.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{EngineConfig, StoreKind};

use super::*;

const TENANT: u64 = 7;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-unitpeer-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &Path) -> Engine {
    let mut cfg = EngineConfig::new(dir);
    cfg.store = StoreKind::Mem;
    cfg.checkpoint_interval = Duration::ZERO;
    Engine::open(cfg).unwrap()
}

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

fn unit() -> u64 {
    sprig_engine::shards::shard_unit(TENANT, 2).unwrap().0
}

fn at(e: &Engine) -> UnitReadAt {
    UnitReadAt {
        txn: Some(UnitTxnRef {
            unit: unit(),
            tenant: TENANT,
            coord_node: 1,
            coord_txn: 9,
            coord_epoch: 1,
            start_ts: 0,
            isolation: 0,
        }),
        rts: e.txn_shared().visible_ts().0,
        uncertainty_limit: 0,
    }
}

fn put_rows(e: &Engine, n: usize) -> Vec<Vec<u8>> {
    let ks: Vec<Vec<u8>> = (0..n).map(|i| key(&format!("k{i:03}"))).collect();
    let mut t = e.begin(TxnOptions::mariadb()).unwrap();
    for k in &ks {
        t.put(k.clone(), Bytes::from_static(b"v")).unwrap();
    }
    t.commit().unwrap().wait().unwrap();
    ks
}

fn rows_of(r: UnitReadReply) -> UnitRows {
    match r.outcome {
        Some(unit_read_reply::Outcome::Rows(r)) => r,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn scan_req(e: &Engine, limit: u32, reverse: bool, resume: Vec<u8>) -> UnitScanRequest {
    let r = sprig_engine::keys::shard_range(TENANT, 2);
    UnitScanRequest {
        at: Some(at(e)),
        start: r.start,
        end: r.end.unwrap(),
        reverse,
        limit,
        resume_after: resume,
        keys_only: false,
        filter: Vec::new(),
    }
}

#[tokio::test]
async fn scans_page_through_a_unit_in_order() {
    let dir = TempDir::new("page");
    let e = open(&dir.0);
    let ks = put_rows(&e, 7);
    let mut got = Vec::new();
    let mut resume = Vec::new();
    let mut pages = 0;
    loop {
        let r = rows_of(
            serve_scan(e.clone(), scan_req(&e, 3, false, resume))
                .await
                .unwrap(),
        );
        pages += 1;
        got.extend(r.rows.into_iter().map(|row| row.key));
        if !r.more {
            break;
        }
        resume = r.resume;
    }
    assert_eq!(pages, 3);
    assert_eq!(got, ks);
    // Reverse, one page.
    let r = rows_of(
        serve_scan(e.clone(), scan_req(&e, 0, true, Vec::new()))
            .await
            .unwrap(),
    );
    let mut want = ks.clone();
    want.reverse();
    assert_eq!(
        r.rows.into_iter().map(|row| row.key).collect::<Vec<_>>(),
        want
    );
    assert!(!r.more);
}

#[tokio::test]
async fn a_filter_this_node_cannot_apply_answers_every_row() {
    // No tenant services here, then a filter of another format: every row
    // of the page comes back, none counted as left out (SE2240).
    let dir = TempDir::new("filter");
    let e = open(&dir.0);
    let ks = put_rows(&e, 5);
    for filter in [vec![1, 2, 3], vec![99]] {
        let mut req = scan_req(&e, 0, false, Vec::new());
        req.filter = filter;
        let r = rows_of(serve_scan(e.clone(), req).await.unwrap());
        assert_eq!(
            r.rows.into_iter().map(|row| row.key).collect::<Vec<_>>(),
            ks
        );
        assert_eq!(r.scanned, 0);
    }
}

#[tokio::test]
async fn gets_answer_found_keys_in_request_order() {
    let dir = TempDir::new("get");
    let e = open(&dir.0);
    let ks = put_rows(&e, 3);
    let missing = key("zz");
    let keys = vec![ks[2].clone(), missing.clone(), ks[0].clone()];
    let reply = serve_get(
        e.clone(),
        UnitGetRequest {
            at: Some(at(&e)),
            keys: keys.clone(),
        },
    )
    .await
    .unwrap();
    assert!(reply.observed > 0);
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let aligned = get_reply(&refs, reply).unwrap();
    match aligned.outcome {
        ReadOutcome::Rows(v) => assert_eq!(
            v,
            vec![
                Some(Bytes::from_static(b"v")),
                None,
                Some(Bytes::from_static(b"v"))
            ]
        ),
        ReadOutcome::Uncertain(_) => panic!("uncertain"),
    }
}

#[tokio::test]
async fn the_tenant_wall_refuses_other_tenants_keys_and_units() {
    let dir = TempDir::new("wall");
    let e = open(&dir.0);
    put_rows(&e, 1);
    // Another tenant's key under this tenant's scope.
    let err = serve_get(
        e.clone(),
        UnitGetRequest {
            at: Some(at(&e)),
            keys: vec![key_in(TENANT + 1, 2, "k000")],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    // A unit that isn't the tenant's.
    let mut a = at(&e);
    if let Some(t) = a.txn.as_mut() {
        t.tenant = TENANT + 1;
    }
    let err = serve_get(
        e.clone(),
        UnitGetRequest {
            at: Some(a),
            keys: vec![key_in(TENANT + 1, 2, "k000")],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    // A range past the unit's keys.
    let mut req = scan_req(&e, 0, false, Vec::new());
    req.end = sprig_engine::keys::shard_range(TENANT, 3).end.unwrap();
    let err = serve_scan(e.clone(), req).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn malformed_requests_are_refused() {
    let dir = TempDir::new("bad");
    let e = open(&dir.0);
    let err = serve_get(
        e.clone(),
        UnitGetRequest {
            at: None,
            keys: Vec::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let mut a = at(&e);
    a.rts = 0;
    let err = serve_get(
        e.clone(),
        UnitGetRequest {
            at: Some(a),
            keys: Vec::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let mut a = at(&e);
    if let Some(t) = a.txn.as_mut() {
        t.isolation = 3;
    }
    let err = serve_get(
        e.clone(),
        UnitGetRequest {
            at: Some(a),
            keys: Vec::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.code(),
        tonic::Code::InvalidArgument,
        "SERIALIZABLE goes through Lock"
    );
    let err = serve_get(
        e.clone(),
        UnitGetRequest {
            at: Some(at(&e)),
            keys: vec![key("a"); MAX_GET_KEYS + 1],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let mut req = scan_req(&e, 0, false, Vec::new());
    req.end = Vec::new();
    assert_eq!(
        serve_scan(e.clone(), req).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    let req = scan_req(&e, 0, false, key_in(TENANT, 3, "x"));
    assert_eq!(
        serve_scan(e.clone(), req).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    let err = UnitPeerService
        .ingest(tonic::Request::new(UnitIngestRequest::default()))
        .await
        .unwrap_err();
    // No tenant: refused at the tenant wall (n2-m16 step 4 serves Ingest).
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
}

#[test]
fn a_not_led_status_names_the_leader_and_reads_back_as_39110() {
    let s = not_led_status(unit(), 2, "10.0.0.2:7403".to_owned());
    assert_eq!(s.code(), tonic::Code::FailedPrecondition);
    let n = not_led_of(&s).unwrap();
    assert_eq!(
        (n.unit, n.leader_node, n.leader_addr.as_str()),
        (unit(), 2, "10.0.0.2:7403")
    );
    assert!(matches!(status_err(&s), CallErr::NotLed(Some(2))));
    let e = sprig_api::status::from_status(&s);
    assert_eq!(e.code(), Some(SprigCode::ShardMoved));
    let unknown = not_led_status(unit(), 0, String::new());
    assert!(matches!(status_err(&unknown), CallErr::NotLed(None)));
    // A bare transport failure is retried; a refusal is not.
    assert!(matches!(
        status_err(&tonic::Status::unavailable("connection refused")),
        CallErr::Retry(_)
    ));
    assert!(matches!(
        status_err(&tonic::Status::permission_denied("no")),
        CallErr::Fatal(_)
    ));
}

#[test]
fn replies_turn_into_reads() {
    let reply = UnitReadReply {
        outcome: Some(unit_read_reply::Outcome::Uncertain(UnitUncertain {
            ts: 77,
            key: b"k".to_vec(),
        })),
        observed: 80,
        waited_us: 1500,
    };
    let r = scan_reply(reply).unwrap();
    assert_eq!(r.observed, Ts(80));
    assert_eq!(r.waited, Duration::from_micros(1500));
    assert!(matches!(r.outcome, ReadOutcome::Uncertain(u) if u.ts == Ts(77)));
    let page = scan_reply(UnitReadReply {
        outcome: Some(unit_read_reply::Outcome::Rows(UnitRows {
            rows: vec![UnitRow {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            }],
            more: true,
            resume: b"a".to_vec(),
            scanned: 0,
        })),
        observed: 1,
        waited_us: 0,
    })
    .unwrap();
    match page.outcome {
        ReadOutcome::Rows(p) => {
            assert!(p.more);
            assert_eq!(p.resume.as_deref(), Some(&b"a"[..]));
        }
        ReadOutcome::Uncertain(_) => panic!("uncertain"),
    }
    // Rows for keys not asked for are an error.
    let bad = UnitReadReply {
        outcome: Some(unit_read_reply::Outcome::Rows(UnitRows {
            rows: vec![UnitRow {
                key: b"x".to_vec(),
                value: Vec::new(),
            }],
            more: false,
            resume: Vec::new(),
            scanned: 0,
        })),
        observed: 1,
        waited_us: 0,
    };
    assert!(get_reply(&[b"a"], bad).is_err());
}

/// A read at `unit` from a coordinator on this node (`route`'s input).
fn read_at(unit: u64) -> ReadAt {
    ReadAt {
        unit,
        tenant: TENANT,
        txn: 1,
        isolation: Isolation::RepeatableRead,
        rts: Ts(1 << 16),
        uncertainty_limit: Ts(0),
        observed: Ts(0),
    }
}

/// SE2641's fail-closed path (IMPOSSIBLE.md row 17): a node that knows no
/// leader for the unit (outside the home DC it has no descriptor for it)
/// keeps looking it up every `ROUTE_PAUSE`, then fails with a retryable
/// 39110 after `ROUTE_WAIT`. It reads nothing, here or anywhere.
#[test]
fn a_read_with_no_leader_known_fails_closed_after_route_wait() {
    use std::cell::Cell;
    use std::rc::Rc;
    let u = unit();
    let lookups = Rc::new(Cell::new(0u32));
    let seen = Rc::clone(&lookups);
    let _seam = node_engine::leader_seam::set(move |asked| {
        (asked == u).then(|| {
            seen.set(seen.get() + 1);
            UnitLeader::Unknown
        })
    });
    let at = read_at(u);
    let call = Call::Get(UnitGetRequest {
        at: Some(read_at_msg(&at)),
        keys: vec![key("a")],
    });
    let read_here = Cell::new(false);
    let answered = Cell::new(false);
    let started = Instant::now();
    let r: Result<()> = route(
        &at,
        &call,
        |_| {
            read_here.set(true);
            Ok(())
        },
        |_| {
            answered.set(true);
            Ok(())
        },
    );
    let took = started.elapsed();
    let e = r.expect_err("a read with no leader known must fail");
    assert_eq!(e.code(), Some(SprigCode::ShardMoved), "{e}");
    assert!(e.to_string().contains("no leader known"), "{e}");
    assert!(!read_here.get(), "the read ran on this node");
    assert!(!answered.get(), "a reply came back from somewhere");
    assert!(
        took >= ROUTE_WAIT.saturating_sub(ROUTE_PAUSE)
            && took < ROUTE_WAIT + Duration::from_secs(1),
        "failed after {took:?}, not about ROUTE_WAIT ({ROUTE_WAIT:?})"
    );
    let min = u32::try_from(ROUTE_WAIT.as_millis() / ROUTE_PAUSE.as_millis()).unwrap() - 2;
    assert!(
        lookups.get() >= min,
        "the leader was looked up {} times in {took:?}, not every {ROUTE_PAUSE:?}",
        lookups.get()
    );
}

/// The seam itself: another thread doesn't see this thread's answer, and
/// none is left once its guard drops.
#[test]
fn the_seam_is_per_thread_and_cleared() {
    let u = unit();
    {
        let _seam = node_engine::leader_seam::set(|_| Some(UnitLeader::Node(9)));
        assert_eq!(
            node_engine::leader_seam::answer(u),
            Some(UnitLeader::Node(9))
        );
        assert_eq!(node_engine::unit_leader(u), UnitLeader::Node(9));
        let other = std::thread::spawn(move || node_engine::leader_seam::answer(u))
            .join()
            .unwrap();
        assert_eq!(other, None, "another thread saw this thread's answer");
    }
    assert_eq!(node_engine::leader_seam::answer(u), None);
}
