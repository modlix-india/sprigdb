//! `UnitPeer` (N2 M12, seam S3; SE1602 to SE1605): reads of a unit at a
//! timestamp on the node that leads it, for transactions coordinated on
//! other nodes.
//!
//! ```text
//! coordinator (a Txn's snapshot read of a shard led elsewhere, with
//!   replication.global_snapshot on)
//!     the engine asks PeerReader (installed by start()):
//!     unit led here (moved back) -> Engine::read_at_keys / read_at_scan
//!     led by node n -> UnitPeer.Get / Scan to n's peer listener (mutual
//!       TLS), blocking the transaction's thread (block_in_place on a
//!       runtime worker) on this module's own small runtime
//!     FAILED_PRECONDITION + UnitNotLed, UNAVAILABLE, transport errors ->
//!       looked up again after ROUTE_PAUSE, until ROUTE_WAIT (a read is
//!       idempotent); then 39110
//! leader (UnitPeerService on the peer listener)
//!     the tenant wall: the unit is the tenant's, every key or range inside
//!       the unit's keys (PERMISSION_DENIED)
//!     this node leads the unit (FAILED_PRECONDITION with UnitNotLed: the
//!       leader it knows and its peer address)
//!     Engine::read_at_* on a blocking thread: leader barrier, timestamp
//!       cache, waits for commits at or below rts, read, Uncertain
//! ```
//!
//! `Ingest` and `Backfill` (n2-m16 step 4, SE1666) serve an online index
//! build's backfill: [`crate::backfill_peer`] holds both sides. `Lock`,
//! `Prepare`, `Release`, `Resolve` and `Outcome` are the remote participant
//! (n2-m13, seam S2): [`participant`] holds both sides.
//!
//! `SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on|off` overrides the setting (tests,
//! benchmarks).

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use prost::Message;
use sprig_api::proto::internal::unit_peer_client::UnitPeerClient;
use sprig_api::proto::internal::unit_peer_server::{UnitPeer, UnitPeerServer};
use sprig_api::proto::internal::{
    UnitBackfillReply, UnitBackfillRequest, UnitGetRequest, UnitIngestReply, UnitIngestRequest,
    UnitLockReply, UnitLockRequest, UnitNotLed, UnitOutcomeReply, UnitOutcomeRequest,
    UnitPrepareReply, UnitPrepareRequest, UnitReadAt, UnitReadReply, UnitReleaseReply,
    UnitReleaseRequest, UnitResolveReply, UnitResolveRequest, UnitRow, UnitRows, UnitScanRequest,
    UnitTxnRef, UnitUncertain, unit_read_reply,
};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::KeyRange;
use sprig_engine::txn::remote::{MAX_GET_KEYS, check_scope, not_led};
use sprig_engine::txn::remote::{ReferencePolicy, ReferenceServed};
use sprig_engine::txn::{
    Isolation, ReadAt, ReadOutcome, RemoteRead, ScanPage, ScanReq, Uncertain, UnitReader,
};
use sprig_engine::{Engine, Ts};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use crate::node_engine::{self, UnitLeader};

pub mod participant;

/// `replication.global_snapshot`: snapshot reads of shards led on other
/// nodes go to their leaders at the transaction's timestamp. On by default
/// since N2 M12's gate (SE1614); off, a shard led elsewhere is read from
/// this node's copy after a read barrier, and a node beyond the clock
/// bound only leads nothing (SE1610).
pub static GLOBAL_SNAPSHOT: Setting<bool> = Setting {
    key: "replication.global_snapshot",
    default: true,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "Snapshot reads of a shard led on another node are served by that node at the transaction's read timestamp (UnitPeer); off: they read this node's copy after a read barrier",
};
sprig_settings::register!(GLOBAL_SNAPSHOT);

/// Overrides [`GLOBAL_SNAPSHOT`] when set to `on` or `off`.
pub const GLOBAL_SNAPSHOT_VAR: &str = "SPRIGDB_ENGINE_GLOBAL_SNAPSHOT";

/// How long a read keeps looking for its unit's leader (an election's
/// time, with margin).
const ROUTE_WAIT: Duration = Duration::from_secs(5);

/// The pause before looking a moved or unknown leader up again.
const ROUTE_PAUSE: Duration = Duration::from_millis(50);

/// One call's limit: the leader waits up to 5 s for commits at or below the
/// read timestamp.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the switch follows the setting.
const APPLY_EVERY: Duration = Duration::from_secs(2);

/// Largest message either way.
const MAX_MESSAGE: usize = 64 << 20;

/// `google.rpc.Status` detail type of [`UnitNotLed`].
const NOT_LED_URL: &str = "type.googleapis.com/sprig.internal.v1.UnitNotLed";

/// The switch's value from [`GLOBAL_SNAPSHOT_VAR`], when set.
fn env_override() -> Option<bool> {
    match std::env::var(GLOBAL_SNAPSHOT_VAR).ok()?.trim() {
        v if v.eq_ignore_ascii_case("on") || v == "1" || v.eq_ignore_ascii_case("true") => {
            Some(true)
        }
        v if v.eq_ignore_ascii_case("off") || v == "0" || v.eq_ignore_ascii_case("false") => {
            Some(false)
        }
        _ => None,
    }
}

/// Installs the `UnitPeer` reader on the node's engine and keeps the
/// engine's switch in step with [`GLOBAL_SNAPSHOT`] and its uncertainty
/// window with `replication.max_offset_ms` (SE1612), and exports the
/// engine's uncertainty restarts and 1213s (SE1613), until `stop`. Call
/// once, on a replicated node.
pub fn start(stop: sprig_common::CancellationToken) {
    tokio::spawn(async move {
        let mut installed = false;
        let mut part_installed = false;
        loop {
            if let Ok(e) = node_engine::engine() {
                participant::apply(&e, &mut part_installed);
                crate::engine::pushdown::refresh();
                if !installed {
                    e.set_unit_reader(Some(Arc::new(PeerReader)));
                    installed = true;
                }
                let on = env_override().unwrap_or_else(|| crate::ops::setting(&GLOBAL_SNAPSHOT));
                if e.global_snapshot() != on {
                    tracing::info!(on, "replication.global_snapshot");
                    e.set_global_snapshot(on);
                }
                e.set_max_offset_ms(crate::ops::setting(&crate::ops::clock::MAX_OFFSET_MS));
                export_uncertainty(&e);
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(APPLY_EVERY) => {}
            }
        }
    });
}

/// The engine's uncertainty counters (SE1613) and SE2331's restore guard
/// (SE2334: the live loop fails a run on it) as metrics.
fn export_uncertainty(e: &Engine) {
    use std::sync::atomic::Ordering;
    let s = &e.txn_shared().stats;
    metrics::counter!("sprig_snapshot_uncertainty_restarts_total")
        .absolute(s.uncertain_restarts.load(Ordering::Relaxed));
    metrics::counter!("sprig_snapshot_uncertainty_aborts_total")
        .absolute(s.uncertain_aborts.load(Ordering::Relaxed));
    metrics::counter!("sprig_txn_restore_conflicts_total")
        .absolute(s.restore_conflicts.load(Ordering::Relaxed));
}

// ----- the coordinator's side ------------------------------------------------

/// The engine's [`UnitReader`]: `UnitPeer` calls to the unit's leader.
#[derive(Debug, Default)]
pub struct PeerReader;

/// What a call to a leader came back with, besides a reply.
pub(crate) enum CallErr {
    /// It doesn't lead the unit; the leader it knows, if any.
    NotLed(Option<u64>),
    /// Worth trying again (no answer, or a retryable refusal).
    Retry(SprigError),
    /// The answer, as an error.
    Fatal(SprigError),
}

/// Where a read goes.
enum Target {
    Here,
    Node(u64),
    Unknown,
}

#[derive(Clone)]
enum Call {
    Get(UnitGetRequest),
    Scan(UnitScanRequest),
}

impl UnitReader for PeerReader {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        let call = Call::Get(UnitGetRequest {
            at: Some(read_at_msg(at)),
            keys: keys.iter().map(|k| k.to_vec()).collect(),
        });
        blocking(|| {
            route(
                at,
                &call,
                |e| e.read_at_keys(at, keys),
                |reply| get_reply(keys, reply),
            )
        })
    }

    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        let call = Call::Scan(UnitScanRequest {
            at: Some(read_at_msg(at)),
            start: req.range.start.clone(),
            end: req.range.end.clone().unwrap_or_default(),
            reverse: req.reverse,
            limit: u32::try_from(req.limit).unwrap_or(u32::MAX),
            resume_after: req.resume_after.map(<[u8]>::to_vec).unwrap_or_default(),
            keys_only: req.keys_only,
            filter: req.filter.map(<[u8]>::to_vec).unwrap_or_default(),
        });
        blocking(|| route(at, &call, |e| e.read_at_scan(at, req), scan_reply))
    }

    fn copy_ready(&self, unit: u64) -> bool {
        crate::reader::copy_ready(unit)
    }

    fn reference_policy(&self, unit: u64) -> ReferencePolicy {
        reference_policy(sprig_engine::shards::unit_tenant(sprig_engine::UnitId(
            unit,
        )))
    }

    fn reference_read(&self, _unit: u64, served: ReferenceServed, waited: Duration) {
        metrics::counter!("sprig_reference_reads_total", "served" => served.label()).increment(1);
        if matches!(served, ReferenceServed::Copy | ReferenceServed::Behind) {
            metrics::histogram!("sprig_reference_copy_wait_seconds").record(waited.as_secs_f64());
        }
    }
}

/// How this node reads `tenant`'s reference unit where it holds a copy but
/// doesn't lead it (SE2466 4(a), SE2569): `sharding.reference_reads` and
/// `sharding.reference_max_lag_ms` at the tenant's scope (its own rows, its
/// ancestors', the DC's, global). While the tenant's settings aren't known
/// here (SE760) the primary: never looser than a value the tenant may have
/// set.
fn reference_policy(tenant: u64) -> ReferencePolicy {
    use crate::ops::reference::{REFERENCE_MAX_LAG_MS, REFERENCE_READS};
    let reads = crate::reader::tenant_value(&REFERENCE_READS, tenant);
    let lag = crate::reader::tenant_value(&REFERENCE_MAX_LAG_MS, tenant);
    match (reads, lag) {
        (Some(reads), Some(lag)) => ReferencePolicy {
            local: reads.as_ref() != "primary",
            max_lag: Duration::from_millis(lag.max(1)),
        },
        _ => ReferencePolicy {
            local: false,
            ..ReferencePolicy::default()
        },
    }
}

/// Runs `f`, which blocks, off the runtime's worker when on one (through
/// [`crate::offload::block_in_place`]: the wait holds no worker, so the
/// stall guard neither reports nor stops the statement for it; SE1673).
fn blocking<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            crate::offload::block_in_place(f)
        }
        _ => f(),
    }
}

/// This module's runtime for the calls (a transaction's thread may be a
/// worker of any runtime, or none).
fn runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RT: OnceLock<Option<tokio::runtime::Runtime>> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("sprig-unit-read")
            .enable_all()
            .build()
            .ok()
    })
    .as_ref()
    .ok_or_else(|| SprigError::internal("the unit read runtime could not start"))
}

/// Runs `fut` on [`runtime`] and waits for it on this thread.
fn run_blocking<T: Send + 'static>(fut: impl Future<Output = T> + Send + 'static) -> Result<T> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    runtime()?.spawn(async move {
        let _ = tx.send(fut.await);
    });
    rx.recv()
        .map_err(|_| SprigError::internal("a unit read call ended without an answer"))
}

/// This process's start, in milliseconds: the coordinator's epoch.
fn epoch() -> u64 {
    static E: OnceLock<u64> = OnceLock::new();
    *E.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0))
    })
}

fn isolation_code(i: Isolation) -> u32 {
    match i {
        Isolation::RepeatableRead => 0,
        Isolation::ReadCommitted => 1,
        Isolation::Serializable => 3,
    }
}

fn read_at_msg(at: &ReadAt) -> UnitReadAt {
    UnitReadAt {
        txn: Some(UnitTxnRef {
            unit: at.unit,
            tenant: at.tenant,
            coord_node: node_engine::raft_id_from_env().unwrap_or(0),
            coord_txn: at.txn,
            coord_epoch: epoch(),
            start_ts: at.rts.0,
            isolation: isolation_code(at.isolation),
        }),
        rts: at.rts.0,
        uncertainty_limit: at.uncertainty_limit.0,
    }
}

fn moved(e: &SprigError) -> bool {
    e.code() == Some(SprigCode::ShardMoved)
}

fn count(outcome: &'static str) {
    metrics::counter!("sprig_snapshot_remote_reads_total", "outcome" => outcome).increment(1);
}

/// Serves `call` where `at.unit` is led: here with `here`, or on the
/// leader, whose reply `conv` turns into the result; until [`ROUTE_WAIT`].
fn route<R>(
    at: &ReadAt,
    call: &Call,
    here: impl Fn(&Engine) -> Result<R>,
    conv: impl Fn(UnitReadReply) -> Result<R>,
) -> Result<R> {
    let deadline = Instant::now() + ROUTE_WAIT;
    let mut hint: Option<u64> = None;
    loop {
        let target = match node_engine::unit_leader(at.unit) {
            UnitLeader::Here | UnitLeader::Any => Target::Here,
            UnitLeader::Node(n) => Target::Node(n),
            UnitLeader::Unknown => hint.map_or(Target::Unknown, Target::Node),
        };
        let last = match target {
            Target::Here => match here(&node_engine::engine()?) {
                Ok(r) => {
                    count("here");
                    return Ok(r);
                }
                Err(e) if moved(&e) => e,
                Err(e) => return Err(e),
            },
            Target::Unknown => SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: no leader known for unit {} now; retry",
                    at.unit
                ),
            ),
            Target::Node(node) => match call_node(node, call.clone()) {
                Ok(reply) => {
                    let r = conv(reply);
                    count(if r.is_ok() { "remote" } else { "failed" });
                    return r;
                }
                Err(CallErr::NotLed(leader)) => {
                    hint = leader.filter(|l| *l != node);
                    not_led(at.unit)
                }
                Err(CallErr::Retry(e)) => {
                    hint = None;
                    e
                }
                Err(CallErr::Fatal(e)) => {
                    count("failed");
                    return Err(e);
                }
            },
        };
        if Instant::now() + ROUTE_PAUSE > deadline {
            count("failed");
            return Err(last);
        }
        count("rerouted");
        std::thread::sleep(ROUTE_PAUSE);
    }
}

/// `call` to node `node`'s `UnitPeer`.
fn call_node(node: u64, call: Call) -> std::result::Result<UnitReadReply, CallErr> {
    let r = run_blocking(async move {
        let host = crate::forward::host().ok_or_else(|| {
            CallErr::Fatal(SprigError::new(
                SprigCode::ShardMoved,
                "ER_SPRIG_SHARD_MOVED: this node has no peer service to reach the unit's leader",
            ))
        })?;
        let addr = crate::forward::peer_addr(host, node)
            .await
            .map_err(CallErr::Retry)?;
        let ch = crate::forward::channel(host, &addr).map_err(CallErr::Retry)?;
        let mut c = UnitPeerClient::new(ch)
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE);
        let reply = match call {
            Call::Get(g) => {
                let mut req = tonic::Request::new(g);
                req.set_timeout(CALL_TIMEOUT);
                within(&addr, CALL_TIMEOUT, c.get(req)).await
            }
            Call::Scan(s) => {
                let mut req = tonic::Request::new(s);
                req.set_timeout(CALL_TIMEOUT);
                within(&addr, CALL_TIMEOUT, c.scan(req)).await
            }
        };
        reply.map(tonic::Response::into_inner).map_err(|s| {
            let e = status_err(&s);
            if matches!(e, CallErr::Retry(_)) && s.details().is_empty() {
                crate::forward::forget_channel(&addr);
            }
            e
        })
    });
    match r {
        Ok(x) => x,
        Err(e) => Err(CallErr::Retry(e)),
    }
}

/// A call's answer within `limit` from now (SE2043). The request's
/// `grpc-timeout` counts only once the channel takes the request: one
/// queued behind a channel that takes nothing (its connection to a node
/// that was killed and started again, at its stream limit) waited for good
/// and held its statement (and the readers of what it locked) with it. Past
/// the limit the channel is dropped (the next call opens another) and the
/// call fails as UNAVAILABLE (retryable).
pub(super) async fn within<T>(
    addr: &str,
    limit: Duration,
    call: impl std::future::Future<Output = std::result::Result<T, tonic::Status>>,
) -> std::result::Result<T, tonic::Status> {
    let _in = InFlight::start(addr);
    if let Ok(r) = tokio::time::timeout(limit + CALL_MARGIN, call).await {
        r
    } else {
        crate::forward::forget_channel(addr);
        metrics::counter!("sprig_unit_peer_calls_timed_out_total").increment(1);
        tracing::warn!(
            addr,
            limit_ms = u64::try_from(limit.as_millis()).unwrap_or(u64::MAX),
            in_flight = InFlight::count(addr),
            "UnitPeer: a call had no answer within its limit; its channel is dropped"
        );
        Err(tonic::Status::unavailable(format!(
            "UnitPeer: no answer from {addr} within {limit:?}"
        )))
    }
}

/// `UnitPeer` calls on their way to each peer address, for [`within`]'s
/// report (a channel that stops taking requests while many are in flight
/// points at its connection's stream limit).
static IN_FLIGHT: std::sync::LazyLock<Mutex<HashMap<String, usize>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// One call counted in [`IN_FLIGHT`] until dropped.
struct InFlight(String);

impl InFlight {
    fn start(addr: &str) -> InFlight {
        *IN_FLIGHT
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(addr.to_owned())
            .or_default() += 1;
        InFlight(addr.to_owned())
    }

    fn count(addr: &str) -> usize {
        IN_FLIGHT
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(addr)
            .copied()
            .unwrap_or(0)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(n) = IN_FLIGHT
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&self.0)
        {
            *n = n.saturating_sub(1);
        }
    }
}

/// What [`within`] allows past a call's own limit (the server's answer to
/// a call it ended at its limit is on its way).
const CALL_MARGIN: Duration = Duration::from_secs(5);

/// A client of node `node`'s `UnitPeer`, and its peer address.
async fn client(
    node: u64,
) -> std::result::Result<(UnitPeerClient<tonic::transport::Channel>, String), CallErr> {
    let host = crate::forward::host().ok_or_else(|| {
        CallErr::Fatal(SprigError::new(
            SprigCode::ShardMoved,
            "ER_SPRIG_SHARD_MOVED: this node has no peer service to reach the unit's leader",
        ))
    })?;
    let addr = crate::forward::peer_addr(host, node)
        .await
        .map_err(CallErr::Retry)?;
    let ch = crate::forward::channel(host, &addr).map_err(CallErr::Retry)?;
    let c = UnitPeerClient::new(ch)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    Ok((c, addr))
}

/// A failed call's status, sorted; a channel that didn't answer is
/// dropped.
fn call_failed(addr: &str, s: &tonic::Status) -> CallErr {
    let e = status_err(s);
    if matches!(e, CallErr::Retry(_)) && s.details().is_empty() {
        crate::forward::forget_channel(addr);
    }
    e
}

/// `Ingest` to node `node`'s `UnitPeer` (n2-m16 step 4), within `timeout`.
pub(crate) async fn call_ingest(
    node: u64,
    req: UnitIngestRequest,
    timeout: Duration,
) -> std::result::Result<UnitIngestReply, CallErr> {
    let (mut c, addr) = client(node).await?;
    let mut req = tonic::Request::new(req);
    req.set_timeout(timeout);
    within(&addr, timeout, c.ingest(req))
        .await
        .map(tonic::Response::into_inner)
        .map_err(|s| call_failed(&addr, &s))
}

/// `Backfill` to node `node`'s `UnitPeer` (n2-m16 step 4), within
/// `timeout`.
pub(crate) async fn call_backfill(
    node: u64,
    req: UnitBackfillRequest,
    timeout: Duration,
) -> std::result::Result<UnitBackfillReply, CallErr> {
    let (mut c, addr) = client(node).await?;
    let mut req = tonic::Request::new(req);
    req.set_timeout(timeout);
    within(&addr, timeout, c.backfill(req))
        .await
        .map(tonic::Response::into_inner)
        .map_err(|s| call_failed(&addr, &s))
}

/// A status from a leader, sorted for [`route`].
fn status_err(s: &tonic::Status) -> CallErr {
    if s.code() == tonic::Code::FailedPrecondition
        && let Some(n) = not_led_of(s)
    {
        return CallErr::NotLed((n.leader_node != 0).then_some(n.leader_node));
    }
    let e = sprig_api::status::from_status(s);
    let transport = s.details().is_empty()
        && matches!(
            s.code(),
            tonic::Code::Unavailable
                | tonic::Code::Unknown
                | tonic::Code::DeadlineExceeded
                | tonic::Code::Cancelled
        );
    if transport {
        return CallErr::Retry(SprigError::new(
            SprigCode::ShardMoved,
            format!(
                "ER_SPRIG_SHARD_MOVED: the unit's leader didn't answer the read ({}); retry",
                s.message()
            ),
        ));
    }
    if moved(&e) || e.retryable && s.code() == tonic::Code::Unavailable {
        CallErr::Retry(e)
    } else {
        CallErr::Fatal(e)
    }
}

/// The [`UnitNotLed`] a status carries.
fn not_led_of(s: &tonic::Status) -> Option<UnitNotLed> {
    let st = sprig_api::proto::rpc::Status::decode(s.details()).ok()?;
    st.details
        .iter()
        .find(|a| a.type_url == NOT_LED_URL)
        .and_then(|a| UnitNotLed::decode(a.value.as_slice()).ok())
}

fn uncertain_of_msg(u: UnitUncertain) -> Uncertain {
    Uncertain {
        ts: Ts(u.ts),
        key: u.key,
    }
}

/// A `Get` reply as values aligned with `keys` (the reply holds the found
/// keys only, in request order).
fn get_reply(keys: &[&[u8]], reply: UnitReadReply) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
    let outcome = match reply.outcome {
        Some(unit_read_reply::Outcome::Rows(r)) => {
            let mut found = r.rows.into_iter().peekable();
            let mut out = Vec::with_capacity(keys.len());
            for k in keys {
                if found.peek().is_some_and(|row| row.key.as_slice() == *k) {
                    out.push(found.next().map(|row| Bytes::from(row.value)));
                } else {
                    out.push(None);
                }
            }
            if found.next().is_some() {
                return Err(SprigError::internal(
                    "a unit's leader answered rows for keys not asked for",
                ));
            }
            ReadOutcome::Rows(out)
        }
        Some(unit_read_reply::Outcome::Uncertain(u)) => ReadOutcome::Uncertain(uncertain_of_msg(u)),
        None => return Err(SprigError::internal("a unit's leader answered no outcome")),
    };
    Ok(RemoteRead {
        outcome,
        observed: Ts(reply.observed),
        waited: Duration::from_micros(reply.waited_us),
    })
}

fn scan_reply(reply: UnitReadReply) -> Result<RemoteRead<ScanPage>> {
    let outcome = match reply.outcome {
        Some(unit_read_reply::Outcome::Rows(r)) => ReadOutcome::Rows(ScanPage {
            rows: r
                .rows
                .into_iter()
                .map(|row| (Bytes::from(row.key), Bytes::from(row.value)))
                .collect(),
            more: r.more,
            resume: (!r.resume.is_empty()).then(|| Bytes::from(r.resume)),
            scanned: usize::try_from(r.scanned).unwrap_or(usize::MAX),
        }),
        Some(unit_read_reply::Outcome::Uncertain(u)) => ReadOutcome::Uncertain(uncertain_of_msg(u)),
        None => return Err(SprigError::internal("a unit's leader answered no outcome")),
    };
    Ok(RemoteRead {
        outcome,
        observed: Ts(reply.observed),
        waited: Duration::from_micros(reply.waited_us),
    })
}

// ----- the leader's side -----------------------------------------------------

/// The service on the peer listener.
#[derive(Debug, Default)]
pub struct UnitPeerService;

impl UnitPeerService {
    /// The tonic server for the peer listener.
    #[must_use]
    pub fn server() -> UnitPeerServer<Self> {
        UnitPeerServer::new(Self)
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE)
    }
}

type Reply = std::result::Result<tonic::Response<UnitReadReply>, tonic::Status>;

#[async_trait::async_trait]
impl UnitPeer for UnitPeerService {
    async fn get(&self, request: tonic::Request<UnitGetRequest>) -> Reply {
        // A node beyond the clock bound serves no reads for others (SE1610):
        // retryable UNAVAILABLE, so the reader looks for the unit's new leader.
        crate::ops::clock::check_serving("unit_peer")
            .map_err(|e| sprig_api::status::to_status(&e))?;
        let eng = node_engine::engine().map_err(|e| sprig_api::status::to_status(&e))?;
        serve_get(eng, request.into_inner())
            .await
            .map(tonic::Response::new)
    }

    async fn scan(&self, request: tonic::Request<UnitScanRequest>) -> Reply {
        // A node beyond the clock bound serves no reads for others (SE1610):
        // retryable UNAVAILABLE, so the reader looks for the unit's new leader.
        crate::ops::clock::check_serving("unit_peer")
            .map_err(|e| sprig_api::status::to_status(&e))?;
        let eng = node_engine::engine().map_err(|e| sprig_api::status::to_status(&e))?;
        serve_scan(eng, request.into_inner())
            .await
            .map(tonic::Response::new)
    }

    async fn ingest(
        &self,
        request: tonic::Request<UnitIngestRequest>,
    ) -> std::result::Result<tonic::Response<UnitIngestReply>, tonic::Status> {
        let r = request.into_inner();
        let unit = r.unit;
        crate::backfill_peer::check_ingest(&r).map_err(|w| denied(&w))?;
        let eng = node_engine::engine().map_err(|e| sprig_api::status::to_status(&e))?;
        led_here(unit).await?;
        match crate::backfill_peer::serve_ingest(eng, r).await {
            Ok(applied_index) => Ok(tonic::Response::new(UnitIngestReply { applied_index })),
            Err(e) => Err(refusal(unit, &e).await),
        }
    }

    async fn backfill(
        &self,
        request: tonic::Request<UnitBackfillRequest>,
    ) -> std::result::Result<tonic::Response<UnitBackfillReply>, tonic::Status> {
        let r = request.into_inner();
        let unit = r.unit;
        crate::backfill_peer::check_backfill(&r).map_err(|w| denied(&w))?;
        led_here(unit).await?;
        match crate::backfill_peer::serve_backfill(r).await {
            Ok(reply) => Ok(tonic::Response::new(reply)),
            Err(e) => Err(refusal(unit, &e).await),
        }
    }

    async fn lock(
        &self,
        request: tonic::Request<UnitLockRequest>,
    ) -> std::result::Result<tonic::Response<UnitLockReply>, tonic::Status> {
        participant::serve_lock(request.into_inner())
            .await
            .map(tonic::Response::new)
    }

    async fn prepare(
        &self,
        request: tonic::Request<UnitPrepareRequest>,
    ) -> std::result::Result<tonic::Response<UnitPrepareReply>, tonic::Status> {
        participant::serve_prepare(request.into_inner())
            .await
            .map(tonic::Response::new)
    }

    async fn release(
        &self,
        request: tonic::Request<UnitReleaseRequest>,
    ) -> std::result::Result<tonic::Response<UnitReleaseReply>, tonic::Status> {
        participant::serve_release(request.into_inner())
            .await
            .map(tonic::Response::new)
    }

    async fn resolve(
        &self,
        request: tonic::Request<UnitResolveRequest>,
    ) -> std::result::Result<tonic::Response<UnitResolveReply>, tonic::Status> {
        participant::serve_resolve(request.into_inner())
            .await
            .map(tonic::Response::new)
    }

    async fn outcome(
        &self,
        request: tonic::Request<UnitOutcomeRequest>,
    ) -> std::result::Result<tonic::Response<UnitOutcomeReply>, tonic::Status> {
        participant::serve_outcome(request.into_inner())
            .await
            .map(tonic::Response::new)
    }
}

fn invalid(what: &str) -> tonic::Status {
    tonic::Status::invalid_argument(format!("UnitPeer: {what}"))
}

/// The request's [`ReadAt`].
fn read_at_of(at: Option<UnitReadAt>) -> std::result::Result<ReadAt, tonic::Status> {
    let at = at.ok_or_else(|| invalid("no read timestamp"))?;
    let t = at.txn.ok_or_else(|| invalid("no transaction"))?;
    if at.rts == 0 {
        return Err(invalid("no read timestamp"));
    }
    let isolation = match t.isolation {
        0 => Isolation::RepeatableRead,
        1 | 2 => Isolation::ReadCommitted,
        3 => {
            return Err(invalid(
                "SERIALIZABLE reads are locking reads, served by Lock (S2)",
            ));
        }
        n => return Err(invalid(&format!("isolation {n}"))),
    };
    Ok(ReadAt {
        unit: t.unit,
        tenant: t.tenant,
        txn: t.coord_txn,
        isolation,
        rts: Ts(at.rts),
        uncertainty_limit: Ts(at.uncertainty_limit),
        observed: Ts(0),
    })
}

fn denied(why: &str) -> tonic::Status {
    metrics::counter!("sprig_unit_peer_reads_total", "outcome" => "denied").increment(1);
    tonic::Status::permission_denied(format!("UnitPeer: {why}"))
}

/// `FAILED_PRECONDITION` with [`UnitNotLed`] when this node doesn't lead
/// `unit` now.
async fn led_here(unit: u64) -> std::result::Result<(), tonic::Status> {
    let leader = match node_engine::unit_leader(unit) {
        UnitLeader::Here | UnitLeader::Any => return Ok(()),
        UnitLeader::Node(n) => n,
        UnitLeader::Unknown => 0,
    };
    let mut addr = String::new();
    if leader != 0
        && let Some(host) = crate::forward::host()
        && let Ok(a) = crate::forward::peer_addr(host, leader).await
    {
        addr = a;
    }
    Err(not_led_status(unit, leader, addr))
}

/// The status for a node that doesn't lead `unit`: 39110's error details
/// plus [`UnitNotLed`].
fn not_led_status(unit: u64, leader_node: u64, leader_addr: String) -> tonic::Status {
    metrics::counter!("sprig_unit_peer_reads_total", "outcome" => "not_led").increment(1);
    let e = not_led(unit);
    let base = sprig_api::status::to_status(&e);
    let mut st = sprig_api::proto::rpc::Status::decode(base.details()).unwrap_or_default();
    st.code = tonic::Code::FailedPrecondition as i32;
    st.details.push(prost_types::Any {
        type_url: NOT_LED_URL.to_owned(),
        value: UnitNotLed {
            unit,
            leader_node,
            leader_addr,
        }
        .encode_to_vec(),
    });
    tonic::Status::with_details(
        tonic::Code::FailedPrecondition,
        e.message,
        Bytes::from(st.encode_to_vec()),
    )
}

/// An engine refusal as a status (a node that lost the unit meanwhile
/// answers [`UnitNotLed`]).
async fn refusal(unit: u64, e: &SprigError) -> tonic::Status {
    if moved(e)
        && let Err(s) = led_here(unit).await
    {
        return s;
    }
    metrics::counter!("sprig_unit_peer_reads_total", "outcome" => "refused").increment(1);
    sprig_api::status::to_status(e)
}

fn read_reply<T>(r: RemoteRead<T>, rows: impl FnOnce(T) -> UnitRows) -> UnitReadReply {
    metrics::histogram!("sprig_snapshot_read_wait_seconds").record(r.waited.as_secs_f64());
    let outcome = match r.outcome {
        ReadOutcome::Rows(x) => {
            metrics::counter!("sprig_unit_peer_reads_total", "outcome" => "rows").increment(1);
            unit_read_reply::Outcome::Rows(rows(x))
        }
        ReadOutcome::Uncertain(u) => {
            metrics::counter!("sprig_unit_peer_reads_total", "outcome" => "uncertain").increment(1);
            unit_read_reply::Outcome::Uncertain(UnitUncertain {
                ts: u.ts.0,
                key: u.key,
            })
        }
    };
    UnitReadReply {
        outcome: Some(outcome),
        observed: r.observed.0,
        waited_us: u64::try_from(r.waited.as_micros()).unwrap_or(u64::MAX),
    }
}

/// `Get` on `eng` (see the module notes).
///
/// # Errors
/// The statuses of the module notes.
pub async fn serve_get(
    eng: Engine,
    r: UnitGetRequest,
) -> std::result::Result<UnitReadReply, tonic::Status> {
    let at = read_at_of(r.at)?;
    if r.keys.len() > MAX_GET_KEYS {
        return Err(invalid(&format!("at most {MAX_GET_KEYS} keys per Get")));
    }
    {
        let keys: Vec<&[u8]> = r.keys.iter().map(Vec::as_slice).collect();
        check_scope(&at, &keys, None).map_err(|w| denied(&w))?;
    }
    led_here(at.unit).await?;
    let keys = r.keys;
    let got = tokio::task::spawn_blocking(move || {
        let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        eng.read_at_keys(&at, &refs).map(|r| (r, keys))
    })
    .await
    .map_err(|e| tonic::Status::internal(format!("UnitPeer: read task: {e}")))?;
    match got {
        Ok((r, keys)) => Ok(read_reply(r, |vals| UnitRows {
            rows: keys
                .into_iter()
                .zip(vals)
                .filter_map(|(key, v)| {
                    v.map(|v| UnitRow {
                        key,
                        value: v.to_vec(),
                    })
                })
                .collect(),
            more: false,
            resume: Vec::new(),
            scanned: 0,
        })),
        Err(e) => Err(refusal(at.unit, &e).await),
    }
}

/// `Scan` on `eng` (see the module notes).
///
/// # Errors
/// The statuses of the module notes.
pub async fn serve_scan(
    eng: Engine,
    r: UnitScanRequest,
) -> std::result::Result<UnitReadReply, tonic::Status> {
    let at = read_at_of(r.at)?;
    if r.end.is_empty() {
        return Err(invalid("a scan must end inside the unit's keys"));
    }
    let range = KeyRange {
        start: r.start,
        end: Some(r.end),
    };
    check_scope(&at, &[], Some(&range)).map_err(|w| denied(&w))?;
    if !r.resume_after.is_empty()
        && (r.resume_after < range.start
            || range.end.as_ref().is_some_and(|e| r.resume_after >= *e))
    {
        return Err(invalid("resume_after is outside the scan's range"));
    }
    led_here(at.unit).await?;
    // The coordinator's row filter (SE2240), when this node can apply it.
    let filter = if r.filter.is_empty() || r.keys_only {
        None
    } else {
        crate::engine::pushdown::ready(at.tenant, &r.filter).await
    };
    let (reverse, limit, keys_only, resume_after) =
        (r.reverse, r.limit as usize, r.keys_only, r.resume_after);
    let tenant = at.tenant;
    let got = tokio::task::spawn_blocking(move || {
        let req = ScanReq {
            range: &range,
            reverse,
            limit,
            resume_after: (!resume_after.is_empty()).then_some(resume_after.as_slice()),
            keys_only,
            filter: None,
        };
        let mut r = eng.read_at_scan(&at, &req)?;
        // After the read at `at`: the uncertainty check saw every row.
        if let ReadOutcome::Rows(page) = &mut r.outcome {
            let read = page.rows.len();
            if let Some(f) = &filter {
                f.apply(tenant, &mut page.rows);
                page.scanned = read;
            }
            crate::engine::pushdown::note_page(read, page.rows.len());
        }
        Ok(r)
    })
    .await
    .map_err(|e| tonic::Status::internal(format!("UnitPeer: read task: {e}")))?;
    match got {
        Ok(r) => Ok(read_reply(r, |page| UnitRows {
            rows: page
                .rows
                .into_iter()
                .map(|(k, v)| UnitRow {
                    key: k.to_vec(),
                    value: v.to_vec(),
                })
                .collect(),
            more: page.more,
            resume: page.resume.map(|k| k.to_vec()).unwrap_or_default(),
            scanned: page.scanned as u64,
        })),
        Err(e) => Err(refusal(at.unit, &e).await),
    }
}

#[cfg(test)]
mod tests;
