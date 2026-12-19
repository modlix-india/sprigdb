//! `UnitPeer`'s remote participant (N2 M13, seam S2; SE1621 to SE1626):
//! the engine's [`UnitParticipant`] over gRPC, and the participant's side
//! of `Lock`, `Prepare`, `Release`, `Resolve` and `Outcome`.
//!
//! ```text
//! coordinator (PeerParticipant, installed on the engine by start())
//!   Lock: the first request of a transaction on a unit goes to the unit's
//!     leader (re-routed on UnitNotLed until ROUTE_WAIT) and pins that node:
//!     later Lock, Prepare and Release of the same transaction and unit go
//!     there only (its proxy holds the locks); a pinned node that no longer
//!     answers as leader ends the transaction (1213: its locks are gone)
//!   Resolve: in the background, to the unit's current leader
//!   Outcome: in the background, to the anchor's current leader
//!   a killed statement (its kill flag, or its future dropped by the front
//!     end) sends Release(interrupt_only) to the node its lock call went to
//!     (pinned, or a first lock's: no pin yet), again while the call is
//!     unanswered; a Release while a call is in flight is sent to its node
//!     and again once it answers, instead of pinning it (SE2620)
//!   an interrupt ends a proxy's wait there only while a lock request of
//!     its own statement is served (SE2622), so a late one can't end a
//!     later statement's wait
//! participant (UnitPeerService): the engine's part_* on a blocking thread;
//!   refusals travel in the reply (UnitError) with their scope; a node that
//!   doesn't lead the unit and has no proxy answers FAILED_PRECONDITION with
//!   UnitNotLed, as reads do
//! ```
//!
//! The switch is `replication.remote_participant` (off by default; with it
//! off, SE142 moves leaderships as before), overridden by
//! `SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on|off`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_api::proto::internal::{
    UnitError, UnitLockReply, UnitLockRequest, UnitLockSpec, UnitOutcomeReply, UnitOutcomeRequest,
    UnitPartRef, UnitPrepareReply, UnitPrepareRequest, UnitPrepareShare, UnitReleaseReply,
    UnitReleaseRequest, UnitResolveReply, UnitResolveRequest, UnitRow, UnitTxnRef, UnitWrite,
};
use sprig_common::{ErrorKind, SprigCode, SprigError};
use sprig_engine::keys::KeyRange;
use sprig_engine::locks::GlobalTxn;
use sprig_engine::log::Durability;
use sprig_engine::txn::participant::{Done, OtherShare, PartFuture};
use sprig_engine::txn::{
    Dir, InsertLock, InsertProbe, Isolation, LockMode, LockOp, LockReply, LockRequest, Locked,
    OutcomeReq, PartError, PartRef, PartResult, Persona, PrepareReq, RemoteOutcome, ResolveReq,
    TxnOptions, UnitParticipant, Wait,
};
use sprig_engine::{Engine, Ts};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use super::{
    CallErr, ROUTE_PAUSE, ROUTE_WAIT, client, epoch, isolation_code, led_here, refusal, runtime,
};
use crate::node_engine::{self, UnitLeader};

/// `replication.remote_participant` (S2): locks and writes of a shard led
/// on another node go to that node, and a commit across such shards no
/// longer moves their leaderships to one node. Off by default until M13's
/// gate (N2P-16).
pub static REMOTE_PARTICIPANT: Setting<bool> = Setting {
    key: "replication.remote_participant",
    default: false,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "Locks and writes of a shard led on another node go to that node's remote participant, and commits across such shards keep their leaderships where they are (off: the shard's leadership moves to the writing node)",
};
sprig_settings::register!(REMOTE_PARTICIPANT);

/// Overrides [`REMOTE_PARTICIPANT`] when set to `on` or `off`.
pub const REMOTE_PARTICIPANT_VAR: &str = "SPRIGDB_ENGINE_REMOTE_PARTICIPANT";

/// `replication.sessions_anywhere` (N2P-10, SE1628): a SQL session of a
/// tenant whose units are led on more than one node stays on the node that
/// received it, as its coordinator, instead of being handed to the node
/// leading the tenant's own unit. Needs `replication.remote_participant`.
/// Off by default until M13's gate (N2P-16).
pub static SESSIONS_ANYWHERE: Setting<bool> = Setting {
    key: "replication.sessions_anywhere",
    default: false,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "With replication.remote_participant on, a MySQL, MariaDB or native session of a tenant whose units are led on more than one node stays on the node it reached, which coordinates its transactions (off: every session goes to the node leading the tenant's own unit)",
};
sprig_settings::register!(SESSIONS_ANYWHERE);

/// Overrides [`SESSIONS_ANYWHERE`] when set to `on` or `off`.
pub const SESSIONS_ANYWHERE_VAR: &str = "SPRIGDB_ENGINE_SESSIONS_ANYWHERE";

/// A participant call's time limit, beside the lock wait it may include.
const CALL_EXTRA: Duration = Duration::from_secs(10);

/// How often a waiting coordinator looks at its statement's kill flag.
const INTERRUPT_POLL: Duration = Duration::from_millis(50);

/// A killed statement's `Release(interrupt_only)` is sent again after this
/// pause while its lock call is unanswered (SE2620): a first lock's proxy is
/// made by the `Lock` itself, so an interrupt that overtakes it (or reaches
/// a node the call then left for the unit's leader) stops nothing there.
const INTERRUPT_RESEND: Duration = Duration::from_millis(250);

/// At most this many sends of one statement's interrupt (about 2 s of
/// them); its lock call's own limit ends the wait after that.
const INTERRUPT_SENDS: u32 = 8;

/// A `Release` the proxy's node didn't acknowledge is sent again after
/// these pauses (SE2590): it is idempotent there, and a proxy left behind
/// keeps its locks until the sweep (30 s of silence). The pauses add up to
/// about 3 s (each attempt has [`CALL_EXTRA`]); a node that answers none of
/// them is left to the sweep.
const RELEASE_RETRY: [Duration; 5] = [
    Duration::from_millis(50),
    Duration::from_millis(150),
    Duration::from_millis(300),
    Duration::from_millis(800),
    Duration::from_millis(1_600),
];

/// Test only (SE2592): `SPRIGDB_TEST_PART_FAULT`, a comma list of
/// `release_lost` (the first send of each remote `Release` fails as a
/// refused connection would) and `prepare_unsent` (each remote `Prepare`
/// fails before its request leaves, as a connect failure would), and
/// `interrupt_late` (SE2622: each `Release(interrupt_only)` is sent once more
/// a second later, as a resend after a lost answer would be), and
/// `interrupt_lost` (SE2651: the first send of each killed lock call's
/// interrupt is lost, so the resend [`INTERRUPT_RESEND`] later is the first
/// to arrive, as after a failed call or one that overtook its `Lock`). Honoured
/// only with `SPRIGDB_ENGINE_INSECURE_CLUSTER=true` (test stacks); ignored,
/// with a warning, anywhere else.
#[derive(Clone, Copy, Default)]
#[allow(clippy::struct_excessive_bools)] // independent test switches
struct PartFault {
    release_lost: bool,
    prepare_unsent: bool,
    interrupt_late: bool,
    interrupt_lost: bool,
}

/// How much later SE2622's `interrupt_late` sends an interrupt again.
const INTERRUPT_LATE: Duration = Duration::from_secs(1);

fn part_fault() -> PartFault {
    static FAULT: std::sync::OnceLock<PartFault> = std::sync::OnceLock::new();
    *FAULT.get_or_init(|| {
        let Ok(v) = std::env::var("SPRIGDB_TEST_PART_FAULT") else {
            return PartFault::default();
        };
        let mut f = PartFault::default();
        for w in v.split(',').map(str::trim).filter(|w| !w.is_empty()) {
            match w {
                "release_lost" => f.release_lost = true,
                "prepare_unsent" => f.prepare_unsent = true,
                "interrupt_late" => f.interrupt_late = true,
                "interrupt_lost" => f.interrupt_lost = true,
                other => tracing::warn!(fault = other, "SPRIGDB_TEST_PART_FAULT: unknown fault ignored"),
            }
        }
        let test = std::env::var("SPRIGDB_ENGINE_INSECURE_CLUSTER")
            .is_ok_and(|v| v.eq_ignore_ascii_case("true"));
        if !test {
            tracing::warn!("SPRIGDB_TEST_PART_FAULT is ignored: it is honoured only on test clusters (SPRIGDB_ENGINE_INSECURE_CLUSTER=true)");
            return PartFault::default();
        }
        tracing::warn!(
            release_lost = f.release_lost,
            prepare_unsent = f.prepare_unsent,
            interrupt_late = f.interrupt_late,
            interrupt_lost = f.interrupt_lost,
            "remote participant calls fail on purpose (SPRIGDB_TEST_PART_FAULT, test)"
        );
        f
    })
}

/// The switch's value from [`REMOTE_PARTICIPANT_VAR`], when set.
pub(super) fn env_override() -> Option<bool> {
    env_switch(REMOTE_PARTICIPANT_VAR)
}

/// `on`/`off` (and `1`/`0`, `true`/`false`) from environment variable `var`.
fn env_switch(var: &str) -> Option<bool> {
    match std::env::var(var).ok()?.trim() {
        v if v.eq_ignore_ascii_case("on") || v == "1" || v.eq_ignore_ascii_case("true") => {
            Some(true)
        }
        v if v.eq_ignore_ascii_case("off") || v == "0" || v.eq_ignore_ascii_case("false") => {
            Some(false)
        }
        _ => None,
    }
}

/// Keeps the engine's S2 switch in step with the setting (called by
/// `unit_peer::start` every few seconds).
pub(super) fn apply(e: &Engine, installed: &mut bool) {
    if !*installed {
        e.set_unit_participant(Some(Arc::new(PeerParticipant::default())));
        *installed = true;
    }
    let on = env_override().unwrap_or_else(|| crate::ops::setting(&REMOTE_PARTICIPANT));
    if e.remote_participant() != on {
        tracing::info!(on, "replication.remote_participant");
        e.set_remote_participant(on);
    }
    let anywhere = env_switch(SESSIONS_ANYWHERE_VAR)
        .unwrap_or_else(|| crate::ops::setting(&SESSIONS_ANYWHERE));
    if ANYWHERE.swap(anywhere, std::sync::atomic::Ordering::AcqRel) != anywhere {
        tracing::info!(on = anywhere, "replication.sessions_anywhere");
    }
    e.set_sessions_anywhere(anywhere);
}

/// The last applied [`SESSIONS_ANYWHERE`].
static ANYWHERE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn count(call: &'static str, outcome: &'static str) {
    metrics::counter!("sprig_unit_peer_participant_total", "call" => call, "outcome" => outcome)
        .increment(1);
}

// ----- wire forms ------------------------------------------------------------

fn durability_code(d: Option<Durability>) -> u32 {
    match d {
        None => 0,
        Some(Durability::Strict) => 1,
        Some(Durability::Replicated) => 2,
        Some(Durability::Local) => 3,
        Some(Durability::LocalRelaxed) => 4,
    }
}

fn durability_of(n: u32) -> Option<Durability> {
    match n {
        1 => Some(Durability::Strict),
        2 => Some(Durability::Replicated),
        3 => Some(Durability::Local),
        4 => Some(Durability::LocalRelaxed),
        _ => None,
    }
}

fn part_msg(at: &PartRef) -> UnitPartRef {
    let o = &at.opts;
    UnitPartRef {
        txn: Some(UnitTxnRef {
            unit: at.unit,
            tenant: at.tenant,
            coord_node: at.gtxn.node,
            coord_txn: at.gtxn.id,
            coord_epoch: epoch(),
            start_ts: at.gtxn.start.0,
            isolation: isolation_code(o.isolation),
        }),
        persona: u32::from(o.persona == Persona::MySql),
        snapshot_isolation: o.snapshot_isolation,
        lock_wait_ms: o
            .lock_wait_timeout
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
        wait_forever: o.lock_wait_timeout.is_none(),
        rollback_on_timeout: o.rollback_on_timeout,
        deadlock_detect: o.deadlock_detect,
        read_only: o.read_only,
        durability: durability_code(o.durability),
        view_ts: at.view.map_or(0, |v| v.0),
        stmt: at.stmt,
        opened: at.opened,
    }
}

fn invalid(what: &str) -> tonic::Status {
    tonic::Status::invalid_argument(format!("UnitPeer: {what}"))
}

fn part_of_msg(m: Option<UnitPartRef>) -> Result<PartRef, tonic::Status> {
    let m = m.ok_or_else(|| invalid("no transaction part"))?;
    let t = m.txn.ok_or_else(|| invalid("no transaction"))?;
    let isolation = match t.isolation {
        0 => Isolation::RepeatableRead,
        1 | 2 => Isolation::ReadCommitted,
        3 => Isolation::Serializable,
        n => return Err(invalid(&format!("isolation {n}"))),
    };
    let opts = TxnOptions {
        isolation,
        read_only: m.read_only,
        durability: durability_of(m.durability),
        persona: if m.persona == 1 {
            Persona::MySql
        } else {
            Persona::MariaDb
        },
        snapshot_isolation: m.snapshot_isolation,
        lock_wait_timeout: (!m.wait_forever).then(|| Duration::from_millis(m.lock_wait_ms)),
        rollback_on_timeout: m.rollback_on_timeout,
        deadlock_detect: m.deadlock_detect,
        consistent_snapshot: false,
    };
    Ok(PartRef {
        unit: t.unit,
        tenant: t.tenant,
        gtxn: GlobalTxn {
            node: t.coord_node,
            id: t.coord_txn,
            start: Ts(t.start_ts),
        },
        coord_epoch: t.coord_epoch,
        opts,
        view: (m.view_ts != 0).then_some(Ts(m.view_ts)),
        stmt: m.stmt,
        opened: m.opened,
    })
}

fn spec_msg(req: &LockRequest) -> UnitLockSpec {
    let (wait, wait_seconds) = wait_code(req.wait);
    UnitLockSpec {
        mode: u32::from(req.mode == LockMode::Exclusive),
        wait,
        wait_seconds,
        check_snapshot: req.check_snapshot,
    }
}

fn wait_code(w: Wait) -> (u32, u32) {
    match w {
        Wait::Block => (0, 0),
        Wait::NoWait => (1, 0),
        Wait::SkipLocked => (2, 0),
        Wait::Seconds(n) => (3, n),
    }
}

fn mode_of(n: u32) -> LockMode {
    if n == 1 {
        LockMode::Exclusive
    } else {
        LockMode::Shared
    }
}

fn wait_of(n: u32, secs: u32) -> Wait {
    match n {
        1 => Wait::NoWait,
        2 => Wait::SkipLocked,
        3 => Wait::Seconds(secs),
        _ => Wait::Block,
    }
}

fn req_of(s: Option<UnitLockSpec>) -> LockRequest {
    let s = s.unwrap_or_default();
    LockRequest {
        mode: mode_of(s.mode),
        wait: wait_of(s.wait, s.wait_seconds),
        check_snapshot: s.check_snapshot,
    }
}

fn range_msg(r: &KeyRange) -> (Vec<u8>, Vec<u8>) {
    (r.start.clone(), r.end.clone().unwrap_or_default())
}

fn range_of(start: Vec<u8>, end: Vec<u8>) -> KeyRange {
    KeyRange {
        start,
        end: (!end.is_empty()).then_some(end),
    }
}

fn op_msg(part: UnitPartRef, op: &LockOp) -> UnitLockRequest {
    let mut m = UnitLockRequest {
        part: Some(part),
        ..UnitLockRequest::default()
    };
    match op {
        LockOp::Lock { key, req } => {
            m.op = 0;
            m.key = key.to_vec();
            m.lock = Some(spec_msg(req));
        }
        LockOp::Get { key, req } => {
            m.op = 1;
            m.key = key.to_vec();
            m.lock = Some(spec_msg(req));
        }
        LockOp::Insert { key, how } => {
            m.op = 2;
            m.key = key.to_vec();
            let (dup, wait, check) = how.parts();
            m.lock = Some(spec_msg(&LockRequest {
                mode: dup,
                wait,
                check_snapshot: check,
            }));
        }
        LockOp::Write { key, put, written } => {
            m.op = 3;
            m.key = key.to_vec();
            m.put = *put;
            m.written = *written;
        }
        LockOp::Gap { range } => {
            m.op = 4;
            (m.start, m.end) = range_msg(range);
        }
        LockOp::Scan {
            range,
            dir,
            limit,
            req,
        } => {
            m.op = 5;
            (m.start, m.end) = range_msg(range);
            m.reverse = *dir == Dir::Reverse;
            m.limit = u32::try_from(*limit).unwrap_or(u32::MAX);
            m.lock = Some(spec_msg(req));
        }
        LockOp::Unlock { key } => {
            m.op = 6;
            m.key = key.to_vec();
        }
        LockOp::Current { key } => {
            m.op = 7;
            m.key = key.to_vec();
        }
        LockOp::RollbackStatement => m.op = 8,
    }
    m
}

fn op_of(m: &UnitLockRequest) -> Result<LockOp, tonic::Status> {
    let key = || Bytes::copy_from_slice(&m.key);
    Ok(match m.op {
        0 => LockOp::Lock {
            key: key(),
            req: req_of(m.lock),
        },
        1 => LockOp::Get {
            key: key(),
            req: req_of(m.lock),
        },
        2 => {
            let r = req_of(m.lock);
            LockOp::Insert {
                key: key(),
                how: InsertLock::from_parts(r.mode, r.wait, r.check_snapshot),
            }
        }
        3 => LockOp::Write {
            key: key(),
            put: m.put,
            written: m.written,
        },
        4 => LockOp::Gap {
            range: range_of(m.start.clone(), m.end.clone()),
        },
        5 => LockOp::Scan {
            range: range_of(m.start.clone(), m.end.clone()),
            dir: if m.reverse {
                Dir::Reverse
            } else {
                Dir::Forward
            },
            limit: usize::try_from(m.limit).unwrap_or(usize::MAX),
            req: req_of(m.lock),
        },
        6 => LockOp::Unlock { key: key() },
        7 => LockOp::Current { key: key() },
        8 => LockOp::RollbackStatement,
        n => return Err(invalid(&format!("lock op {n}"))),
    })
}

fn error_msg(e: &PartError) -> UnitError {
    let (kind, number, sqlstate) = match e.error.kind {
        ErrorKind::Sprig(c) => (0, u32::from(c.number()), String::new()),
        ErrorKind::Backend { errno, sqlstate } => (
            1,
            u32::from(errno),
            String::from_utf8_lossy(&sqlstate).into_owned(),
        ),
        ErrorKind::Standard { errno, sqlstate } => (
            2,
            u32::from(errno),
            String::from_utf8_lossy(&sqlstate).into_owned(),
        ),
    };
    UnitError {
        kind,
        number,
        sqlstate,
        message: e.error.message.clone(),
        retryable: e.error.retryable,
        ends_txn: e.ends_txn,
    }
}

fn error_of(m: UnitError) -> PartError {
    let state = |s: &str| {
        let mut b = *b"HY000";
        if s.len() == 5 {
            b.copy_from_slice(s.as_bytes());
        }
        b
    };
    let number = u16::try_from(m.number).unwrap_or(u16::MAX);
    let mut error = match m.kind {
        0 => SprigError::new(
            SprigCode::from_number(number).unwrap_or(SprigCode::Internal),
            m.message,
        ),
        1 => SprigError::backend(number, state(&m.sqlstate), m.message),
        _ => SprigError::standard(number, state(&m.sqlstate), m.message),
    };
    error.retryable = m.retryable;
    PartError {
        error,
        ends_txn: m.ends_txn,
    }
}

fn reply_of(op: &LockOp, m: UnitLockReply) -> PartResult<LockReply> {
    if let Some(e) = m.error {
        return Err(error_of(e));
    }
    let value = || m.found.then(|| Bytes::from(m.value.clone()));
    Ok(match op {
        LockOp::Lock { .. } | LockOp::Unlock { .. } => LockReply::Granted(m.granted),
        LockOp::Get { .. } => LockReply::Row(if m.skipped {
            Locked::Skipped
        } else {
            Locked::Row(value())
        }),
        LockOp::Insert { .. } => LockReply::Probe(match value() {
            Some(v) => InsertProbe::Exists(v),
            None => InsertProbe::Free,
        }),
        LockOp::Scan { .. } => LockReply::Rows(
            m.rows
                .into_iter()
                .map(|r| (Bytes::from(r.key), Bytes::from(r.value)))
                .collect(),
        ),
        LockOp::Current { .. } => LockReply::Value(value()),
        LockOp::Write { .. } | LockOp::Gap { .. } | LockOp::RollbackStatement => LockReply::Done,
    })
}

fn reply_msg(r: LockReply) -> UnitLockReply {
    let mut m = UnitLockReply::default();
    let mut set = |v: Option<Bytes>| {
        if let Some(v) = v {
            m.found = true;
            m.value = v.to_vec();
        }
    };
    match r {
        LockReply::Granted(g) => m.granted = g,
        LockReply::Row(Locked::Skipped) => m.skipped = true,
        LockReply::Row(Locked::Row(v)) | LockReply::Value(v) => set(v),
        LockReply::Probe(InsertProbe::Exists(v)) => set(Some(v)),
        LockReply::Probe(InsertProbe::Free) | LockReply::Done => {}
        LockReply::Rows(rows) => {
            m.rows = rows
                .into_iter()
                .map(|(k, v)| UnitRow {
                    key: k.to_vec(),
                    value: v.to_vec(),
                })
                .collect();
        }
    }
    m
}

// ----- the coordinator's side ------------------------------------------------

/// The engine's [`UnitParticipant`]: `UnitPeer` calls to the node holding a
/// transaction's proxy, or to a unit's leader.
#[derive(Default)]
pub struct PeerParticipant {
    /// The node holding each (transaction, unit)'s proxy, once a request
    /// reached it.
    pins: Arc<Mutex<HashMap<(GlobalTxn, u64), u64>>>,
    /// The lock call in flight for each (transaction, unit), if any. Locked
    /// before `pins` when both are.
    calls: Arc<Mutex<HashMap<(GlobalTxn, u64), CallRef>>>,
}

/// A lock call in flight (SE2620): the node it went to (the pinned one, or
/// each node a first lock routes to while its call runs), whether the
/// transaction released the unit meanwhile, and whether the call ended.
#[derive(Default)]
struct Call {
    node: Option<u64>,
    released: bool,
    done: bool,
}

type CallRef = Arc<Mutex<Call>>;

fn held<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl std::fmt::Debug for PeerParticipant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerParticipant").finish_non_exhaustive()
    }
}

/// This node's Raft id (where "here" is pinned).
fn me() -> u64 {
    node_engine::raft_id_from_env().unwrap_or(0)
}

/// 1213 for a pinned proxy that is gone (its node stopped leading the unit
/// or didn't answer): its locks are gone with it.
fn proxy_gone(unit: u64, why: &str) -> PartError {
    PartError::ends(SprigError::standard(
        1213,
        *b"40001",
        format!(
            "Deadlock found when trying to get lock; try restarting transaction (unit {unit}'s locks on its leader are gone: {why})"
        ),
    ))
}

/// The lock wait the call may include: the session's, else a long one.
fn call_limit(at: &PartRef) -> Duration {
    at.opts
        .lock_wait_timeout
        .unwrap_or(Duration::from_secs(3_600))
        .min(Duration::from_secs(3_600))
        + CALL_EXTRA
}

/// One `Lock` to node `node` (or the local engine when it is this node).
async fn lock_on(
    node: u64,
    at: PartRef,
    op: LockOp,
    limit: Duration,
) -> Result<UnitLockReply, CallErr> {
    if node == me() {
        let eng = node_engine::engine().map_err(CallErr::Fatal)?;
        let r = tokio::task::spawn_blocking(move || served_lock(&eng, &at, op))
            .await
            .map_err(|e| CallErr::Fatal(SprigError::internal(format!("lock task: {e}"))))?;
        return Ok(match r {
            Ok(r) => reply_msg(r),
            Err(e) if not_led_here(&e) => return Err(CallErr::NotLed(None)),
            Err(e) => UnitLockReply {
                error: Some(error_msg(&e)),
                ..UnitLockReply::default()
            },
        });
    }
    let (mut c, addr) = client(node).await?;
    let mut req = tonic::Request::new(op_msg(part_msg(&at), &op));
    req.set_timeout(limit);
    super::within(&addr, limit, c.lock(req))
        .await
        .map(tonic::Response::into_inner)
        .map_err(|s| super::call_failed(&addr, &s))
}

fn not_led_here(e: &PartError) -> bool {
    !e.ends_txn && e.error.code() == Some(SprigCode::ShardMoved)
}

/// Routes a first request to `unit`'s leader until [`ROUTE_WAIT`]: the
/// node that answered and its answer. `call` names each node called, while
/// its call runs.
async fn first_lock(
    at: PartRef,
    op: LockOp,
    limit: Duration,
    call: &CallRef,
) -> Result<(u64, UnitLockReply), PartError> {
    let deadline = Instant::now() + ROUTE_WAIT;
    let mut hint: Option<u64> = None;
    loop {
        let node = match node_engine::unit_leader(at.unit) {
            UnitLeader::Here | UnitLeader::Any => Some(me()),
            UnitLeader::Node(n) => Some(n),
            UnitLeader::Unknown => hint,
        };
        let last = match node {
            None => SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: no leader known for unit {} now; retry",
                    at.unit
                ),
            ),
            Some(n) => {
                held(call).node = Some(n);
                match lock_on(n, at.clone(), op.clone(), limit).await {
                    Ok(r) => return Ok((n, r)),
                    Err(CallErr::NotLed(l)) => {
                        hint = l.filter(|x| *x != n);
                        sprig_engine::txn::remote::not_led(at.unit)
                    }
                    Err(CallErr::Retry(e)) => {
                        hint = None;
                        e
                    }
                    Err(CallErr::Fatal(e)) => return Err(PartError::ends(e)),
                }
            }
        };
        if Instant::now() + ROUTE_PAUSE > deadline {
            // Nothing was locked anywhere: only the statement fails.
            return Err(PartError::statement(last));
        }
        tokio::time::sleep(ROUTE_PAUSE).await;
    }
}

impl PeerParticipant {
    fn pinned(&self, at: &PartRef) -> Option<u64> {
        self.pins
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(at.gtxn, at.unit))
            .copied()
    }

    /// The node holding `at`'s proxy: the one pinned by an earlier request
    /// here; else, for a part another node opened (a commit this node
    /// coordinates for a session elsewhere, SE1628), the unit's leader now
    /// (a leader without the proxy ends the transaction: its locks are
    /// gone).
    fn proxy_node(&self, at: &PartRef) -> PartResult<u64> {
        if let Some(n) = self.pinned(at) {
            return Ok(n);
        }
        if !at.opened {
            return Err(proxy_gone(at.unit, "it was never reached"));
        }
        let unit = at.unit;
        super::blocking(|| super::run_blocking(async move { leader_of(unit).await }))
            .ok()
            .flatten()
            .ok_or_else(|| proxy_gone(unit, "no leader known"))
    }

    fn unpin(&self, at: &PartRef) {
        self.pins
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(at.gtxn, at.unit));
    }

    /// The call itself, on this module's runtime, and its [`Call`].
    fn lock_task(
        &self,
        at: &PartRef,
        op: LockOp,
    ) -> Result<(tokio::task::JoinHandle<PartResult<LockReply>>, CallRef), PartError> {
        let pins = Arc::clone(&self.pins);
        let calls = Arc::clone(&self.calls);
        let pinned = self.pinned(at);
        let limit = call_limit(at);
        let at = at.clone();
        let rt = runtime().map_err(PartError::statement)?;
        let key = (at.gtxn, at.unit);
        let call: CallRef = Arc::new(Mutex::new(Call {
            node: pinned,
            ..Call::default()
        }));
        held(&calls).insert(key, Arc::clone(&call));
        let c = Arc::clone(&call);
        let task = rt.spawn(async move {
            let started = Instant::now();
            let answer = match pinned {
                Some(n) => match lock_on(n, at.clone(), op.clone(), limit).await {
                    Ok(r) => Ok((n, r)),
                    Err(CallErr::NotLed(_)) => {
                        count("lock", "gone");
                        Err(proxy_gone(at.unit, "its node no longer leads the unit"))
                    }
                    Err(CallErr::Retry(e) | CallErr::Fatal(e)) => {
                        count("lock", "gone");
                        Err(proxy_gone(at.unit, &e.message))
                    }
                },
                None => first_lock(at.clone(), op.clone(), limit, &c).await,
            };
            // The call is over. A Release that came meanwhile (the
            // transaction ended while it waited: a lost client, KILL) found
            // no pin, or one this call would bring back: the proxy gets its
            // Release now instead of a pin.
            let released = {
                let mut m = held(&calls);
                if m.get(&key).is_some_and(|x| Arc::ptr_eq(x, &c)) {
                    m.remove(&key);
                }
                let released = {
                    let mut g = held(&c);
                    g.done = true;
                    g.released
                };
                if !released && let Ok((node, _)) = &answer {
                    held(&pins).insert(key, *node);
                }
                released
            };
            let (node, reply) = answer?;
            if released {
                release_send(node, at.clone());
            }
            let out = reply_of(&op, reply);
            count("lock", if out.is_ok() { "ok" } else { "refused" });
            metrics::histogram!("sprig_unit_peer_participant_seconds", "call" => "lock")
                .record(started.elapsed().as_secs_f64());
            out
        });
        Ok((task, call))
    }
}

/// A coordinator's lock call waiting while its statement may be killed
/// (SE2620): once the kill flag is up, `Release(interrupt_only)` goes to
/// the call's node (the pinned one, or the one a first lock went to), and
/// again every [`INTERRUPT_RESEND`] while the call is unanswered, at most
/// [`INTERRUPT_SENDS`] times. The participant ignores it for a proxy it
/// doesn't hold (yet), and ends the proxy's lock wait otherwise.
#[derive(Default)]
struct KillWatch {
    killed: bool,
    sent: u32,
    last: Option<Instant>,
}

impl KillWatch {
    fn poll(&mut self, at: &PartRef, call: &CallRef, interrupted: &(dyn Fn() -> bool + Sync)) {
        let node = {
            let g = held(call);
            if g.done {
                return;
            }
            g.node
        };
        if let Some(node) = self.due(Instant::now(), node, interrupted) {
            if self.sent == 1 && part_fault().interrupt_lost {
                // SE2651's test hook: this send is lost; the next one goes
                // INTERRUPT_RESEND later.
                return;
            }
            interrupt_on(node, at.clone());
        }
    }

    /// Whether every send is spent.
    fn spent(&self) -> bool {
        self.sent >= INTERRUPT_SENDS
    }

    /// The node to send the interrupt to now, if any.
    fn due(
        &mut self,
        now: Instant,
        node: Option<u64>,
        interrupted: &(dyn Fn() -> bool + Sync),
    ) -> Option<u64> {
        if !self.killed {
            if !interrupted() {
                return None;
            }
            self.killed = true;
        }
        if self.sent >= INTERRUPT_SENDS
            || self
                .last
                .is_some_and(|t| now.saturating_duration_since(t) < INTERRUPT_RESEND)
        {
            return None;
        }
        // None: still looking for the unit's leader, nothing to stop yet.
        let node = node?;
        if self.sent == 0 {
            count("release", "sent");
        }
        self.sent += 1;
        self.last = Some(now);
        Some(node)
    }
}

/// The waiter of an async lock call (SE2620). The front end drops a
/// statement's future at `KILL QUERY` (and when its client goes): the
/// call's task goes on, and its proxy would go on waiting and take the lock
/// for a statement that is gone. Dropped before the call answered, it ends
/// that wait as a kill does.
struct Waiter {
    call: CallRef,
    at: PartRef,
    answered: bool,
}

impl Drop for Waiter {
    fn drop(&mut self) {
        if self.answered || held(&self.call).done {
            return;
        }
        let (call, at) = (Arc::clone(&self.call), self.at.clone());
        let Ok(rt) = runtime() else { return };
        rt.spawn(async move {
            let mut kill = KillWatch::default();
            while !kill.spent() && !held(&call).done {
                kill.poll(&at, &call, &|| true);
                tokio::time::sleep(INTERRUPT_POLL).await;
            }
        });
    }
}

/// One `Release(interrupt_only)` to `node`, in the background (the
/// caller's [`KillWatch`] sends it again).
fn interrupt_on(node: u64, at: PartRef) {
    let Ok(rt) = runtime() else { return };
    rt.spawn(async move {
        interrupt_send(node, &at).await;
        if part_fault().interrupt_late {
            // SE2622's test hook: once more, late, as a resend after a lost
            // answer would come (the serving side must leave a later
            // statement's wait alone).
            tokio::time::sleep(INTERRUPT_LATE).await;
            interrupt_send(node, &at).await;
        }
    });
}

async fn interrupt_send(node: u64, at: &PartRef) {
    if node == me() {
        if let Ok(eng) = node_engine::engine() {
            interrupt_here(&eng, at);
        }
        return;
    }
    if let Err(CallErr::Retry(e) | CallErr::Fatal(e)) = release_on(node, at, true).await {
        tracing::debug!(node, unit = at.unit, txn = at.gtxn.id, error = %e.message,
            "UnitPeer: a killed statement's interrupt didn't reach the proxy's node");
    }
}

impl UnitParticipant for PeerParticipant {
    fn lock(
        &self,
        at: &PartRef,
        op: LockOp,
        interrupted: &(dyn Fn() -> bool + Sync),
    ) -> PartResult<LockReply> {
        let (task, call) = self.lock_task(at, op)?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let rt = runtime().map_err(PartError::statement)?;
        rt.spawn(async move {
            let _ = tx.send(task.await);
        });
        let mut kill = KillWatch::default();
        super::blocking(|| {
            loop {
                match rx.recv_timeout(INTERRUPT_POLL) {
                    Ok(Ok(r)) => return r,
                    Ok(Err(e)) => {
                        return Err(PartError::statement(SprigError::internal(format!(
                            "a remote lock call ended without an answer: {e}"
                        ))));
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        kill.poll(at, &call, interrupted);
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        return Err(PartError::statement(SprigError::internal(
                            "a remote lock call ended without an answer",
                        )));
                    }
                }
            }
        })
    }

    fn lock_async<'a>(
        &'a self,
        at: &'a PartRef,
        op: LockOp,
        interrupted: &'a (dyn Fn() -> bool + Sync),
    ) -> PartFuture<'a, LockReply> {
        Box::pin(async move {
            let (mut task, call) = self.lock_task(at, op)?;
            let mut waiter = Waiter {
                call: Arc::clone(&call),
                at: at.clone(),
                answered: false,
            };
            let mut kill = KillWatch::default();
            loop {
                tokio::select! {
                    r = &mut task => {
                        waiter.answered = true;
                        return r.unwrap_or_else(|e| Err(PartError::statement(SprigError::internal(
                            format!("a remote lock call ended without an answer: {e}"),
                        ))));
                    }
                    () = tokio::time::sleep(INTERRUPT_POLL) => {
                        kill.poll(at, &call, interrupted);
                    }
                }
            }
        })
    }

    fn prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<Ts> {
        let node = self.proxy_node(at)?;
        let started = Instant::now();
        let out = prepare_on(node, at.clone(), req.clone(), Vec::new());
        // SE2591: the pin goes only once the proxy prepared (its locks then
        // follow the prepare record). A prepare that failed, even one that
        // never reached the node, leaves the pin, so the transaction's
        // rollback sends the proxy its Release; one that did reach it and
        // prepared is aborted there by that Release (or by Resolve).
        if out.is_ok() {
            self.unpin(at);
        }
        count("prepare", if out.is_ok() { "ok" } else { "refused" });
        metrics::histogram!("sprig_unit_peer_participant_seconds", "call" => "prepare")
            .record(started.elapsed().as_secs_f64());
        out
    }

    fn commit(&self, at: &PartRef, req: &PrepareReq, others: &[OtherShare]) -> PartResult<Ts> {
        let node = self.proxy_node(at)?;
        let started = Instant::now();
        let out = prepare_on(node, at.clone(), req.clone(), others.to_vec());
        // On a refusal the pins stay: the transaction's rollback releases
        // the proxies that weren't prepared.
        if out.is_ok() {
            self.unpin(at);
            for o in others {
                self.unpin(&o.part);
            }
        }
        count("commit", if out.is_ok() { "ok" } else { "refused" });
        metrics::histogram!("sprig_unit_peer_participant_seconds", "call" => "commit")
            .record(started.elapsed().as_secs_f64());
        out
    }

    fn release(&self, at: &PartRef, interrupt_only: bool) {
        let key = (at.gtxn, at.unit);
        // SE2620: a lock call in flight has no pin yet (a first lock) or
        // would put it back: it is marked, and releases its proxy itself
        // once it answers; its node gets this Release now too.
        let node = {
            let calls = held(&self.calls);
            let call = calls.get(&key).map(|c| {
                let mut g = held(c);
                if !interrupt_only {
                    g.released = true;
                }
                g.node
            });
            let pinned = self.pinned(at);
            if !interrupt_only {
                self.unpin(at);
            }
            pinned.or(call.flatten())
        };
        let Some(node) = node else { return };
        count("release", "sent");
        if interrupt_only {
            // Not resent until acknowledged (SE2622): a statement's
            // interrupt is only for the wait it was sent for.
            interrupt_on(node, at.clone());
        } else {
            release_send(node, at.clone());
        }
    }

    fn resolve(&self, req: ResolveReq, done: Done<bool>) {
        let Ok(rt) = runtime() else {
            done(false);
            return;
        };
        rt.spawn(async move {
            let finished = resolve_on_leader(&req).await.unwrap_or(false);
            count("resolve", if finished { "finished" } else { "pending" });
            done(finished);
        });
    }

    fn outcome(&self, req: OutcomeReq, done: Done<Option<RemoteOutcome>>) {
        let Ok(rt) = runtime() else {
            done(None);
            return;
        };
        rt.spawn(async move {
            let o = outcome_on_leader(&req).await;
            count(
                "outcome",
                match o {
                    Some(RemoteOutcome::Committed(_)) => "committed",
                    Some(RemoteOutcome::Aborted) => "aborted",
                    Some(RemoteOutcome::Pending) => "pending",
                    None => "failed",
                },
            );
            done(o);
        });
    }
}

fn writes_msg(writes: &[(Bytes, Option<Bytes>)]) -> Vec<UnitWrite> {
    writes
        .iter()
        .map(|(k, v)| UnitWrite {
            key: k.to_vec(),
            delete: v.is_none(),
            value: v.as_ref().map(|v| v.to_vec()).unwrap_or_default(),
        })
        .collect()
}

fn writes_of(writes: Vec<UnitWrite>) -> Vec<(Bytes, Option<Bytes>)> {
    writes
        .into_iter()
        .map(|w| {
            (
                Bytes::from(w.key),
                (!w.delete).then(|| Bytes::from(w.value)),
            )
        })
        .collect()
}

/// A `Release` of `at`'s proxy (the transaction's end there) to `node`, in
/// the background: sent again until the node acknowledges it (SE2590).
fn release_send(node: u64, at: PartRef) {
    let Ok(rt) = runtime() else { return };
    rt.spawn(async move {
        if node == me() {
            if let Ok(eng) = node_engine::engine() {
                eng.part_release(&at, false);
            }
            return;
        }
        // SE2590: sent again until the node acknowledges it (the serving
        // side is idempotent), or it stops leading the unit (its proxy is
        // then rolled back there as moved).
        let lost_once = part_fault().release_lost;
        for (attempt, pause) in std::iter::once(None)
            .chain(RELEASE_RETRY.iter().copied().map(Some))
            .enumerate()
        {
            if let Some(p) = pause {
                tokio::time::sleep(p).await;
            }
            if attempt == 0 && lost_once {
                continue;
            }
            match release_on(node, &at, false).await {
                Ok(()) => {
                    if attempt > 0 {
                        count("release", "retried");
                    }
                    return;
                }
                Err(CallErr::NotLed(_)) => return,
                Err(CallErr::Retry(_)) => {}
                Err(CallErr::Fatal(e)) => {
                    count("release", "failed");
                    tracing::warn!(node, unit = at.unit, txn = at.gtxn.id, error = %e.message,
                        "UnitPeer: a remote transaction's Release was refused; its proxy keeps its locks until the sweep");
                    return;
                }
            }
        }
        count("release", "failed");
        tracing::warn!(
            node,
            unit = at.unit,
            txn = at.gtxn.id,
            "UnitPeer: a remote transaction's Release had no answer; its proxy keeps its locks until the sweep"
        );
    });
}

/// One `Release` to `node` (another node: the caller handles its own).
async fn release_on(node: u64, at: &PartRef, interrupt_only: bool) -> Result<(), CallErr> {
    let (mut c, addr) = client(node).await?;
    let mut r = tonic::Request::new(UnitReleaseRequest {
        part: Some(part_msg(at)),
        interrupt_only,
    });
    r.set_timeout(CALL_EXTRA);
    super::within(&addr, CALL_EXTRA, c.release(r))
        .await
        .map(|_| ())
        .map_err(|s| super::call_failed(&addr, &s))
}

/// One `Prepare` (with `others`: a commit the proxy's node coordinates) to
/// `node`, or the local engine when it is this node.
fn prepare_on(node: u64, at: PartRef, req: PrepareReq, others: Vec<OtherShare>) -> PartResult<Ts> {
    super::blocking(|| {
        super::run_blocking(async move {
            if node == me() {
                let eng = node_engine::engine().map_err(PartError::ends)?;
                return tokio::task::spawn_blocking(move || {
                    if others.is_empty() {
                        eng.part_prepare(&at, &req)
                    } else {
                        eng.part_commit(&at, &req, &others)
                    }
                })
                .await
                .map_err(|e| PartError::ends(SprigError::internal(format!("{e}"))))?;
            }
            if part_fault().prepare_unsent {
                // SE2592's test hook: as a connect failure before the
                // request leaves (the participant never sees it).
                return Err(PartError::ends(SprigError::new(
                    SprigCode::ShardMoved,
                    format!(
                        "ER_SPRIG_SHARD_MOVED: UnitPeer: node {node} wasn't reached (SPRIGDB_TEST_PART_FAULT prepare_unsent); retry"
                    ),
                )));
            }
            let (mut c, addr) = client(node).await.map_err(|e| match e {
                CallErr::NotLed(_) => proxy_gone(at.unit, "its node no longer leads the unit"),
                CallErr::Retry(e) | CallErr::Fatal(e) => PartError::ends(e),
            })?;
            let msg = UnitPrepareRequest {
                part: Some(part_msg(&at)),
                anchor: req.anchor,
                txid: req.txid,
                units: req.units.clone(),
                writes: writes_msg(&req.writes),
                one_phase: req.one_phase,
                others: others
                    .iter()
                    .map(|o| UnitPrepareShare {
                        part: Some(part_msg(&o.part)),
                        writes: writes_msg(&o.writes),
                    })
                    .collect(),
            };
            let mut r = tonic::Request::new(msg);
            // A coordinated commit prepares the others first.
            let limit = CALL_EXTRA * if others.is_empty() { 3 } else { 6 };
            r.set_timeout(limit);
            match super::within(&addr, limit, c.prepare(r)).await {
                Ok(reply) => {
                    let reply = reply.into_inner();
                    match reply.error {
                        Some(e) => Err(error_of(e)),
                        None => Ok(Ts(reply.ts)),
                    }
                }
                Err(s) => {
                    // Its outcome is unknown: the coordinator aborts,
                    // and the abort reaches the participant by Resolve.
                    let _ = super::call_failed(&addr, &s);
                    Err(PartError::ends(sprig_api::status::from_status(&s)))
                }
            }
        })
        .map_err(PartError::ends)
        .and_then(|x| x)
    })
}

/// The node leading `unit` now (this one included), within [`ROUTE_WAIT`].
async fn leader_of(unit: u64) -> Option<u64> {
    let deadline = Instant::now() + ROUTE_WAIT;
    loop {
        match node_engine::unit_leader(unit) {
            UnitLeader::Here | UnitLeader::Any => return Some(me()),
            UnitLeader::Node(n) => return Some(n),
            UnitLeader::Unknown => {}
        }
        if Instant::now() + ROUTE_PAUSE > deadline {
            return None;
        }
        tokio::time::sleep(ROUTE_PAUSE).await;
    }
}

async fn resolve_on_leader(req: &ResolveReq) -> Option<bool> {
    let node = leader_of(req.unit).await?;
    if node == me() {
        let eng = node_engine::engine().ok()?;
        let req = req.clone();
        return tokio::task::spawn_blocking(move || eng.part_resolve(&req))
            .await
            .ok()?
            .ok();
    }
    let (mut c, addr) = client(node).await.ok()?;
    let (committed, cts) = match req.outcome {
        RemoteOutcome::Committed(ts) => (true, ts.0),
        _ => (false, 0),
    };
    let mut r = tonic::Request::new(UnitResolveRequest {
        tenant: req.tenant,
        unit: req.unit,
        anchor: req.anchor,
        txid: req.txid,
        committed,
        cts,
    });
    r.set_timeout(CALL_EXTRA);
    super::within(&addr, CALL_EXTRA, c.resolve(r))
        .await
        .ok()
        .map(|x| x.into_inner().finished)
}

async fn outcome_on_leader(req: &OutcomeReq) -> Option<RemoteOutcome> {
    let node = leader_of(req.anchor).await?;
    if node == me() {
        let eng = node_engine::engine().ok()?;
        let req = *req;
        return tokio::task::spawn_blocking(move || eng.anchor_outcome(&req))
            .await
            .ok()?
            .ok();
    }
    let (mut c, addr) = client(node).await.ok()?;
    let mut r = tonic::Request::new(UnitOutcomeRequest {
        tenant: req.tenant,
        anchor: req.anchor,
        txid: req.txid,
    });
    r.set_timeout(CALL_EXTRA);
    let m = super::within(&addr, CALL_EXTRA, c.outcome(r))
        .await
        .ok()?
        .into_inner();
    Some(match m.outcome {
        1 => RemoteOutcome::Committed(Ts(m.cts)),
        2 => RemoteOutcome::Aborted,
        _ => RemoteOutcome::Pending,
    })
}

// ----- the participant's side --------------------------------------------------

fn serving() -> Result<Engine, tonic::Status> {
    crate::ops::clock::check_serving("unit_peer").map_err(|e| sprig_api::status::to_status(&e))?;
    node_engine::engine().map_err(|e| sprig_api::status::to_status(&e))
}

/// The lock requests this node serves now, by (transaction, unit, the
/// coordinator's statement): how many (SE2622). Each request counts only
/// under its own statement (SE2651): a later statement's request, refused
/// at once because the killed statement's request still holds the proxy,
/// leaves that statement's entry alone, so its interrupts still land.
static SERVING: std::sync::LazyLock<Mutex<HashMap<ServedKey, u32>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// (transaction, unit, the coordinator's statement).
type ServedKey = (GlobalTxn, u64, u32);

/// A lock request's place in [`SERVING`] while it runs.
struct Served(ServedKey);

impl Served {
    fn enter(at: &PartRef) -> Self {
        let key = (at.gtxn, at.unit, at.stmt);
        *held(&SERVING).entry(key).or_insert(0) += 1;
        Self(key)
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let mut m = held(&SERVING);
        if let Some(n) = m.get_mut(&self.0) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                m.remove(&self.0);
            }
        }
    }
}

/// Whether a lock request of `at`'s statement is served here now.
fn serves(m: &HashMap<ServedKey, u32>, at: &PartRef) -> bool {
    m.contains_key(&(at.gtxn, at.unit, at.stmt))
}

/// The engine's `part_lock` for a request this node serves (another
/// node's, or its own), its statement in [`SERVING`] while it runs.
fn served_lock(eng: &Engine, at: &PartRef, op: LockOp) -> PartResult<LockReply> {
    let _served = Served::enter(at);
    eng.part_lock(at, op)
}

/// `Release(interrupt_only)` here (SE2622): it ends the proxy's lock wait
/// only while a lock request of the interrupt's own statement is served
/// (the coordinator's statement number travels with both). An interrupt
/// that comes late (a resend after a lost answer, or one that overtook
/// nothing) leaves a later statement's wait alone, and one that came before
/// its request is sent again by the coordinator while the call waits.
fn interrupt_here(eng: &Engine, at: &PartRef) {
    let m = held(&SERVING);
    if serves(&m, at) {
        eng.part_release(at, true);
    } else {
        tracing::debug!(
            unit = at.unit,
            txn = at.gtxn.id,
            stmt = at.stmt,
            "UnitPeer: an interrupt for a statement not waiting here is ignored"
        );
    }
}

/// `Lock` (see the module notes).
///
/// # Errors
/// `FAILED_PRECONDITION` with `UnitNotLed` when this node doesn't lead the
/// unit and holds no proxy for the transaction; `INVALID_ARGUMENT`.
pub(super) async fn serve_lock(m: UnitLockRequest) -> Result<UnitLockReply, tonic::Status> {
    let eng = serving()?;
    let at = part_of_msg(m.part)?;
    let op = op_of(&m)?;
    let unit = at.unit;
    let r = tokio::task::spawn_blocking(move || served_lock(&eng, &at, op))
        .await
        .map_err(|e| tonic::Status::internal(format!("UnitPeer: lock task: {e}")))?;
    match r {
        Ok(r) => Ok(reply_msg(r)),
        Err(e) if not_led_here(&e) => Err(refusal(unit, &e.error).await),
        Err(e) => Ok(UnitLockReply {
            error: Some(error_msg(&e)),
            ..UnitLockReply::default()
        }),
    }
}

/// `Prepare` (see the module notes).
///
/// # Errors
/// `INVALID_ARGUMENT`.
pub(super) async fn serve_prepare(
    m: UnitPrepareRequest,
) -> Result<UnitPrepareReply, tonic::Status> {
    let eng = serving()?;
    let at = part_of_msg(m.part)?;
    let others = m
        .others
        .into_iter()
        .map(|o| {
            Ok(OtherShare {
                part: part_of_msg(o.part)?,
                writes: writes_of(o.writes),
            })
        })
        .collect::<Result<Vec<_>, tonic::Status>>()?;
    if !others.is_empty() && !m.one_phase {
        return Err(invalid("a prepare with other shares must be one-phase"));
    }
    let req = PrepareReq {
        anchor: m.anchor,
        txid: m.txid,
        units: m.units,
        writes: writes_of(m.writes),
        one_phase: m.one_phase,
        durability: at.opts.durability,
    };
    let r = tokio::task::spawn_blocking(move || {
        if others.is_empty() {
            eng.part_prepare(&at, &req)
        } else {
            eng.part_commit(&at, &req, &others)
        }
    })
    .await
    .map_err(|e| tonic::Status::internal(format!("UnitPeer: prepare task: {e}")))?;
    Ok(match r {
        Ok(ts) => UnitPrepareReply {
            error: None,
            ts: ts.0,
        },
        Err(e) => UnitPrepareReply {
            error: Some(error_msg(&e)),
            ts: 0,
        },
    })
}

/// `Release`.
///
/// # Errors
/// `INVALID_ARGUMENT`.
pub(super) async fn serve_release(
    m: UnitReleaseRequest,
) -> Result<UnitReleaseReply, tonic::Status> {
    let eng = node_engine::engine().map_err(|e| sprig_api::status::to_status(&e))?;
    let at = part_of_msg(m.part)?;
    let only = m.interrupt_only;
    tokio::task::spawn_blocking(move || {
        if only {
            interrupt_here(&eng, &at);
        } else {
            eng.part_release(&at, false);
        }
    })
    .await
    .map_err(|e| tonic::Status::internal(format!("UnitPeer: release task: {e}")))?;
    Ok(UnitReleaseReply {})
}

/// `Resolve`.
///
/// # Errors
/// `FAILED_PRECONDITION` with `UnitNotLed`; the engine's refusal.
pub(super) async fn serve_resolve(
    m: UnitResolveRequest,
) -> Result<UnitResolveReply, tonic::Status> {
    let eng = serving()?;
    led_here(m.unit).await?;
    let req = ResolveReq {
        unit: m.unit,
        tenant: m.tenant,
        anchor: m.anchor,
        txid: m.txid,
        outcome: if m.committed {
            RemoteOutcome::Committed(Ts(m.cts))
        } else {
            RemoteOutcome::Aborted
        },
    };
    let unit = req.unit;
    let r = tokio::task::spawn_blocking(move || eng.part_resolve(&req))
        .await
        .map_err(|e| tonic::Status::internal(format!("UnitPeer: resolve task: {e}")))?;
    match r {
        Ok(finished) => Ok(UnitResolveReply { finished }),
        Err(e) => Err(refusal(unit, &e).await),
    }
}

/// `Outcome`.
///
/// # Errors
/// `FAILED_PRECONDITION` with `UnitNotLed`; the engine's refusal.
pub(super) async fn serve_outcome(
    m: UnitOutcomeRequest,
) -> Result<UnitOutcomeReply, tonic::Status> {
    let eng = serving()?;
    led_here(m.anchor).await?;
    let req = OutcomeReq {
        tenant: m.tenant,
        anchor: m.anchor,
        txid: m.txid,
    };
    let r = tokio::task::spawn_blocking(move || eng.anchor_outcome(&req))
        .await
        .map_err(|e| tonic::Status::internal(format!("UnitPeer: outcome task: {e}")))?;
    match r {
        Ok(RemoteOutcome::Committed(cts)) => Ok(UnitOutcomeReply {
            outcome: 1,
            cts: cts.0,
        }),
        Ok(RemoteOutcome::Aborted) => Ok(UnitOutcomeReply { outcome: 2, cts: 0 }),
        Ok(RemoteOutcome::Pending) => Ok(UnitOutcomeReply { outcome: 0, cts: 0 }),
        Err(e) => Err(refusal(m.anchor, &e).await),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every lock op survives the wire form both ways.
    #[test]
    fn lock_ops_round_trip() {
        let k = Bytes::from_static(b"k");
        let r = KeyRange {
            start: b"a".to_vec(),
            end: Some(b"z".to_vec()),
        };
        let req = LockRequest {
            wait: Wait::Seconds(3),
            ..LockRequest::for_update()
        };
        let ops = [
            LockOp::Lock {
                key: k.clone(),
                req,
            },
            LockOp::Get {
                key: k.clone(),
                req: LockRequest::for_update(),
            },
            LockOp::Insert {
                key: k.clone(),
                how: InsertLock::replace().with_wait(Wait::NoWait),
            },
            LockOp::Write {
                key: k.clone(),
                put: true,
                written: true,
            },
            LockOp::Gap { range: r.clone() },
            LockOp::Scan {
                range: r,
                dir: Dir::Reverse,
                limit: 7,
                req,
            },
            LockOp::Unlock { key: k.clone() },
            LockOp::Current { key: k },
            LockOp::RollbackStatement,
        ];
        for op in ops {
            let m = op_msg(UnitPartRef::default(), &op);
            assert_eq!(op_of(&m).unwrap(), op);
        }
    }

    /// SE2620: a kill is sent once the flag is up and a node is known (a
    /// first lock's, before any pin), then again every `INTERRUPT_RESEND`
    /// while the call waits, at most `INTERRUPT_SENDS` times.
    #[test]
    fn a_kill_is_sent_to_the_called_node_and_sent_again() {
        let mut k = KillWatch::default();
        let t0 = Instant::now();
        assert_eq!(k.due(t0, Some(3), &|| false), None, "no kill yet");
        assert_eq!(k.due(t0, None, &|| true), None, "no node called yet");
        assert_eq!(
            k.due(t0, Some(3), &|| false),
            Some(3),
            "the kill is remembered"
        );
        assert_eq!(
            k.due(t0 + INTERRUPT_POLL, Some(3), &|| true),
            None,
            "not yet again"
        );
        let mut at = t0;
        for n in 1..INTERRUPT_SENDS {
            at += INTERRUPT_RESEND;
            assert_eq!(
                k.due(at, Some(2), &|| true),
                Some(2),
                "send {n}: the node the call went to"
            );
        }
        assert_eq!(
            k.due(at + INTERRUPT_RESEND * 4, Some(2), &|| true),
            None,
            "bounded"
        );
    }

    /// SE2620: a Release while a lock call is in flight (no pin yet) marks
    /// the call, which then releases its proxy instead of pinning it; one
    /// with only an interrupt doesn't.
    #[test]
    fn a_release_during_a_first_lock_marks_the_call() {
        let p = PeerParticipant::default();
        let at = PartRef {
            unit: 9,
            tenant: 4,
            gtxn: GlobalTxn {
                node: 2,
                id: 78,
                start: Ts(5),
            },
            coord_epoch: 0,
            opts: TxnOptions::mysql(),
            view: None,
            stmt: 1,
            opened: false,
        };
        let call: CallRef = Arc::new(Mutex::new(Call::default()));
        held(&p.calls).insert((at.gtxn, at.unit), Arc::clone(&call));
        p.release(&at, true);
        assert!(
            !held(&call).released,
            "an interrupt doesn't end the call's part"
        );
        p.release(&at, false);
        assert!(
            held(&call).released,
            "the rollback's Release marks the call"
        );
        assert_eq!(p.pinned(&at), None);
    }

    /// SE2651 (review21 L1): statement 7's lock request is served (its
    /// proxy waits); statement 8's request comes in, is refused at once
    /// (the proxy is busy) and leaves. Statement 7's entry stays, so its
    /// interrupt still lands; 8's late interrupt doesn't. Two requests of
    /// one statement count apart.
    #[test]
    fn a_refused_request_leaves_the_waiting_statements_entry() {
        let at = |stmt| PartRef {
            unit: 9,
            tenant: 4,
            gtxn: GlobalTxn {
                node: 2,
                id: 9_901,
                start: Ts(5),
            },
            coord_epoch: 0,
            opts: TxnOptions::mysql(),
            view: None,
            stmt,
            opened: true,
        };
        let is_served = |stmt| serves(&held(&SERVING), &at(stmt));
        let waiting = Served::enter(&at(7));
        {
            let _refused = Served::enter(&at(8));
            assert!(is_served(8));
        }
        assert!(is_served(7), "the killed statement's wait is still served");
        assert!(!is_served(8), "the refused request left");
        let again = Served::enter(&at(7));
        drop(waiting);
        assert!(is_served(7), "statement 7's second request still runs");
        drop(again);
        assert!(!is_served(7));
    }

    /// A part's options, view and statement survive the wire form.
    #[test]
    fn parts_round_trip() {
        let at = PartRef {
            unit: 9,
            tenant: 4,
            gtxn: GlobalTxn {
                node: 2,
                id: 77,
                start: Ts(5),
            },
            coord_epoch: 0,
            opts: TxnOptions::mysql().with_isolation(Isolation::ReadCommitted),
            view: Some(Ts(123)),
            stmt: 6,
            opened: true,
        };
        let back = part_of_msg(Some(part_msg(&at))).unwrap();
        assert_eq!(back.unit, at.unit);
        assert_eq!(back.gtxn, at.gtxn);
        assert_eq!(back.view, at.view);
        assert_eq!(back.stmt, at.stmt);
        assert_eq!(back.opts.isolation, at.opts.isolation);
        assert_eq!(back.opts.persona, at.opts.persona);
        assert_eq!(back.opts.lock_wait_timeout, at.opts.lock_wait_timeout);
        let e = PartError::ends(SprigError::standard(1213, *b"40001", "x"));
        let back = error_of(error_msg(&e));
        assert!(back.ends_txn);
        assert_eq!(sprig_engine::txn::errors::errno(&back.error), Some(1213));
    }
}
