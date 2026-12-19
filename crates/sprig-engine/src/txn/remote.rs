//! Reads of a unit at a timestamp on the node that leads it, for a
//! transaction coordinated on another node (N2 M12, seam S3, SE1602 to
//! SE1605).
//!
//! ```text
//! coordinator (Txn, a snapshot read of a shard led elsewhere)
//!     Engine switch on (replication.global_snapshot) and the shard unit is
//!     replicated and not led here -> CommitPath::remote_reader(unit)
//!     -> UnitReader::get / scan with ReadAt { rts = the view's timestamp,
//!        uncertainty_limit, ... }  (the gateway's UnitPeer client)
//! leader (Engine::read_at_keys / read_at_scan)
//!     scope: the unit is the tenant's, every key inside the unit's range
//!     leads the unit (epoch), leader lease or majority (leader barrier),
//!       earlier leaders' prepared commits across units finished here
//!     hlc.observe(rts): every later commit here is above rts (the coarse
//!       timestamp cache, N2P-2)
//!     wait until visible_ts >= rts: no commit that took a timestamp at or
//!       below rts is still in flight (up to 5 s, then 39110)
//!     read at max(rts, uncertainty_limit) under a registered view; a key
//!       whose newest version there is above rts -> Uncertain(newest ts)
//!     pending versions read: wait until durable before answering
//! ```
//!
//! The engine holds no gRPC: the gateway installs a [`UnitReader`] with
//! [`crate::Engine::set_unit_reader`] and turns routing on with
//! [`crate::Engine::set_global_snapshot`]. Locking reads, writes and
//! SERIALIZABLE keep the one-node rule (SE142) until S2.
//!
//! **Uncertainty (M12 steps 3 and 5, SE1612, SE1613).** With routing on, a
//! read view records `uncertainty_limit = hlc.now() + max_offset` when it
//! opens (its timestamp stays the node's `visible_ts`). Each remote read
//! sends the limit, capped by the `observed` timestamp the unit's leader
//! last reported to this view. An `Uncertain(ts)` answer restarts the
//! statement with the view moved to `ts` when no earlier statement read at
//! the view (so nothing read at the old timestamp reached the client) and
//! the caller has sent none of the statement's rows (the gateway's
//! [`crate::txn::Txn::restart_statement`]); otherwise the transaction ends
//! with 1213.
//!
//! **Copies (SE2230).** A reader session's statement (a read policy in
//! scope) reads a shard unit on this node's own copy instead of its leader
//! when the copy is ready and keeps up ([`crate::Engine::with_copy_reads`]):
//! the same read at `rts` with the same window, after the copy waits to
//! hold `rts` and runs the session's barrier ([`crate::Engine::copy_wait`]).
//! A copy whose barriers took longer than [`COPY_LAG_BOUND`]
//! [`COPY_SLOW_MEASURES`] times in a row serves nothing until a recheck
//! finds it fast again; a statement over several
//! units runs their copies' waits side by side ([`prepare_all`]).
//!
//! **Reference units (SE2466 4(a), SE2569).** A tenant's reference unit
//! (`crate::shards::is_reference_unit`) has a copy on every node holding a
//! copy of the tenant's unit, so every statement reads it here, not only a
//! reader session's: the same copy read at the view's timestamp, with the
//! reader's [`ReferencePolicy`] (`sharding.reference_reads`,
//! `sharding.reference_max_lag_ms`) in place of [`COPY_CLOSE_WAIT`] and
//! [`COPY_LAG_BOUND`]. The copy waits up to the policy's lag for the read
//! timestamp, then the read goes to the unit's leader (the primary); a copy
//! whose catch-up took longer than the lag once is stale, and reads go to
//! the primary at once until a recheck finds it caught up. With
//! `sharding.reference_reads = primary` every read goes to the primary.
//! The reader is told how each read was served
//! ([`UnitReader::reference_read`]).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};

use super::mvcc::Version;
use super::{CommitPath, Dir, Isolation, Ts, Txn, TxnOptions};
use crate::keys::KeyRange;
use crate::locks::TxnId;
use crate::log::UnitId;

/// How long a read at a timestamp waits for commits at or below it (in
/// flight here, or prepared across units by an earlier leader).
pub const READ_AT_WAIT: Duration = Duration::from_secs(5);

/// How long a read on a copy ([`CopyReader`]) waits for the copy to hold
/// the read timestamp (an idle unit closing it) before it asks the leader.
/// Short: on a copy that keeps up a closing takes a few milliseconds, and
/// a copy further behind answers later than the leader would (with Raft
/// frames to it delayed 150 ms, exact reads waiting 1 s took ten times as
/// long as on the leaders).
pub const COPY_CLOSE_WAIT: Duration = Duration::from_millis(50);

/// The longest catch-up a copy may take and still serve a reader session's
/// statements (SE2230, option (b)): how long its latest read barrier took,
/// from the ask to the leader until this replica applied what the leader
/// had committed (one round trip to the leader plus the apply backlog). A
/// copy measured slower [`COPY_SLOW_MEASURES`] times in a row serves
/// nothing; its reads go to the leader at once. A copy beside its leader
/// catches up in a few milliseconds; one whose
/// Raft frames arrive 150 ms late takes 300 ms or more, and its reads took
/// seven to nine times as long as the leaders' answers.
pub const COPY_LAG_BOUND: Duration = Duration::from_millis(20);

/// How often a copy measured beyond [`COPY_LAG_BOUND`] is measured again:
/// a read barrier in the background, which no read waits for.
pub const COPY_RECHECK: Duration = Duration::from_secs(1);

/// How many measures in a row beyond [`COPY_LAG_BOUND`] make a copy slow.
/// A copy that keeps up, on a busy machine under writes, takes 20-60 ms
/// now and then between barriers of a few milliseconds (one measure over
/// the bound sent a unit's reads to its leader 35 times in 70 s); a copy
/// that lags is over the bound every time. One measure within the bound
/// makes a slow copy serve again.
pub const COPY_SLOW_MEASURES: u32 = 3;

/// `sharding.reference_max_lag_ms`'s default (LLD 15): the policy a reader
/// that names none gives a reference unit ([`ReferencePolicy::default`]).
pub const DEFAULT_REFERENCE_MAX_LAG: Duration = Duration::from_millis(2_000);

/// How a node reads a tenant's reference unit that it holds a copy of but
/// doesn't lead (SE2466 4(a), SE2569): the reader's settings, asked once per
/// transaction and unit ([`UnitReader::reference_policy`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReferencePolicy {
    /// `sharding.reference_reads = local`: read this node's copy at the
    /// view's timestamp; `primary` (false): read the unit's leader.
    pub local: bool,
    /// `sharding.reference_max_lag_ms`: how long a read waits for the copy
    /// to hold its timestamp before it reads the primary, and the longest
    /// catch-up that keeps the copy serving.
    pub max_lag: Duration,
}

impl Default for ReferencePolicy {
    fn default() -> Self {
        Self {
            local: true,
            max_lag: DEFAULT_REFERENCE_MAX_LAG,
        }
    }
}

/// How one read of a reference unit this node doesn't lead was served
/// ([`UnitReader::reference_read`]): on this node's copy, or on the primary
/// (the unit's leader) and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReferenceServed {
    /// On this node's copy, after its waits.
    Copy,
    /// On the primary: `sharding.reference_reads = primary`.
    Primary,
    /// On the primary: no copy here is ready (none placed here, or it
    /// hasn't caught up with what its group committed).
    NotReady,
    /// On the primary, without waiting: the copy's last catch-up took
    /// longer than `sharding.reference_max_lag_ms` (stale until a recheck).
    Stale,
    /// On the primary: the copy didn't hold the read timestamp within
    /// `sharding.reference_max_lag_ms`, or its read barrier failed.
    Behind,
    /// On the primary: the copy refused the read after its waits (the
    /// timestamp is below what it keeps, for one).
    Refused,
}

impl ReferenceServed {
    /// The metric label.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Copy => "copy",
            Self::Primary => "primary",
            Self::NotReady => "not_ready",
            Self::Stale => "stale",
            Self::Behind => "behind",
            Self::Refused => "refused",
        }
    }
}

/// The bounds a copy read waits and is judged by: a shard's for a reader
/// session (SE2230), or a reference unit's policy (SE2569).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CopyBound {
    /// How long a read waits for the copy to hold its timestamp.
    wait: Duration,
    /// The longest catch-up that keeps the copy serving.
    lag: Duration,
    /// Measures in a row beyond `lag` that make the copy slow.
    measures: u32,
    /// The catch-up measured is the whole wait (the timestamp and the
    /// barrier), not the barrier alone.
    whole: bool,
}

impl CopyBound {
    /// A shard copy serving reader sessions (SE2230).
    pub(crate) const SHARD: CopyBound = CopyBound {
        wait: COPY_CLOSE_WAIT,
        lag: COPY_LAG_BOUND,
        measures: COPY_SLOW_MEASURES,
        whole: false,
    };

    /// A reference unit's copy under `p` (SE2569): it waits up to the lag,
    /// and one catch-up beyond it makes it stale.
    pub(crate) fn reference(p: &ReferencePolicy) -> Self {
        Self {
            wait: p.max_lag,
            lag: p.max_lag,
            measures: 1,
            whole: true,
        }
    }

    /// The catch-up noted for a copy whose barrier failed: beyond the
    /// bound.
    fn slow_mark(&self) -> Duration {
        self.lag * 2
    }
}

/// Most keys one [`UnitReader::get`] carries (the proto's limit).
pub const MAX_GET_KEYS: usize = 1024;

/// Rows a scan page holds when the caller names no limit.
pub const DEFAULT_SCAN_LIMIT: usize = 256;

/// Most rows a scan page holds whatever the caller asks.
pub const MAX_SCAN_LIMIT: usize = 4096;

/// About how many bytes of keys and values a scan page holds before it ends
/// early with `more`.
pub const SCAN_PAGE_BYTES: usize = 4 << 20;

/// `replication.max_offset_ms`'s default: the uncertainty window a read
/// view takes until the gateway sets the node's value
/// ([`crate::Engine::set_max_offset_ms`]).
pub const DEFAULT_MAX_OFFSET_MS: u64 = 250;

/// Restarts one statement may make after uncertainty conflicts before it
/// gives up with 1213. Each restart moves the view up to a version inside
/// the window, so the window shrinks; commits keep landing in it only while
/// the leaders' clocks are below the limit (about twice the bound).
pub const MAX_UNCERTAIN_RESTARTS: u32 = 64;

/// Who reads, and at which timestamp: one read of one unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadAt {
    /// The unit read (a shard's unit, or a tenant's).
    pub unit: u64,
    /// The tenant the transaction's session is bound to: the unit must be
    /// one of its units and every key inside the unit's range.
    pub tenant: u64,
    /// The coordinator's transaction id (logs, and S2's proxy state).
    pub txn: TxnId,
    /// The statement's isolation (reads served are snapshot reads only).
    pub isolation: Isolation,
    /// The read timestamp: the coordinator's view timestamp.
    pub rts: Ts,
    /// The view's uncertainty limit: a version in `(rts, limit]` on a key
    /// read answers [`ReadOutcome::Uncertain`]. `Ts(0)` (or anything at or
    /// below `rts`): no window. The view's limit (SE1612), already capped
    /// by `observed` (SE1613).
    pub uncertainty_limit: Ts,
    /// The newest timestamp this unit's leader reported to this read view
    /// (`Ts(0)`: none yet). Not sent: the limit is capped with it before
    /// the read.
    pub observed: Ts,
}

impl ReadAt {
    /// The timestamp the serving node reads at: the limit when it is above
    /// `rts`, else `rts`.
    #[must_use]
    pub fn read_ts(&self) -> Ts {
        self.rts.max(self.uncertainty_limit)
    }
}

/// Where a read made of several reads starts ([`crate::txn::Txn::read_mark`]):
/// whether a snapshot read's result had gone back to the caller before
/// it. A read that starts after one did can't restart: that result was
/// read at the old view (SE2262).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadMark {
    pub(crate) escaped: bool,
}

/// A version newer than the read timestamp but inside the uncertainty
/// window: the coordinator must read again at `ts` or later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Uncertain {
    /// The newest such version's commit timestamp.
    pub ts: Ts,
    /// One key that had it (logs).
    pub key: Vec<u8>,
}

impl std::fmt::Display for Uncertain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a version at {} is inside the read's uncertainty window",
            self.ts.0
        )
    }
}

impl std::error::Error for Uncertain {}

/// What a read at a timestamp found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOutcome<T> {
    /// The rows.
    Rows(T),
    /// A version inside the uncertainty window (no rows).
    Uncertain(Uncertain),
}

/// A read's outcome with what the serving node reports beside it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRead<T> {
    /// Rows, or uncertain.
    pub outcome: ReadOutcome<T>,
    /// The serving node's hybrid clock right after the read (an observed
    /// timestamp: every commit it makes later is above it).
    pub observed: Ts,
    /// How long the read waited before reading (leadership confirmed,
    /// commits at or below `rts` finished).
    pub waited: Duration,
}

/// One page of a scan at a timestamp.
#[derive(Debug, Clone, Copy)]
pub struct ScanReq<'a> {
    /// `[start, end)` in physical keys of the unit; `end` must be set.
    pub range: &'a KeyRange,
    /// Descending keys.
    pub reverse: bool,
    /// Rows per page; 0: [`DEFAULT_SCAN_LIMIT`]. At most
    /// [`MAX_SCAN_LIMIT`].
    pub limit: usize,
    /// Continue after this key (exclusive, in scan order): the previous
    /// page's `resume`.
    pub resume_after: Option<&'a [u8]>,
    /// Keys only (values left empty).
    pub keys_only: bool,
    /// A row filter for the serving node (SE2240): bytes of the gateway's
    /// SQL layer, which the engine only carries. The serving node may leave
    /// out rows it refuses ([`ScanPage::scanned`] counts what it read);
    /// one that can't apply it answers every row.
    pub filter: Option<&'a [u8]>,
}

/// A scan page's rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanPage {
    /// Live rows in scan order.
    pub rows: Vec<(Bytes, Bytes)>,
    /// More rows may follow: continue with `resume_after = resume`.
    pub more: bool,
    /// The last key of the page when `more`.
    pub resume: Option<Bytes>,
    /// With a [`ScanReq::filter`] applied: the rows the page read before
    /// the filter left some out; 0 when none was applied.
    pub scanned: usize,
}

/// Reads units led by other nodes at a timestamp: the gateway's `UnitPeer`
/// client. Called on the transaction's thread; it blocks until the leader
/// answers (or the unit turns out to be led here, which it serves with
/// [`crate::Engine::read_at_keys`] / [`crate::Engine::read_at_scan`]).
pub trait UnitReader: Send + Sync {
    /// The values of `keys` (physical keys of `at.unit`, at most
    /// [`MAX_GET_KEYS`]) at `at.rts`, aligned with `keys` (`None`: no live
    /// row).
    ///
    /// # Errors
    /// No leader reachable in time (39110, retryable), the leader's refusal.
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>>;

    /// One page of a scan of `at.unit` at `at.rts`.
    ///
    /// # Errors
    /// As for [`UnitReader::get`].
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>>;

    /// Whether this node holds a copy of `unit` that a reader session's
    /// statement reads instead of asking the unit's leader (SE2230): a
    /// replica placed here that knows its leader and has caught up. False
    /// by default.
    fn copy_ready(&self, unit: u64) -> bool {
        let _ = unit;
        false
    }

    /// Whether [`UnitReader::prepare`] has waits to run before reads at
    /// `at`. False by default.
    fn wants_prepare(&self, at: &ReadAt) -> bool {
        let _ = at;
        false
    }

    /// Runs the waits reads at `at` need before they can be served (a
    /// copy's catch-up, SE2230) ahead of the reads: a statement that reads
    /// several units calls it for all of them at once
    /// ([`prepare_all`]), so the waits overlap instead of adding up. What
    /// it finds is kept for the reads; their errors are the reads' own.
    /// Nothing by default.
    fn prepare(&self, at: &ReadAt) {
        let _ = at;
    }

    /// How this node reads `unit`, a tenant's reference unit it doesn't
    /// lead (SE2569): the tenant's `sharding.reference_reads` and
    /// `sharding.reference_max_lag_ms`. The defaults (`local`, 2 s) by
    /// default.
    fn reference_policy(&self, unit: u64) -> ReferencePolicy {
        let _ = unit;
        ReferencePolicy::default()
    }

    /// Notes how a read of `unit`, a reference unit this node doesn't lead,
    /// was served, and how long its copy's waits took (zero when they
    /// didn't run). Nothing by default.
    fn reference_read(&self, unit: u64, served: ReferenceServed, waited: Duration) {
        let _ = (unit, served, waited);
    }
}

/// Runs [`UnitReader::prepare`] for every reader that has waits to run,
/// side by side (SE2230): each on its own thread but the first, under the
/// statement's read policy and in the caller's runtime context (so time
/// reads as on the caller, as in [`get_all`]), off the runtime's worker.
/// With fewer than two such readers nothing is done here: the read itself
/// waits.
pub(super) fn prepare_all(items: &[(Arc<dyn UnitReader>, ReadAt)]) {
    let waiting: Vec<&(Arc<dyn UnitReader>, ReadAt)> =
        items.iter().filter(|(r, at)| r.wants_prepare(at)).collect();
    let Some(((first, first_at), rest)) = waiting.split_first().map(|(f, r)| (*f, r)) else {
        return;
    };
    if rest.is_empty() {
        return;
    }
    let policy = crate::reads::current();
    let rt = tokio::runtime::Handle::try_current().ok();
    super::mvcc::off_worker(|| {
        std::thread::scope(|s| {
            for &(r, at) in rest {
                let p = policy.clone();
                let rt = rt.clone();
                let run = move || {
                    let _rt = rt.as_ref().map(tokio::runtime::Handle::enter);
                    match p {
                        Some(p) => crate::reads::sync_scope(p, || r.prepare(at)),
                        None => r.prepare(at),
                    }
                };
                let spawned = std::thread::Builder::new()
                    .name("copy-prepare".into())
                    .spawn_scoped(s, run);
                if let Err(e) = spawned {
                    // The read waits for itself instead.
                    tracing::debug!(error = %e, "could not start a copy's catch-up wait");
                }
            }
            first.prepare(first_at);
        });
    });
}

/// One unit's part of a multi-key read: its reader, the read, and its keys
/// (at most [`MAX_GET_KEYS`]).
pub(super) struct GetPart<'a> {
    pub(super) reader: Arc<dyn UnitReader>,
    pub(super) at: ReadAt,
    pub(super) keys: Vec<&'a [u8]>,
}

impl GetPart<'_> {
    fn get(&self) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.reader.get(&self.at, &self.keys)
    }
}

/// Runs every part's [`UnitReader::get`] at once (SE2450): each on its own
/// thread but the first, under the statement's read policy and in the
/// caller's runtime context (so time reads as on the caller: a paused
/// test or simulation clock is the runtime's), off the runtime's worker,
/// so a read of keys led on several other nodes costs one round trip, not
/// one per unit. The answers come in the parts' order. A part whose thread
/// can't start is read on this thread afterwards.
pub(super) fn get_all(parts: &[GetPart<'_>]) -> Vec<Result<RemoteRead<Vec<Option<Bytes>>>>> {
    let Some((first, rest)) = parts.split_first() else {
        return Vec::new();
    };
    if rest.is_empty() {
        return vec![first.get()];
    }
    let policy = crate::reads::current();
    let rt = tokio::runtime::Handle::try_current().ok();
    super::mvcc::off_worker(|| {
        std::thread::scope(|s| {
            let started: Vec<_> = rest
                .iter()
                .map(|part| {
                    let p = policy.clone();
                    let rt = rt.clone();
                    let run = move || {
                        let _rt = rt.as_ref().map(tokio::runtime::Handle::enter);
                        match p {
                            Some(p) => crate::reads::sync_scope(p, || part.get()),
                            None => part.get(),
                        }
                    };
                    std::thread::Builder::new()
                        .name("unit-get".into())
                        .spawn_scoped(s, run)
                        .map_err(|e| {
                            // This part is read here, after the first.
                            tracing::debug!(error = %e, "could not start a unit read");
                        })
                        .ok()
                })
                .collect();
            let mut out = Vec::with_capacity(parts.len());
            out.push(first.get());
            for (part, h) in rest.iter().zip(started) {
                out.push(match h {
                    Some(h) => h.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
                    None => part.get(),
                });
            }
            out
        })
    })
}

/// A reader session's reads of a unit on this node's own copy of it
/// (SE2230), at the view's timestamp and with its uncertainty window, as
/// the unit's leader answers them ([`crate::Engine::read_at_keys`]), once
/// per read timestamp after the copy's waits ([`crate::Engine::copy_wait`]).
/// A read the copy can't serve now (retryable) goes to the leader's reader.
pub(crate) struct CopyReader {
    engine: crate::Engine,
    leader: Arc<dyn UnitReader>,
    /// What the copy's waits found for one read timestamp
    /// ([`crate::Engine::copy_wait`]): whether reads at it are served here
    /// (else by the leader). The waits run once per timestamp: what they
    /// establish (the copy holds the unit at `rts`, and every commit
    /// acknowledged before the view opened) stays true.
    ready: Mutex<Option<(Ts, bool)>>,
    /// What the copy's waits are bounded and judged by.
    bound: CopyBound,
    /// A tenant's reference unit (SE2569): how each read was served goes
    /// to the leader's reader ([`UnitReader::reference_read`]).
    reference: bool,
}

impl CopyReader {
    fn found(&self, at: &ReadAt) -> Option<bool> {
        match *self.ready.lock().unwrap_or_else(PoisonError::into_inner) {
            Some((rts, here)) if rts == at.rts => Some(here),
            _ => None,
        }
    }

    /// Whether reads at `at` are served on this copy, running the copy's
    /// waits the first time for `at.rts`. A retryable refusal (the copy
    /// can't hold `at.rts` in time, its barrier failed) sends the reads to
    /// the leader.
    fn here(&self, at: &ReadAt) -> Result<bool> {
        if let Some(here) = self.found(at) {
            return Ok(here);
        }
        let started = Instant::now();
        let here = match self.engine.copy_wait(at, self.bound) {
            Ok(()) => true,
            Err(e) if e.retryable && e.code() == Some(SprigCode::ShardMoved) => false,
            Err(e) => return Err(e),
        };
        if self.reference {
            let served = if here {
                ReferenceServed::Copy
            } else {
                ReferenceServed::Behind
            };
            self.leader
                .reference_read(at.unit, served, started.elapsed());
        }
        *self.ready.lock().unwrap_or_else(PoisonError::into_inner) = Some((at.rts, here));
        Ok(here)
    }

    /// A read the copy refused after its waits goes to the leader.
    fn refused(&self, at: &ReadAt) {
        if self.reference {
            self.leader
                .reference_read(at.unit, ReferenceServed::Refused, Duration::ZERO);
        }
    }
}

impl UnitReader for CopyReader {
    fn get(&self, at: &ReadAt, keys: &[&[u8]]) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        if self.here(at)? {
            match self.engine.read_at_keys_on(at, keys, true) {
                Err(e) if e.retryable && e.code() == Some(SprigCode::ShardMoved) => {
                    self.refused(at);
                }
                r => return r,
            }
        }
        self.leader.get(at, keys)
    }

    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        if self.here(at)? {
            match self.engine.read_at_scan_on(at, req, true) {
                Err(e) if e.retryable && e.code() == Some(SprigCode::ShardMoved) => {
                    self.refused(at);
                }
                r => return r,
            }
        }
        self.leader.scan(at, req)
    }

    fn wants_prepare(&self, at: &ReadAt) -> bool {
        self.found(at).is_none()
    }

    fn prepare(&self, at: &ReadAt) {
        let _ = self.here(at);
    }
}

/// A copy's latest measured catch-up (SE2230, [`COPY_LAG_BOUND`]).
#[derive(Debug, Clone, Copy)]
struct CopyLag {
    /// How long its latest read barrier took.
    took: Duration,
    /// Measures in a row beyond the bound, this one included.
    over: u32,
    /// When it was measured.
    at: Instant,
    /// A measure in the background is running.
    checking: bool,
    /// The bound it was measured against.
    bound: CopyBound,
}

/// The engine's remote-read switch and reader.
#[derive(Default)]
pub(crate) struct RemoteSlot {
    on: AtomicBool,
    reader: RwLock<Option<Arc<dyn UnitReader>>>,
    /// `replication.max_offset_ms` (0: [`DEFAULT_MAX_OFFSET_MS`]).
    max_offset_ms: AtomicU64,
    /// Each unit's copy here as last measured (SE2230).
    copy_lag: Mutex<HashMap<u64, CopyLag>>,
}

impl std::fmt::Debug for RemoteSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteSlot")
            .field("on", &self.on.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// 1213 for a read that met a version inside its uncertainty window, with
/// the [`Uncertain`] as its source ([`uncertain_of`] finds it): step 5 of
/// M12 restarts the statement at `ts` while no rows went to the client.
#[must_use]
pub fn uncertain_error(u: Uncertain) -> SprigError {
    super::errors::deadlock().with_source(u)
}

/// The [`Uncertain`] an error carries, when it is a read's uncertainty
/// conflict ([`uncertain_error`]).
#[must_use]
pub fn uncertain_of(e: &SprigError) -> Option<&Uncertain> {
    e.source
        .as_deref()
        .and_then(|s| s.downcast_ref::<Uncertain>())
}

/// The view's uncertainty limit when a view opens now on `shared`'s node
/// with a bound of `max_offset_ms` (SE1612): every commit acknowledged
/// anywhere before now took a timestamp at or below it, while every two
/// nodes' clocks are within the bound.
#[must_use]
pub(crate) fn limit_now(shared: &super::TxnShared, max_offset_ms: u64) -> Ts {
    Ts(shared.now().0.saturating_add(max_offset_ms << 16))
}

/// The limit a read of a unit sends: the view's `limit`, capped by the
/// unit's leader's `observed` timestamp (SE1613), and none when that is not
/// above `rts`.
#[must_use]
pub(crate) fn capped_limit(rts: Ts, limit: Ts, observed: Ts) -> Ts {
    let l = if observed > Ts(0) {
        limit.min(observed)
    } else {
        limit
    };
    if l > rts { l } else { Ts(0) }
}

/// Moves `shared`'s node to `ts` for a read there: its clock goes to at least
/// `ts` (so every commit it makes afterwards is above it, the coarse
/// timestamp cache of N2P-2), then it waits until every commit that took a
/// timestamp at or below `ts` is published (`visible_ts >= ts`), up to
/// `wait`.
///
/// # Errors
/// Commits at or below `ts` didn't finish within `wait` (39110, retryable);
/// `what` names the reader in the message.
pub(crate) fn catch_up(
    shared: &super::TxnShared,
    ts: Ts,
    wait: Duration,
    what: &str,
) -> Result<()> {
    shared.observe(ts);
    if shared.visible_ts() >= ts {
        return Ok(());
    }
    let deadline = Instant::now() + wait;
    let mut pause = Duration::from_micros(20);
    while shared.visible_ts() < ts {
        if Instant::now() >= deadline {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: commits at or below the read timestamp didn't finish on {what} in time ({} s); retry",
                    READ_AT_WAIT.as_secs()
                ),
            ));
        }
        std::thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(1));
    }
    Ok(())
}

/// 39110 (retryable): this node doesn't lead `unit` now.
#[must_use]
pub fn not_led(unit: u64) -> SprigError {
    SprigError::new(
        SprigCode::ShardMoved,
        format!(
            "ER_SPRIG_SHARD_MOVED: this node doesn't lead unit {unit} now; retry on its leader"
        ),
    )
}

/// Why a read at a timestamp is outside its tenant's scope (LLD 57's
/// wall): the unit isn't the tenant's, or a key or range leaves the unit's
/// keys. The gateway answers `PERMISSION_DENIED`.
///
/// # Errors
/// The reason, for the log and the status.
pub fn check_scope(
    at: &ReadAt,
    keys: &[&[u8]],
    range: Option<&KeyRange>,
) -> std::result::Result<(), String> {
    let unit = UnitId(at.unit);
    let ok_unit = match crate::shards::shard_of_unit(unit) {
        Some((t, _)) => t == at.tenant,
        // A tenant's own unit (partition groups and node units are not
        // read this way).
        None => at.unit == at.tenant && at.unit >> 61 == 0 && at.tenant != 0,
    };
    if !ok_unit {
        return Err(format!(
            "unit {} is not one of tenant {}'s units",
            at.unit, at.tenant
        ));
    }
    let owned = crate::shards::unit_data_range(unit);
    let inside =
        |k: &[u8]| k >= owned.start.as_slice() && owned.end.as_deref().is_none_or(|e| k < e);
    for k in keys {
        if !inside(k) {
            return Err(format!("a key is outside unit {}'s keys", at.unit));
        }
    }
    if let Some(r) = range {
        let Some(end) = r.end.as_deref() else {
            return Err("a scan must end inside the unit's keys".to_owned());
        };
        let end_ok = owned.end.as_deref().is_none_or(|e| end <= e);
        if !inside(&r.start) || !end_ok || end < r.start.as_slice() {
            return Err(format!("the scan range is outside unit {}'s keys", at.unit));
        }
    }
    Ok(())
}

fn scope_error(why: &str) -> SprigError {
    SprigError::new(
        SprigCode::RemoteAccessDenied,
        format!("read at a timestamp refused: {why}"),
    )
}

impl crate::Engine {
    /// A read-only transaction whose read view opens at `ts` and stays
    /// registered until the transaction ends, so GC keeps every version it
    /// may read however long it runs (a long backfill reading one
    /// timestamp, n2-m16; reads at a timestamp for another node, S3). It
    /// reads this node's state as it is: no read barrier, no follower or
    /// remote reads, so the caller leads the data or knows its copy holds
    /// `ts`. One view for the whole transaction (READ COMMITTED reads as
    /// REPEATABLE READ). Writes, notes and locking reads in it are refused
    /// with 1792 (`ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION`).
    ///
    /// # Errors
    /// `ts` is below the versions this node keeps (the published GC
    /// watermark): 39110, retryable at a newer timestamp.
    pub fn begin_at(&self, opts: TxnOptions, ts: Ts) -> Result<Txn> {
        let path: Arc<dyn CommitPath> = Arc::new(self.clone());
        let t = Txn::begin_read_at(path, opts, ts);
        // Registered first, then compared: a watermark published from now
        // on stays at or below the view.
        let wm = self.gc_watermark();
        if ts < wm {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: timestamp {} is older than the versions this node keeps ({}); retry at a newer one",
                    ts.0, wm.0
                ),
            ));
        }
        Ok(t)
    }

    /// Installs (or with `None` removes) the reader for units led by other
    /// nodes. Routing also needs [`crate::Engine::set_global_snapshot`].
    pub fn set_unit_reader(&self, reader: Option<Arc<dyn UnitReader>>) {
        *self
            .remote_slot()
            .reader
            .write()
            .unwrap_or_else(PoisonError::into_inner) = reader;
    }

    /// Turns the routing of snapshot reads of shards led by other nodes to
    /// their leaders on or off (`replication.global_snapshot`; off by
    /// default). Transactions take it when they begin.
    pub fn set_global_snapshot(&self, on: bool) {
        self.remote_slot().on.store(on, Ordering::Release);
    }

    /// Whether the routing is on ([`crate::Engine::set_global_snapshot`]).
    #[must_use]
    pub fn global_snapshot(&self) -> bool {
        self.remote_slot().on.load(Ordering::Acquire)
    }

    /// Sets the bound on any two nodes' clocks (`replication.max_offset_ms`)
    /// that read views with remote reads take as their uncertainty window
    /// (SE1612). Views opened from now on take it.
    pub fn set_max_offset_ms(&self, ms: u64) {
        self.remote_slot()
            .max_offset_ms
            .store(ms, Ordering::Relaxed);
    }

    /// The bound views take ([`crate::Engine::set_max_offset_ms`];
    /// [`DEFAULT_MAX_OFFSET_MS`] until set).
    #[must_use]
    pub fn max_offset_ms(&self) -> u64 {
        match self.remote_slot().max_offset_ms.load(Ordering::Relaxed) {
            0 => DEFAULT_MAX_OFFSET_MS,
            ms => ms,
        }
    }

    /// The reader for `unit` when a snapshot read of it goes to its leader
    /// elsewhere: the switch is on, a reader is installed, and `unit` is a
    /// replicated shard unit this node doesn't lead. With sessions on any
    /// node ([`crate::Engine::set_sessions_anywhere`], SE1628) the tenant's
    /// own unit too, except for a reader session's statement (a read
    /// policy in scope: it reads the copy here, `crate::reads`). A reader
    /// session's statement reads a shard unit on this node's own copy when
    /// the reader says the copy is ready and it keeps up
    /// ([`crate::Engine::with_copy_reads`], SE2230): the leader's answer at
    /// the view's timestamp, given here.
    ///
    /// A shard unit led here is read from this node's state, except where
    /// [`Engine::led_here_reads_through_reader`] says otherwise: then the
    /// installed reader itself, whose leader path on this node reads at the
    /// view's timestamp with its uncertainty window (SE2645).
    pub(crate) fn remote_reader_for(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        let slot = self.remote_slot();
        if !slot.on.load(Ordering::Acquire) {
            return None;
        }
        let u = UnitId(unit);
        let own = crate::shards::shard_of_unit(u).is_none()
            && unit >> 61 == 0
            && unit != 0
            && self.sessions_anywhere()
            && crate::reads::current().is_none();
        let led = self.leader_epoch(u) > 0;
        if (crate::shards::shard_of_unit(u).is_none() && !own)
            || !self.is_replicated_unit(u)
            || (led && (own || !self.led_here_reads_through_reader(u)))
        {
            return None;
        }
        let reader = slot
            .reader
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()?;
        if led {
            return Some(reader);
        }
        Some(self.with_copy_reads(unit, reader))
    }

    /// Whether a snapshot read of `unit`, a shard unit led here, goes
    /// through the installed reader (the leader path: `read_at_keys` /
    /// `read_at_scan` on this node, at the view's timestamp with the view's
    /// uncertainty window, SE1613) instead of this node's store at the
    /// view's timestamp alone (SE2645).
    ///
    /// Today: under a reader session's statement (a read policy in scope,
    /// SE2230). Its view may have been opened at another unit's copy, at
    /// the highest version that copy applied (`Txn::follow`), which can be
    /// far below what this node has committed to the units it leads since:
    /// read from the store at that view, their newer rows would be missed
    /// with no error and no bound. Through the leader path a newer version
    /// in the window restarts the statement above it, as a copy read on a
    /// unit led elsewhere does. Other statements open their views here
    /// (this node's visible timestamp, which covers every commit to a unit
    /// it leads) and keep the plain local read.
    ///
    /// Further cases where a view's timestamp may sit below a unit's
    /// versions on this node (SE2599: a unit whose leadership started after
    /// the view opened) are added to this function.
    #[allow(clippy::unused_self)] // The seam: SE2599's case reads this engine's leadership starts.
    fn led_here_reads_through_reader(&self, unit: UnitId) -> bool {
        let _ = unit;
        crate::reads::current().is_some()
    }

    /// The reader of `unit` (a unit this node doesn't lead) for the
    /// running statement, given `leader`, its reader on the unit's leader:
    /// for a reader session's statement (a read policy in scope) this
    /// node's own copy when `leader` says the copy is ready
    /// ([`UnitReader::copy_ready`]) and it keeps up: its catch-up wasn't
    /// measured beyond [`COPY_LAG_BOUND`] [`COPY_SLOW_MEASURES`] times in a
    /// row (SE2230); `leader` otherwise. The copy
    /// answers as the leader would at the view's timestamp
    /// ([`crate::Engine::copy_wait`]), and sends the read to `leader` when
    /// it can't. Public for paths that install their own readers (the
    /// simulators).
    ///
    /// A tenant's reference unit is read on this node's copy by every
    /// statement, under the reader's [`ReferencePolicy`]
    /// (SE2569).
    pub fn with_copy_reads(&self, unit: u64, leader: Arc<dyn UnitReader>) -> Arc<dyn UnitReader> {
        if crate::shards::is_reference_unit(UnitId(unit)) {
            return self.reference_reads(unit, leader);
        }
        if crate::reads::current().is_some() && leader.copy_ready(unit) && self.copy_keeps_up(unit)
        {
            return Arc::new(CopyReader {
                engine: self.clone(),
                leader,
                ready: Mutex::new(None),
                bound: CopyBound::SHARD,
                reference: false,
            });
        }
        leader
    }

    /// The reader of `unit`, a tenant's reference unit this node doesn't
    /// lead, for any statement (SE2466 4(a), SE2569): this node's copy
    /// under the reader's [`ReferencePolicy`] when the policy reads locally,
    /// a copy here is ready ([`UnitReader::copy_ready`]) and it isn't stale
    /// (its last catch-up within the policy's lag); `leader`, the primary,
    /// otherwise, noted with the reason ([`UnitReader::reference_read`]).
    fn reference_reads(&self, unit: u64, leader: Arc<dyn UnitReader>) -> Arc<dyn UnitReader> {
        let policy = leader.reference_policy(unit);
        let served = if !policy.local {
            ReferenceServed::Primary
        } else if !leader.copy_ready(unit) {
            ReferenceServed::NotReady
        } else if !self.copy_keeps_up(unit) {
            ReferenceServed::Stale
        } else {
            return Arc::new(CopyReader {
                engine: self.clone(),
                leader,
                ready: Mutex::new(None),
                bound: CopyBound::reference(&policy),
                reference: true,
            });
        };
        leader.reference_read(unit, served, Duration::ZERO);
        leader
    }

    /// The latest measured catch-up of this node's copy of `unit`
    /// ([`COPY_LAG_BOUND`]); `None` before any.
    #[must_use]
    pub fn copy_lag(&self, unit: u64) -> Option<Duration> {
        self.copy_lags().get(&unit).map(|l| l.took)
    }

    /// Tests: makes the latest measure of `unit`'s copy `by` older, and
    /// says whether a recheck is running.
    #[cfg(test)]
    pub(crate) fn age_copy_lag(&self, unit: u64, by: Duration) -> Option<bool> {
        let mut lags = self.copy_lags();
        let l = lags.get_mut(&unit)?;
        l.at = l.at.checked_sub(by).unwrap_or(l.at);
        Some(l.checking)
    }

    fn copy_lags(&self) -> std::sync::MutexGuard<'_, HashMap<u64, CopyLag>> {
        self.remote_slot()
            .copy_lag
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes how long this node's copy of `unit` took to catch up with its
    /// leader (a read barrier's time, or a wait for the read timestamp that
    /// ran out). A copy turning slow ([`COPY_SLOW_MEASURES`] in a row over
    /// [`COPY_LAG_BOUND`]) or serving again is logged.
    #[cfg(test)]
    pub(crate) fn note_copy_lag(&self, unit: u64, took: Duration) {
        self.note_copy_lag_within(unit, took, CopyBound::SHARD);
    }

    /// [`crate::Engine::note_copy_lag`] against `bound` (a reference unit's
    /// policy, SE2569).
    pub(crate) fn note_copy_lag_within(&self, unit: u64, took: Duration, bound: CopyBound) {
        let (was_slow, slow) = {
            let mut lags = self.copy_lags();
            let before = lags.get(&unit).copied();
            let over = if took > bound.lag {
                before.map_or(0, |l| l.over).saturating_add(1)
            } else {
                0
            };
            lags.insert(
                unit,
                CopyLag {
                    took,
                    over,
                    at: Instant::now(),
                    checking: false,
                    bound,
                },
            );
            (
                before.is_some_and(|l| l.over >= l.bound.measures),
                over >= bound.measures,
            )
        };
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        if slow && !was_slow {
            tracing::info!(
                unit,
                took_ms = ms(took),
                bound_ms = ms(bound.lag),
                "this node's copy of a unit is slow to catch up with its leader: reader sessions read the unit on its leader"
            );
        } else if was_slow && !slow {
            tracing::info!(
                unit,
                took_ms = ms(took),
                "this node's copy of a unit keeps up with its leader again: reader sessions read it here"
            );
        }
    }

    /// Whether this node's copy of `unit` serves reader sessions: never
    /// measured, or not measured beyond [`COPY_LAG_BOUND`]
    /// [`COPY_SLOW_MEASURES`] times in a row. A slow copy is measured again
    /// every [`COPY_RECHECK`], in the background
    /// ([`crate::Engine::recheck_copy`]); until then its reads go to the
    /// leader without waiting.
    fn copy_keeps_up(&self, unit: u64) -> bool {
        let mut lags = self.copy_lags();
        let Some(l) = lags.get_mut(&unit) else {
            return true;
        };
        if l.over < l.bound.measures {
            return true;
        }
        if !l.checking && l.at.elapsed() >= COPY_RECHECK {
            l.checking = true;
            let bound = l.bound;
            drop(lags);
            self.recheck_copy(unit, bound);
        }
        false
    }

    /// Measures this node's copy of `unit` again, on a thread of its own:
    /// one read barrier, timed. Without replication (or when the thread
    /// can't start) the copy stays slow until the next recheck.
    fn recheck_copy(&self, unit: u64, bound: CopyBound) {
        let weak = self.downgrade();
        let spawned = std::thread::Builder::new()
            .name("copy-recheck".into())
            .spawn(move || {
                let Some(e) = weak.upgrade() else {
                    return;
                };
                let started = Instant::now();
                let ok = e.replicated_log().cloned().is_some_and(|r| {
                    crate::repl::ReplicatedLog::read_barrier(&*r, UnitId(unit)).is_ok()
                });
                let took = started.elapsed();
                e.note_copy_lag_within(
                    unit,
                    if ok {
                        took
                    } else {
                        took.max(bound.slow_mark())
                    },
                    bound,
                );
            });
        if let Err(e) = spawned {
            tracing::debug!(error = %e, "could not start a copy's recheck");
            if let Some(l) = self.copy_lags().get_mut(&unit) {
                l.checking = false;
                l.at = Instant::now();
            }
        }
    }

    /// The values of `keys` (physical keys of `at.unit`, at most
    /// [`MAX_GET_KEYS`]) at `at.rts`, on the unit's leader, aligned with
    /// `keys`. See the module notes for the steps.
    ///
    /// # Errors
    /// Outside the tenant's scope (39302); this node doesn't lead
    /// the unit, or commits at or below `rts` didn't finish within
    /// [`READ_AT_WAIT`] (39110, retryable); the read timestamp is older
    /// than the versions this node keeps (retryable); the store's.
    pub fn read_at_keys(
        &self,
        at: &ReadAt,
        keys: &[&[u8]],
    ) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        self.read_at_keys_on(at, keys, false)
    }

    /// [`crate::Engine::read_at_keys`] on the unit's leader, or with `copy`
    /// on this node's copy of it once [`crate::Engine::copy_wait`] passed
    /// for `at` ([`CopyReader`]).
    fn read_at_keys_on(
        &self,
        at: &ReadAt,
        keys: &[&[u8]],
        copy: bool,
    ) -> Result<RemoteRead<Vec<Option<Bytes>>>> {
        if keys.len() > MAX_GET_KEYS {
            return Err(SprigError::internal(format!(
                "a read at a timestamp takes at most {MAX_GET_KEYS} keys"
            )));
        }
        check_scope(at, keys, None).map_err(|w| scope_error(&w))?;
        let (mut t, waited) = if copy {
            (self.read_at_txn(at)?, Duration::ZERO)
        } else {
            self.read_at_prepare(at)?
        };
        let found = t.versions_at(keys)?;
        let mut newest: Option<Uncertain> = None;
        let mut rows = Vec::with_capacity(found.len());
        for (k, v) in keys.iter().zip(found) {
            match v {
                Some((ts, _)) if ts > at.rts => {
                    if newest.as_ref().is_none_or(|u| ts > u.ts) {
                        newest = Some(Uncertain {
                            ts,
                            key: k.to_vec(),
                        });
                    }
                    rows.push(None);
                }
                Some((_, value)) => rows.push(value),
                None => rows.push(None),
            }
        }
        self.read_at_finish(&mut t)?;
        Ok(self.read_at_reply(
            newest.map_or(ReadOutcome::Rows(rows), ReadOutcome::Uncertain),
            waited,
        ))
    }

    /// One page of a scan of `at.unit` at `at.rts`, on the unit's leader.
    ///
    /// # Errors
    /// As for [`crate::Engine::read_at_keys`].
    pub fn read_at_scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> Result<RemoteRead<ScanPage>> {
        self.read_at_scan_on(at, req, false)
    }

    /// [`crate::Engine::read_at_scan`] on the unit's leader, or with `copy`
    /// on this node's copy of it once [`crate::Engine::copy_wait`] passed
    /// for `at` ([`CopyReader`]).
    fn read_at_scan_on(
        &self,
        at: &ReadAt,
        req: &ScanReq<'_>,
        copy: bool,
    ) -> Result<RemoteRead<ScanPage>> {
        check_scope(at, &[], Some(req.range)).map_err(|w| scope_error(&w))?;
        let mut range = req.range.clone();
        if let Some(after) = req.resume_after {
            if req.reverse {
                if range.end.as_deref().is_none_or(|e| after < e) {
                    range.end = Some(after.to_vec());
                }
            } else {
                let mut next = after.to_vec();
                next.push(0);
                if next > range.start {
                    range.start = next;
                }
            }
        }
        let limit = match req.limit {
            0 => DEFAULT_SCAN_LIMIT,
            n => n.min(MAX_SCAN_LIMIT),
        };
        let (mut t, waited) = if copy {
            (self.read_at_txn(at)?, Duration::ZERO)
        } else {
            self.read_at_prepare(at)?
        };
        let dir = if req.reverse {
            Dir::Reverse
        } else {
            Dir::Forward
        };
        let window = at.read_ts() > at.rts;
        let (seen, exhausted) = t.scan_versions(&range, dir, limit, window)?;
        let mut page = ScanPage::default();
        let mut newest: Option<Uncertain> = None;
        let mut bytes = 0usize;
        let mut live = 0usize;
        let mut cut = false;
        for (key, ts, value) in seen {
            if ts.is_some_and(|ts| ts > at.rts) {
                let ts = ts.unwrap_or(Ts(0));
                if newest.as_ref().is_none_or(|u| ts > u.ts) {
                    newest = Some(Uncertain {
                        ts,
                        key: key.to_vec(),
                    });
                }
                continue;
            }
            let Some(v) = value else { continue };
            live += 1;
            bytes += key.len() + if req.keys_only { 0 } else { v.len() };
            page.rows
                .push((key, if req.keys_only { Bytes::new() } else { v }));
            if bytes >= SCAN_PAGE_BYTES && live < limit {
                cut = true;
                break;
            }
        }
        self.read_at_finish(&mut t)?;
        if newest.is_none() {
            page.more = cut || !exhausted;
            if page.more {
                page.resume = page.rows.last().map(|(k, _)| k.clone());
                if page.resume.is_none() {
                    page.more = false;
                }
            }
        }
        Ok(self.read_at_reply(
            newest.map_or(ReadOutcome::Rows(page), ReadOutcome::Uncertain),
            waited,
        ))
    }

    /// Leadership, the read view, the timestamp cache and the waits before
    /// a read at `at.rts` (see the module notes): the transaction that
    /// reads, and how long the waits took. The view is registered before
    /// the waits, so GC keeps what the read needs while it waits.
    fn read_at_prepare(&self, at: &ReadAt) -> Result<(Txn, Duration)> {
        let started = Instant::now();
        let unit = UnitId(at.unit);
        if self.is_replicated_unit(unit) && self.leader_epoch(unit) == 0 {
            return Err(not_led(at.unit));
        }
        let t = self.read_at_txn(at)?;
        // On the leader: its lease (or a majority) confirms it still leads,
        // and commits across units an earlier leader left prepared here are
        // finished. A replica that lost the lead meanwhile gets a timestamp
        // back: it doesn't lead.
        if self.follower_read(unit)?.is_some() {
            return Err(not_led(at.unit));
        }
        // The timestamp cache (N2P-2): every commit this node makes from
        // now on takes a timestamp above rts. Commits that took a timestamp
        // at or below rts before that are in flight: wait until the views
        // see them.
        catch_up(
            self.txn_shared(),
            at.rts,
            READ_AT_WAIT.saturating_sub(started.elapsed()),
            &format!("unit {}'s leader", at.unit),
        )?;
        // S2: a commit across nodes prepared here at or below the read
        // stays invisible until its outcome is known (SE1608).
        while self.txn_shared().prepared_below(at.unit, at.read_ts()) {
            self.resolve_cross_unit();
            if !self.txn_shared().prepared_below(at.unit, at.read_ts()) {
                break;
            }
            if started.elapsed() >= READ_AT_WAIT {
                tracing::warn!(unit = at.unit, entries = %self.txn_shared().describe_prepared(at.unit), "a read waited out a commit across nodes prepared here");
                return Err(SprigError::new(
                    SprigCode::ShardMoved,
                    format!(
                        "ER_SPRIG_SHARD_MOVED: a commit across nodes is prepared on unit {} and has no outcome here yet; retry",
                        at.unit
                    ),
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok((t, started.elapsed()))
    }

    /// The waits before reads at `at.rts` on this node's copy of
    /// `at.unit`, which it doesn't lead (SE2230), with a read view
    /// registered at the timestamp while they run (GC keeps what the reads
    /// need):
    /// - the copy holds the unit at `at.rts` whole: its readable timestamp
    ///   is at or above it (within a unit commits follow log order, so no
    ///   commit at or below it comes later). An idle unit is asked to close
    ///   its timestamp there ([`crate::Engine::want_closed`]), and the wait
    ///   lasts up to the bound's wait ([`COPY_CLOSE_WAIT`] for a shard);
    /// - then the session's barrier ([`crate::Engine::follower_read`]: a
    ///   read barrier for an exact read, the bound for a bounded one), and
    ///   the wait for commits across units prepared here. After a read
    ///   barrier the copy holds every commit acknowledged before the read
    ///   started, so the uncertainty window answers as on the leader: a
    ///   version in `(rts, uncertainty_limit]` is `Uncertain`, and the
    ///   statement restarts above it.
    ///
    /// An exact read's barrier time is the copy's catch-up
    /// ([`COPY_LAG_BOUND`]), noted (a bounded read's isn't: one served at
    /// once says nothing of the lag, and its wait is the policy's); so is a
    /// wait for the timestamp that ran out, and a failed barrier. A copy that came
    /// to lead the unit meanwhile runs the leader's checks instead.
    ///
    /// # Errors
    /// Retryable (39110), and the reads then go to the leader: the unit
    /// isn't replicated here (a copy outside the replicated log can't show
    /// it holds the leader's commits), the copy didn't reach `at.rts` in
    /// time, or its barrier failed.
    ///
    /// `bound` is a shard copy's ([`CopyBound::SHARD`]), or a reference
    /// unit's policy (SE2569): it waits up to the policy's lag for the
    /// timestamp, and its whole wait is its catch-up.
    pub(crate) fn copy_wait(&self, at: &ReadAt, bound: CopyBound) -> Result<()> {
        let unit = UnitId(at.unit);
        if !self.is_replicated_unit(unit) {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: unit {} isn't replicated here, so this node's copy of it can't show it holds the leader's commits; retry on its leader",
                    at.unit
                ),
            ));
        }
        if self.leader_epoch(unit) > 0 {
            return self.read_at_prepare(at).map(|_| ());
        }
        let view = self.read_at_txn(at)?;
        let started = Instant::now();
        if self.unit_readable_ts(unit) < at.rts.0 {
            // An ask the leader doesn't meet at once (its own commits at
            // or below rts still in flight, or a closing just made) is
            // asked again, every few milliseconds. The wait leaves the
            // runtime's worker (as `wait_cross_finished`'s does).
            super::mvcc::off_worker(|| {
                let mut asked: Option<Instant> = None;
                let mut pause = Duration::from_micros(50);
                while self.unit_readable_ts(unit) < at.rts.0 {
                    if asked.is_none_or(|a| a.elapsed() >= Duration::from_millis(5)) {
                        self.want_closed(unit, at.rts.0);
                        asked = Some(Instant::now());
                    }
                    if started.elapsed() >= bound.wait {
                        self.note_copy_lag_within(at.unit, started.elapsed(), bound);
                        return Err(SprigError::new(
                            SprigCode::ShardMoved,
                            format!(
                                "ER_SPRIG_SHARD_MOVED: this node's copy of unit {} doesn't hold the read timestamp yet; retry on its leader",
                                at.unit
                            ),
                        ));
                    }
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(Duration::from_millis(1));
                }
                Ok(())
            })?;
        }
        let exact = !matches!(
            crate::reads::current().map(|p| p.mode),
            Some(crate::reads::ReadMode::Bounded { .. })
        );
        let barrier = Instant::now();
        let read = self.follower_read(unit);
        let took = barrier.elapsed();
        let took = if bound.whole { started.elapsed() } else { took };
        match &read {
            Ok(_) if exact => self.note_copy_lag_within(at.unit, took, bound),
            Ok(_) => {}
            Err(_) => self.note_copy_lag_within(at.unit, took.max(bound.slow_mark()), bound),
        }
        if read?.is_none() {
            // It leads the unit now: the leader's own checks.
            drop(view);
            return self.read_at_prepare(at).map(|_| ());
        }
        Ok(())
    }

    /// A read-only transaction with its view registered at `at.read_ts()`
    /// ([`crate::Engine::begin_at`]).
    fn read_at_txn(&self, at: &ReadAt) -> Result<Txn> {
        let t = self.begin_at(TxnOptions::mariadb(), at.read_ts())?;
        let wm = self.gc_watermark();
        if at.rts < wm {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: the read timestamp {} is older than the versions unit {}'s leader keeps ({}); retry the transaction",
                    at.rts.0, at.unit, wm.0
                ),
            ));
        }
        Ok(t)
    }

    /// Pending versions read (queued in the log, not yet applied) are
    /// waited on until durable: the coordinator can't wait on this node's
    /// log entries itself.
    fn read_at_finish(&self, t: &mut Txn) -> Result<()> {
        let dep = t.take_dep();
        if dep.index() > 0 {
            CommitPath::settle(self, &dep)?;
        }
        Ok(())
    }

    fn read_at_reply<T>(&self, outcome: ReadOutcome<T>, waited: Duration) -> RemoteRead<T> {
        RemoteRead {
            outcome,
            observed: self.txn_shared().hlc.last(),
            waited,
        }
    }
}

/// A unit this transaction's view reads on its leader elsewhere.
pub(super) struct RemoteUnit {
    pub(super) unit: u64,
    pub(super) reader: Arc<dyn UnitReader>,
    /// The newest observed timestamp its leader reported (step 5).
    pub(super) observed: Ts,
}

/// A scan of one unit on its leader, page by page, as the transaction's
/// merge reads a store scan.
pub(super) struct RemoteScan {
    reader: Arc<dyn UnitReader>,
    at: ReadAt,
    range: KeyRange,
    reverse: bool,
    limit: usize,
    rows: VecDeque<(Bytes, Bytes)>,
    resume: Option<Bytes>,
    started: bool,
    more: bool,
    /// The newest observed timestamp of the pages read.
    pub(super) observed: Ts,
    /// The row filter sent with each page (SE2240).
    filter: Option<Bytes>,
    /// Rows the serving node read and its filter left out.
    pub(super) filtered: u64,
}

impl RemoteScan {
    pub(super) fn new(
        reader: Arc<dyn UnitReader>,
        at: ReadAt,
        range: KeyRange,
        dir: Dir,
        limit: usize,
    ) -> Self {
        Self {
            reader,
            at,
            range,
            reverse: dir == Dir::Reverse,
            limit: limit.clamp(1, MAX_SCAN_LIMIT),
            rows: VecDeque::new(),
            resume: None,
            started: false,
            more: true,
            observed: Ts(0),
            filter: None,
            filtered: 0,
        }
    }

    /// Sends `filter` with each page (SE2240).
    pub(super) fn with_filter(mut self, filter: Option<Bytes>) -> Self {
        self.filter = filter;
        self
    }

    fn fetch(&mut self) -> Result<()> {
        let req = ScanReq {
            range: &self.range,
            reverse: self.reverse,
            limit: self.limit,
            resume_after: self.resume.as_deref(),
            keys_only: false,
            filter: self.filter.as_deref(),
        };
        let r = self.reader.scan(&self.at, &req)?;
        self.started = true;
        self.observed = self.observed.max(r.observed);
        match r.outcome {
            ReadOutcome::Rows(page) => {
                self.more = page.more && page.resume.is_some();
                self.resume = page.resume;
                let left_out = page.scanned.saturating_sub(page.rows.len());
                self.filtered += u64::try_from(left_out).unwrap_or(u64::MAX);
                self.rows.extend(page.rows);
                Ok(())
            }
            ReadOutcome::Uncertain(u) => Err(uncertain_error(u)),
        }
    }
}

impl super::transaction::Visible for RemoteScan {
    fn next_visible(&mut self) -> Result<Option<(Bytes, Version)>> {
        while self.rows.is_empty() && (self.more || !self.started) {
            self.fetch()?;
        }
        Ok(self.rows.pop_front().map(|(k, v)| {
            (
                k,
                Version {
                    ts: self.at.rts,
                    value: Some(v),
                },
            )
        }))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod restart_tests;
