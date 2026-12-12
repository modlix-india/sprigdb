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

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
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
}

/// The engine's remote-read switch and reader.
#[derive(Default)]
pub(crate) struct RemoteSlot {
    on: AtomicBool,
    reader: RwLock<Option<Arc<dyn UnitReader>>>,
    /// `replication.max_offset_ms` (0: [`DEFAULT_MAX_OFFSET_MS`]).
    max_offset_ms: AtomicU64,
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
    /// policy in scope: it reads the copy here, `crate::reads`).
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
        if (crate::shards::shard_of_unit(u).is_none() && !own)
            || !self.is_replicated_unit(u)
            || self.leader_epoch(u) > 0
        {
            return None;
        }
        slot.reader
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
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
        if keys.len() > MAX_GET_KEYS {
            return Err(SprigError::internal(format!(
                "a read at a timestamp takes at most {MAX_GET_KEYS} keys"
            )));
        }
        check_scope(at, keys, None).map_err(|w| scope_error(&w))?;
        let (mut t, waited) = self.read_at_prepare(at)?;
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
        let (mut t, waited) = self.read_at_prepare(at)?;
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
        }
    }

    fn fetch(&mut self) -> Result<()> {
        let req = ScanReq {
            range: &self.range,
            reverse: self.reverse,
            limit: self.limit,
            resume_after: self.resume.as_deref(),
            keys_only: false,
        };
        let r = self.reader.scan(&self.at, &req)?;
        self.started = true;
        self.observed = self.observed.max(r.observed);
        match r.outcome {
            ReadOutcome::Rows(page) => {
                self.more = page.more && page.resume.is_some();
                self.resume = page.resume;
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
