//! One unit's transaction state: the clock, the lock table, the pending
//! overlay, read views, and the commit path with early lock release.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::Result;

use super::durable::DurableTicket;
use super::hlc::{Clock, Hlc, SystemClock, Ts};
use super::mvcc::encode_value_into;
use super::overlay::Overlay;
use super::{CommitPath, UnitConfig};
use crate::keys;
use crate::locks::{LockConfig, LockTable, TxnId};
use crate::log::{Durability, Payload};
use crate::store::Cf;

pub(super) mod cross;

pub(crate) use cross::Committed;
pub(crate) use cross::Remotes;
use cross::Share;

const VIEW_SHARDS: usize = 16;
/// How often (in commits) the GC watermark is pushed to the store side.
const WATERMARK_EVERY: u64 = 1024;

/// Counters for status output and benchmarks.
#[derive(Debug, Default)]
pub struct TxnStats {
    /// Transactions that committed writes.
    pub commits: AtomicU64,
    /// Transactions rolled back (explicitly or by an error).
    pub rollbacks: AtomicU64,
    /// Reads that returned a pending version (each gates a reply).
    pub pending_reads: AtomicU64,
    /// Statements restarted with their read view moved up after a read of
    /// a shard on its leader elsewhere met a version inside the view's
    /// uncertainty window (N2 M12, SE1613).
    pub uncertain_restarts: AtomicU64,
    /// Transactions ended with 1213 after such a conflict, because an
    /// earlier statement had read at the view or the statement's rows had
    /// gone to the client (SE1613).
    pub uncertain_aborts: AtomicU64,
    /// Rows restored to a prepared transaction's lock owner that another
    /// transaction held (SE2331's guard; it should stay 0).
    pub restore_conflicts: AtomicU64,
}

/// SE2331's guard over every engine in this process: the sum of every
/// [`TxnStats::restore_conflicts`], kept also after an engine is dropped
/// (a sim's crash, a restart). A release build has no `debug_assert`, so
/// the sims read this after each seed (SE2334).
static RESTORE_CONFLICTS_ALL: AtomicU64 = AtomicU64::new(0);

/// Restore conflicts (SE2331's guard) counted by every engine of this
/// process since it started. It should stay 0.
#[must_use]
pub fn restore_conflicts_total() -> u64 {
    RESTORE_CONFLICTS_ALL.load(Ordering::Relaxed)
}

/// Counts one restore conflict without an engine, so a test can check that
/// whatever reads [`restore_conflicts_total`] fails on it (SE2334).
#[doc(hidden)]
pub fn count_restore_conflict_for_test() {
    RESTORE_CONFLICTS_ALL.fetch_add(1, Ordering::Relaxed);
}

type HeldQueue = (Mutex<VecDeque<(DurableTicket, TxnId)>>, Condvar);

/// A transaction after `XA PREPARE`: it belongs to the unit, not to a
/// session, until it is committed or rolled back by its XID.
#[derive(Debug, Clone)]
pub(crate) struct PreparedTxn {
    /// The id its locks are held under.
    pub(crate) id: TxnId,
    /// Its buffered writes, in key order.
    pub(crate) writes: Vec<(Bytes, Option<Bytes>)>,
    /// The log entry of its prepare record.
    pub(crate) ticket: DurableTicket,
    /// The durability class its session asked for.
    pub(crate) durability: Option<Durability>,
    /// The unit holding its prepare record.
    pub(crate) home: u64,
    /// Its other units: each holds a share record of the branch (its
    /// writes and locks there), so each unit's leader holds them (SE2290).
    pub(crate) shares: Vec<u64>,
    /// A session is committing or rolling it back right now. It stays
    /// listed meanwhile, so its XID stays taken.
    pub(crate) finishing: bool,
    /// The generation of the claim that set `finishing` (SE2358; 0: never
    /// claimed since it was listed). A claim's late end touches the branch
    /// only under its own generation.
    pub(crate) claim: u64,
}

/// An `XA COMMIT` or `XA ROLLBACK` across units under way, by the branch's
/// lock owner (SE2358).
#[derive(Debug)]
struct XaFinish {
    xid: Vec<u8>,
    /// Its claim's generation.
    claim: u64,
    rollback: bool,
    /// Its coordinator stopped part way and returned: the resolver that
    /// finishes its commit across units ends the claim.
    left: bool,
    /// The commit across units' outcome, once its locks were released
    /// (`true`: committed).
    outcome: Option<bool>,
}

/// Commit timestamps taken and not yet published, and the newest one
/// published.
#[derive(Debug, Default)]
struct Inflight {
    open: BTreeMap<Ts, u32>,
    done_max: Ts,
}

/// One part of a commit: the writes, plain writes and notes for one unit.
#[derive(Default)]
struct UnitPart<'a> {
    writes: Vec<(Bytes, Option<Bytes>)>,
    extras: Vec<&'a super::transaction::Extra>,
    delete: Option<&'a [u8]>,
}

/// The node's transaction state, shared by every transaction: one clock,
/// one lock table and one set of read views over all units, and each
/// unit's commit latch.
pub struct TxnShared {
    pub(crate) hlc: Hlc,
    pub(crate) locks: Arc<LockTable>,
    pub(crate) overlay: Overlay,
    /// Leadership changes on this node that can drop pending versions (a
    /// step-down, a fresh epoch), counted after the unit's new epoch is set
    /// and before its versions drop: a read view that sees it unchanged
    /// after a read knows no unit it read here changed leader epoch
    /// (SE1611).
    leader_changes: AtomicU64,
    /// One commit latch per unit: a unit's commits take their timestamps
    /// and log indexes in the same order. A commit across units holds every
    /// unit's latch, taken in unit order.
    latches: RwLock<HashMap<u64, Arc<Mutex<()>>>>,
    /// Commits that took a timestamp and are not yet in the overlay.
    inflight: Mutex<Inflight>,
    /// Signalled when `visible_ts` moves.
    published: Condvar,
    /// Counts commits published to the overlay (a locking scan rereads
    /// when it moved).
    commit_seq: AtomicU64,
    /// Commits whose versions are still in the overlay: `(unit, index,
    /// keys)`.
    unapplied: Mutex<VecDeque<(u64, u64, Vec<Bytes>)>>,
    /// Every commit at or below this timestamp is in the overlay or the
    /// store. New read views take it, on every unit of the node.
    visible_ts: AtomicU64,
    views: [Mutex<BTreeMap<Ts, usize>>; VIEW_SHARDS],
    next_txn: AtomicU64,
    open_txns: AtomicUsize,
    early_lock_release: AtomicBool,
    /// Single-unit commits batch at the unit's latch (SE980): one waiting
    /// committer takes the latch for every commit queued behind it.
    commit_batching: AtomicBool,
    /// Each unit's queue of commits waiting for its latch (SE980).
    queues: RwLock<HashMap<u64, Arc<CommitQueue>>>,
    min_retention_ms: AtomicU64,
    pub(crate) max_txn_bytes: AtomicUsize,
    /// The engine's transaction pool: write sets are charged to it (SE446).
    pool: OnceLock<Arc<crate::budget::Pool>>,
    /// With early lock release off: commits whose locks wait for durability.
    held: Arc<HeldQueue>,
    releaser: OnceLock<()>,
    recovered: OnceLock<()>,
    /// Prepared (XA) transactions, by XID.
    prepared: Mutex<HashMap<Vec<u8>, PreparedTxn>>,
    /// A test's probe between a plain commit's doom check and its
    /// proposal (SE2370; [`TxnShared::set_commit_probe`]).
    commit_probe: RwLock<Option<CommitProbe>>,
    commit_probe_on: AtomicBool,
    /// The gate a commit passes just before its commit point
    /// ([`TxnShared::set_commit_gate`], SE2631).
    commit_gate: OnceLock<CommitGate>,
    /// Lock owners of prepared XA branches' share records in units led
    /// here whose branch isn't listed here (its record's unit is led by
    /// another node), by unit and XID (SE2290).
    xa_shares: Mutex<HashMap<(u64, Vec<u8>), TxnId>>,
    /// Shares whose finishing entry is queued here and not yet applied:
    /// their records aren't read back meanwhile (SE2331).
    xa_shares_done: Mutex<std::collections::HashSet<(u64, Vec<u8>)>>,
    /// Refused `XA COMMIT` and `XA ROLLBACK` tries per XID (logged).
    xa_tries: Mutex<HashMap<Vec<u8>, u32>>,
    /// Lock owners of branches no longer listed here whose rows in units
    /// still led here are being handed to their shares' owners (SE2331).
    xa_leaving: Mutex<Vec<TxnId>>,
    /// Claim generations handed out (SE2358).
    xa_claims: AtomicU64,
    /// `XA COMMIT`s and `XA ROLLBACK`s across units under way (SE2358),
    /// and how many (read without the lock by every release of a commit
    /// across units).
    xa_finishing: Mutex<HashMap<TxnId, XaFinish>>,
    xa_finishing_n: AtomicUsize,
    /// Commits across units not yet finished.
    pub(crate) cross: cross::CrossTable,
    /// Status counters.
    pub stats: TxnStats,
}

impl std::fmt::Debug for TxnShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxnShared")
            .field("visible_ts", &Ts(self.visible_ts.load(Ordering::Relaxed)))
            .field("pending_versions", &self.overlay.len())
            .finish_non_exhaustive()
    }
}

impl Default for TxnShared {
    fn default() -> Self {
        Self::new()
    }
}

/// Most commits one combiner takes under a unit's latch (SE980).
const BATCH_MAX: usize = 256;

/// Commit batching's default (SE980): on. The gateway's
/// `engine.commit_batching` setting turns it off or on live.
pub const COMMIT_BATCHING_DEFAULT: bool = true;

/// `SPRIG_COMMIT_BATCHING=on|off`, when set: it overrides the default and
/// the setting (benchmarks, tests).
#[must_use]
pub fn commit_batching_override() -> Option<bool> {
    match std::env::var("SPRIG_COMMIT_BATCHING").ok()?.trim() {
        v if v.eq_ignore_ascii_case("on") => Some(true),
        v if v.eq_ignore_ascii_case("off") => Some(false),
        _ => None,
    }
}

fn batching_from_env() -> bool {
    commit_batching_override().unwrap_or(COMMIT_BATCHING_DEFAULT)
}

/// One unit's part of a commit as the log entry's payload, its writes
/// versioned at `cts`.
fn unit_payload<'e>(
    writes: &[(Bytes, Option<Bytes>)],
    delete: Option<&[u8]>,
    extras: impl Iterator<Item = &'e super::transaction::Extra>,
    cts: Ts,
) -> Vec<u8> {
    use super::transaction::Extra;
    let size: usize = writes
        .iter()
        .map(|(k, v)| k.len() + 24 + v.as_ref().map_or(0, Bytes::len))
        .sum();
    let mut p = Payload::with_capacity(size);
    let mut val = Vec::new();
    for (k, v) in writes {
        val.clear();
        encode_value_into(&mut val, v.as_deref());
        p.put(Cf::Data, &keys::versioned(k, cts), &val);
    }
    if let Some(key) = delete {
        p.delete(Cf::Data, key);
    }
    for n in extras {
        match n {
            Extra::Note(_, b) => p.note(b),
            Extra::Put(cf, k, v) => p.put(*cf, k, v),
            Extra::Delete(cf, k) => p.delete(*cf, k),
        }
    }
    p.into_bytes()
}

/// A unit's commits waiting for its latch (SE980).
#[derive(Default)]
struct CommitQueue {
    state: Mutex<QueueState>,
}

#[derive(Default)]
struct QueueState {
    jobs: VecDeque<Arc<CommitJob>>,
    /// A committer is combining (or about to: the role was handed over).
    active: bool,
}

/// SE2370's test seam ([`TxnShared::set_commit_probe`]): runs with the
/// committing transaction's id.
pub(crate) type CommitProbe = Arc<dyn Fn(TxnId) + Send + Sync>;

/// The gate of [`TxnShared::set_commit_gate`] (SE2631): runs with the
/// committing transaction's id just before its commit point, on the
/// committing thread; an error refuses the commit.
pub(crate) type CommitGate = Arc<dyn Fn(TxnId) -> Result<()> + Send + Sync>;

/// One queued single-unit commit, owned so the combiner can commit it.
struct CommitJob {
    writes: Vec<(Bytes, Option<Bytes>)>,
    delete: Option<Vec<u8>>,
    extras: Vec<super::transaction::Extra>,
    durability: Option<Durability>,
    /// The unit's leader epoch it is proposed under, if pinned (SE2370).
    epoch: Option<u64>,
    state: Mutex<JobState>,
    woken: Condvar,
}

enum JobState {
    Waiting,
    Combine,
    Done(Result<(Ts, Vec<DurableTicket>)>),
    Taken,
}

enum JobWake {
    Done(Result<(Ts, Vec<DurableTicket>)>),
    Combine,
}

impl CommitJob {
    fn new(
        writes: Vec<(Bytes, Option<Bytes>)>,
        delete: Option<Vec<u8>>,
        extras: Vec<super::transaction::Extra>,
        durability: Option<Durability>,
        epoch: Option<u64>,
    ) -> Self {
        Self {
            writes,
            delete,
            extras,
            durability,
            epoch,
            state: Mutex::new(JobState::Waiting),
            woken: Condvar::new(),
        }
    }

    /// Its outcome: its committer wakes with it.
    fn finish(&self, r: Result<(Ts, Vec<DurableTicket>)>) {
        *lock_or_recover(&self.state) = JobState::Done(r);
        self.woken.notify_one();
    }

    /// Its committer combines next (it is the queue's first).
    fn hand_over(&self) {
        let mut st = lock_or_recover(&self.state);
        if matches!(*st, JobState::Waiting) {
            *st = JobState::Combine;
            drop(st);
            self.woken.notify_one();
        }
    }

    /// Waits until the job is done or its committer is to combine.
    fn wait(&self) -> JobWake {
        let mut st = lock_or_recover(&self.state);
        loop {
            match std::mem::replace(&mut *st, JobState::Taken) {
                JobState::Done(r) => return JobWake::Done(r),
                JobState::Combine => {
                    *st = JobState::Waiting;
                    return JobWake::Combine;
                }
                other => *st = other,
            }
            st = self
                .woken
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

fn lock_or_recover<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl TxnShared {
    /// State with the default settings and the system clock.
    #[must_use]
    pub fn new() -> Self {
        Self::with_config(UnitConfig::default(), Arc::new(SystemClock))
    }

    /// State with `config` over `clock`.
    #[must_use]
    pub fn with_config(config: UnitConfig, clock: Arc<dyn Clock>) -> Self {
        let now_ms = clock.now_ms();
        let lock_clock = clock.clone();
        let hlc = Hlc::new(clock);
        // A millisecond ahead of the wall clock, as a second line of defence
        // behind recovery's `observe` of the store's highest commit
        // timestamp: commits made in the same millisecond before a restart
        // stay below new read views.
        hlc.observe(Ts::from_parts(now_ms + 1, 0));
        let start = hlc.now();
        Self {
            hlc,
            locks: Arc::new(LockTable::with_clock(
                LockConfig {
                    max_lock_bytes_per_txn: config.max_lock_bytes_per_txn,
                },
                lock_clock,
            )),
            overlay: Overlay::default(),
            leader_changes: AtomicU64::new(0),
            latches: RwLock::new(HashMap::new()),
            inflight: Mutex::new(Inflight::default()),
            published: Condvar::new(),
            commit_seq: AtomicU64::new(0),
            unapplied: Mutex::new(VecDeque::new()),
            visible_ts: AtomicU64::new(start.0),
            views: std::array::from_fn(|_| Mutex::new(BTreeMap::new())),
            next_txn: AtomicU64::new(1),
            open_txns: AtomicUsize::new(0),
            early_lock_release: AtomicBool::new(config.early_lock_release),
            commit_batching: AtomicBool::new(batching_from_env()),
            queues: RwLock::new(HashMap::new()),
            min_retention_ms: AtomicU64::new(config.min_retention_ms),
            max_txn_bytes: AtomicUsize::new(config.max_txn_bytes),
            pool: OnceLock::new(),
            held: Arc::default(),
            releaser: OnceLock::new(),
            recovered: OnceLock::new(),
            prepared: Mutex::new(HashMap::new()),
            commit_probe: RwLock::new(None),
            commit_probe_on: AtomicBool::new(false),
            commit_gate: OnceLock::new(),
            xa_shares: Mutex::new(HashMap::new()),
            xa_shares_done: Mutex::new(std::collections::HashSet::new()),
            xa_tries: Mutex::new(HashMap::new()),
            xa_leaving: Mutex::new(Vec::new()),
            xa_claims: AtomicU64::new(0),
            xa_finishing: Mutex::new(HashMap::new()),
            xa_finishing_n: AtomicUsize::new(0),
            cross: cross::CrossTable::default(),
            stats: TxnStats::default(),
        }
    }

    /// How many leadership changes this node counted (see
    /// `leader_changes`).
    pub(crate) fn leader_changes(&self) -> u64 {
        self.leader_changes.load(Ordering::Acquire)
    }

    /// Counts a leadership change: after the unit's new epoch is set,
    /// before its pending versions are dropped.
    pub(crate) fn count_leader_change(&self) {
        self.leader_changes.fetch_add(1, Ordering::AcqRel);
    }

    /// Turns commit batching at the units' latches on or off (SE980).
    pub fn set_commit_batching(&self, on: bool) {
        self.commit_batching.store(on, Ordering::Relaxed);
    }

    /// Whether commit batching is on (SE980).
    #[must_use]
    pub fn commit_batching(&self) -> bool {
        self.commit_batching.load(Ordering::Relaxed)
    }

    /// Charges transactions' write sets to `pool` from now on (the engine
    /// sets its transaction pool at open; the first call wins).
    pub fn set_txn_pool(&self, pool: Arc<crate::budget::Pool>) {
        let _ = self.pool.set(pool);
    }

    /// The pool write sets are charged to, if set.
    #[must_use]
    pub fn txn_pool(&self) -> Option<&Arc<crate::budget::Pool>> {
        self.pool.get()
    }

    /// Turns early lock release on or off (benchmarks compare the two).
    pub fn set_early_lock_release(&self, on: bool) {
        self.early_lock_release.store(on, Ordering::Relaxed);
    }

    /// Whether early lock release is on.
    #[must_use]
    pub fn early_lock_release(&self) -> bool {
        self.early_lock_release.load(Ordering::Relaxed)
    }

    /// Folds in a timestamp found in recovered data, so new commits are
    /// above it.
    pub fn observe(&self, ts: Ts) {
        // Under the in-flight latch, and never past a commit still in
        // flight: a read view must not open above a commit whose versions
        // aren't readable yet.
        let mut g = lock_or_recover(&self.inflight);
        self.hlc.observe(ts);
        let now = self.hlc.now();
        g.done_max = g.done_max.max(now);
        let visible = match g.open.keys().next() {
            Some(oldest) => Ts(oldest.0.saturating_sub(1)).min(now),
            None => now,
        };
        self.visible_ts.fetch_max(visible.0, Ordering::AcqRel);
        drop(g);
        self.published.notify_all();
    }

    /// The lock table.
    #[must_use]
    pub fn locks(&self) -> &Arc<LockTable> {
        &self.locks
    }

    /// Versions queued in the log and not yet applied (or not yet pruned).
    #[must_use]
    pub fn pending_versions(&self) -> usize {
        self.overlay.len()
    }

    /// About how many bytes the versions queued in the log and not yet
    /// applied hold (the pending overlay).
    #[must_use]
    pub fn pending_bytes(&self) -> usize {
        self.overlay.bytes()
    }

    /// Transactions not yet committed or rolled back.
    #[must_use]
    pub fn open_transactions(&self) -> usize {
        self.open_txns.load(Ordering::Relaxed)
    }

    /// A new timestamp from the unit's clock.
    pub fn now(&self) -> Ts {
        self.hlc.now()
    }

    /// The timestamp a read view opened now would take.
    #[must_use]
    pub fn visible_ts(&self) -> Ts {
        Ts(self.visible_ts.load(Ordering::Acquire))
    }

    /// Once per unit, before the first transaction: raises the clock and
    /// the read-view timestamp above the highest commit timestamp the
    /// commit path recovered, if it reports one (the engine already does
    /// this when it opens).
    pub(crate) fn recover_once(&self, path: &dyn CommitPath) {
        self.recovered.get_or_init(|| {
            if let Some(ts) = path.recovered_max_ts() {
                self.observe(ts);
            }
            self.load_prepared(path);
        });
    }

    /// An id for a transaction that no session opened (a prepared one read
    /// back after a restart).
    pub(crate) fn fresh_txn_id(&self) -> TxnId {
        self.next_txn.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn note_rollback(&self) {
        self.stats.rollbacks.fetch_add(1, Ordering::Relaxed);
    }

    // ----- prepared transactions ---------------------------------------------

    /// Whether a prepared transaction has `xid`.
    pub(crate) fn xa_known(&self, xid: &[u8]) -> bool {
        lock_or_recover(&self.prepared).contains_key(xid)
    }

    /// Queues `prepared`'s record with `propose` and lists it under `xid`,
    /// in one step, so two sessions can't both prepare one XID.
    pub(crate) fn xa_register(
        &self,
        xid: &[u8],
        mut prepared: PreparedTxn,
        propose: impl FnOnce() -> Result<DurableTicket>,
    ) -> Result<DurableTicket> {
        let mut list = lock_or_recover(&self.prepared);
        if list.contains_key(xid) {
            return Err(super::xa::xaer_dupid());
        }
        let ticket = propose()?;
        prepared.ticket = ticket.clone();
        list.insert(xid.to_vec(), prepared);
        Ok(ticket)
    }

    /// Takes `xid` for a prepare that is still being written (SE2290):
    /// listed and claimed, so no other session prepares or finishes it.
    ///
    /// # Errors
    /// 1440 if it is taken.
    pub(crate) fn xa_reserve(&self, xid: &[u8], mut prepared: PreparedTxn) -> Result<()> {
        let mut list = lock_or_recover(&self.prepared);
        if list.contains_key(xid) {
            return Err(super::xa::xaer_dupid());
        }
        prepared.finishing = true;
        list.insert(xid.to_vec(), prepared);
        Ok(())
    }

    /// Ends [`TxnShared::xa_reserve`]: prepared (its ticket), or not
    /// (the XID is free again).
    pub(crate) fn xa_reserved(
        &self,
        xid: &[u8],
        done: Result<DurableTicket>,
    ) -> Result<DurableTicket> {
        let mut list = lock_or_recover(&self.prepared);
        match done {
            Ok(t) => {
                if let Some(p) = list.get_mut(xid) {
                    p.ticket = t.clone();
                    p.finishing = false;
                }
                Ok(t)
            }
            Err(e) => {
                list.remove(xid);
                Err(e)
            }
        }
    }

    /// Claims `xid`'s prepared transaction for one session to finish.
    /// `None`: no such transaction, or another session is finishing it. It
    /// stays listed until [`TxnShared::xa_finished`].
    pub(crate) fn xa_claim(&self, xid: &[u8]) -> Option<PreparedTxn> {
        let mut list = lock_or_recover(&self.prepared);
        let p = list.get_mut(xid).filter(|p| !p.finishing)?;
        p.finishing = true;
        p.claim = self.xa_claims.fetch_add(1, Ordering::Relaxed) + 1;
        Some(p.clone())
    }

    /// SE2358: notes that `p`'s claim (`XA COMMIT`, or `XA ROLLBACK` when
    /// `rollback`) is about to run a commit across units under `p.id`, so
    /// a resolver that finishes that commit later can end the claim.
    pub(crate) fn xa_finishing(&self, xid: &[u8], p: &PreparedTxn, rollback: bool) {
        let mut m = lock_or_recover(&self.xa_finishing);
        let fresh = m
            .insert(
                p.id,
                XaFinish {
                    xid: xid.to_vec(),
                    claim: p.claim,
                    rollback,
                    left: false,
                    outcome: None,
                },
            )
            .is_none();
        if fresh {
            self.xa_finishing_n.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// SE2358: ends the claim of `p` (by `XA COMMIT`, or `XA ROLLBACK`
    /// when `rollback`) after its commit across units returned (`ok`).
    /// Committed: the branch leaves the list. Refused: it stays prepared
    /// and can be claimed again, unless the commit across units still
    /// holds the branch's locks (its coordinator stopped part way): then
    /// the resolver that finishes it ends the claim with its outcome.
    /// Before, such a claim lasted until a restart: every retry of the
    /// branch's `XA COMMIT` or `XA ROLLBACK` got 1397, also once the
    /// resolver had aborted the commit, and a committed branch stayed
    /// listed by `XA RECOVER`.
    pub(crate) fn xa_end_claim(&self, xid: &[u8], p: &PreparedTxn, rollback: bool, ok: bool) {
        let holds = !ok && self.cross_holds_locks(p.id);
        let outcome = {
            let mut m = lock_or_recover(&self.xa_finishing);
            match m.get_mut(&p.id) {
                // The resolver ends it (its release comes after this check
                // took the table of commits across units, so it finds
                // `left` set: it records its outcome under this lock).
                Some(f) if holds && f.outcome.is_none() => {
                    f.left = true;
                    return;
                }
                Some(_) => {
                    let f = m.remove(&p.id);
                    self.xa_finishing_n.fetch_sub(1, Ordering::AcqRel);
                    f.and_then(|f| f.outcome)
                }
                None => None,
            }
        };
        if ok {
            self.xa_finished(xid, true);
        } else {
            self.finish_claim(xid, p.claim, outcome == Some(true), rollback);
        }
    }

    /// SE2358: a commit across units of `txn` (and `also`) released its
    /// locks with `outcome` (`true`: committed; `None`: not known here).
    /// A branch's `XA COMMIT` or `XA ROLLBACK` that returned before it ends
    /// its claim now; one still running learns the outcome. Called under
    /// the table of commits across units.
    pub(super) fn note_cross_released(&self, txn: TxnId, also: &[TxnId], outcome: Option<bool>) {
        if self.xa_finishing_n.load(Ordering::Acquire) == 0 {
            return;
        }
        let Some(committed) = outcome else { return };
        let mut ended = Vec::new();
        {
            let mut m = lock_or_recover(&self.xa_finishing);
            for t in std::iter::once(txn).chain(also.iter().copied()) {
                let Some(f) = m.get_mut(&t) else { continue };
                if f.left {
                    if let Some(f) = m.remove(&t) {
                        self.xa_finishing_n.fetch_sub(1, Ordering::AcqRel);
                        ended.push(f);
                    }
                } else {
                    f.outcome = Some(committed);
                }
            }
        }
        for f in ended {
            tracing::info!(
                xid = %super::xa::xid_text(&f.xid),
                committed,
                rollback = f.rollback,
                "XA: a commit across units its XA COMMIT or XA ROLLBACK left part way is finished; the claim ends"
            );
            self.finish_claim(&f.xid, f.claim, committed, f.rollback);
        }
    }

    /// Ends claim `claim` of `xid`, if it is still the branch's: committed
    /// (the branch leaves the list; a rollback's share owners go too), or
    /// not (it stays prepared, claimable again).
    fn finish_claim(&self, xid: &[u8], claim: u64, committed: bool, late_rollback: bool) {
        let mine = {
            let mut list = lock_or_recover(&self.prepared);
            let mine = list
                .get(xid)
                .is_some_and(|p| p.finishing && p.claim == claim);
            if mine {
                if committed {
                    list.remove(xid);
                } else if let Some(p) = list.get_mut(xid) {
                    p.finishing = false;
                }
            }
            mine
        };
        if mine && committed && late_rollback {
            self.release_xa_shares(xid);
            self.note_rollback();
        }
    }

    /// Whether `t` is the lock owner of a prepared XA branch listed here.
    pub(crate) fn xa_listed_owner(&self, t: TxnId) -> bool {
        lock_or_recover(&self.prepared).values().any(|p| p.id == t)
    }

    /// Whether `xid` is listed here and claimed by an `XA COMMIT` or `XA
    /// ROLLBACK` under way.
    pub(crate) fn xa_claimed(&self, xid: &[u8]) -> bool {
        lock_or_recover(&self.prepared)
            .get(xid)
            .is_some_and(|p| p.finishing)
    }

    /// The error a transaction doomed by a leadership change or by the
    /// deadlock detector across nodes gets (as `Txn::check_doomed`).
    pub(super) fn doom_error(&self, txn: TxnId) -> Result<()> {
        match self.locks.doom_of(txn) {
            None => Ok(()),
            Some(crate::locks::Doom::LeaderChange) => Err(super::errors::leader_lost()),
            Some(crate::locks::Doom::Deadlock) => Err(super::errors::deadlock()),
        }
    }

    /// A test seam (SE2370): `probe` runs between a plain commit's doom
    /// check and its proposal, on the committing thread, with the
    /// transaction's id. `None` removes it.
    #[doc(hidden)]
    pub fn set_commit_probe(&self, probe: Option<Arc<dyn Fn(TxnId) + Send + Sync>>) {
        let on = probe.is_some();
        *self
            .commit_probe
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = probe;
        self.commit_probe_on.store(on, Ordering::Release);
    }

    /// Installs `gate`, which every commit passes on its committing thread
    /// just before its commit point (SE2631: the gateway refuses a commit
    /// under a table definition a schema change has gone past, and learns
    /// which commits are past their point). It runs before the local
    /// commit's timestamp is taken, under the anchor's latch before a
    /// commit across units takes its commit point (after the prepares, so
    /// a refusal aborts them through the coordinator's abort), and before
    /// a commit decided on another node (one unit led there, or the whole
    /// transaction coordinated there) is sent. Once per engine: `false`
    /// when one is installed already. Without one, a commit pays one
    /// atomic load.
    pub fn set_commit_gate(&self, gate: Arc<dyn Fn(TxnId) -> Result<()> + Send + Sync>) -> bool {
        self.commit_gate.set(gate).is_ok()
    }

    /// The gate of [`TxnShared::set_commit_gate`], when installed.
    #[inline]
    pub(super) fn pass_commit_gate(&self, txn: TxnId) -> Result<()> {
        match self.commit_gate.get() {
            None => Ok(()),
            Some(g) => g(txn),
        }
    }

    fn run_commit_probe(&self, txn: TxnId) {
        if !self.commit_probe_on.load(Ordering::Acquire) {
            return;
        }
        let probe = self
            .commit_probe
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(p) = probe {
            p(txn);
        }
    }

    /// Ends a claim: the transaction is finished (`done`) and leaves the
    /// list, or the log refused and it stays prepared.
    pub(crate) fn xa_finished(&self, xid: &[u8], done: bool) {
        let mut list = lock_or_recover(&self.prepared);
        if done {
            list.remove(xid);
        } else if let Some(p) = list.get_mut(xid) {
            p.finishing = false;
        }
    }

    /// Forgets the prepared transactions recorded in `unit` and releases
    /// their locks (not one a session is finishing right now): the unit's
    /// leadership moved, and its store holds their records.
    ///
    /// Returns the other units of those branches (their share records)
    /// and the lock owners to release: the units still led here must hold
    /// their shares' locks again first, under the shares' own owners, and
    /// only then may the old owners go (SE2331: released first, a writer
    /// waiting for a share's row was granted it in between).
    pub(crate) fn forget_xa_of(&self, unit: u64) -> (Vec<u64>, Vec<TxnId>) {
        let gone: Vec<PreparedTxn> = {
            let mut p = lock_or_recover(&self.prepared);
            let xids: Vec<Vec<u8>> = p
                .iter()
                .filter(|(_, t)| t.home == unit && !t.finishing)
                .map(|(x, _)| x.clone())
                .collect();
            xids.into_iter().filter_map(|x| p.remove(&x)).collect()
        };
        let mut units = Vec::new();
        let mut ids = Vec::new();
        for t in gone {
            ids.push(t.id);
            units.extend(t.shares);
        }
        units.sort_unstable();
        units.dedup();
        lock_or_recover(&self.xa_leaving).extend(&ids);
        (units, ids)
    }

    /// Ends [`TxnShared::forget_xa_of`]'s hand-over: the branches' old lock
    /// owners go.
    pub(crate) fn release_xa_owners(&self, ids: &[TxnId]) {
        for id in ids {
            self.locks.release_all(*id);
        }
        lock_or_recover(&self.xa_leaving).retain(|t| !ids.contains(t));
    }

    /// Whether `t` is one of this node's own owners of rows prepared
    /// transactions hold: a listed branch's, a share's, one being handed
    /// over, or a commit across units' (SE2331).
    ///
    /// One lock at a time (SE2355): in one `||` expression each guard
    /// would live to its end, so this held `prepared` while it took the
    /// table of commits across units, which the resolvers hold while they
    /// take `prepared`.
    fn bookkeeping_owner(&self, t: TxnId) -> bool {
        if self.xa_listed_owner(t) {
            return true;
        }
        let share = lock_or_recover(&self.xa_shares).values().any(|x| *x == t);
        if share {
            return true;
        }
        let leaving = lock_or_recover(&self.xa_leaving).contains(&t);
        leaving || self.cross_owner(t)
    }

    /// [`crate::locks::LockTable::restore_exclusive`] for an owner of rows
    /// a prepared transaction holds: other holders it met that aren't
    /// doomed go into `met`, for [`TxnShared::check_restored`] once no
    /// latch of this table's is held.
    pub(crate) fn restore_row(
        &self,
        id: TxnId,
        weight: &Arc<std::sync::atomic::AtomicUsize>,
        key: &Bytes,
        met: &mut Vec<(TxnId, Bytes)>,
    ) {
        for t in self.locks.restore_exclusive(id, weight, key) {
            met.push((t, key.clone()));
        }
    }

    /// SE2331's guard: a row restored to a prepared transaction's owner
    /// must not be held exclusively by anything but this node's own
    /// bookkeeping owners (or a doomed transaction). Any other holder is a
    /// writer that got the row while the prepared transaction should have
    /// held it: its write and the prepared one can't both stand. Logged
    /// as an error (the live harness fails a run on it), and a debug
    /// build stops.
    pub(crate) fn check_restored(&self, what: &str, met: Vec<(TxnId, Bytes)>) {
        for (t, key) in met {
            if self.bookkeeping_owner(t) {
                continue;
            }
            self.stats.restore_conflicts.fetch_add(1, Ordering::Relaxed);
            RESTORE_CONFLICTS_ALL.fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                holder = t,
                key = ?key,
                what,
                "a prepared transaction's row was held by another transaction when its lock was restored; a write may be lost (SE2331)"
            );
            debug_assert!(
                false,
                "{what}: a prepared transaction's row {key:?} was held by transaction {t}"
            );
        }
    }

    /// The lock owner of `xid`'s share in `unit`: always one of its own
    /// (SE2290), also when the branch is listed here (SE2371). Under the
    /// branch's own owner, a step-down of the branch's record unit
    /// released the share's rows in a unit still led here whenever the
    /// share record wasn't in the store yet (its commit across units not
    /// finished), so it couldn't be read back; a writer took a row the
    /// branch then committed over.
    pub(crate) fn xa_share_owner(&self, unit: u64, xid: &[u8]) -> TxnId {
        *lock_or_recover(&self.xa_shares)
            .entry((unit, xid.to_vec()))
            .or_insert_with(|| self.fresh_txn_id())
    }

    /// Releases the share locks held here for prepared branches in `unit`:
    /// its leadership moved (its next leader reads them back).
    pub(crate) fn forget_xa_shares_of(&self, unit: u64) {
        lock_or_recover(&self.xa_shares_done).retain(|(u, _)| *u != unit);
        let gone: Vec<TxnId> = {
            let mut m = lock_or_recover(&self.xa_shares);
            let keys: Vec<(u64, Vec<u8>)> = m.keys().filter(|(u, _)| *u == unit).cloned().collect();
            keys.into_iter().filter_map(|k| m.remove(&k)).collect()
        };
        for id in gone {
            self.locks.release_all(id);
        }
    }

    /// Releases the share lock owner held here for `xid` in `unit` once
    /// `ticket` (the entry that applies or drops that share, queued under
    /// this leadership) is durable, which on a replicated log means applied
    /// here (SE2331: never only once it is queued). Until then the share
    /// isn't read back from its record again.
    pub(crate) fn release_xa_share_at(&self, unit: u64, xid: &[u8], ticket: &DurableTicket) {
        let k = (unit, xid.to_vec());
        let gone = lock_or_recover(&self.xa_shares).remove(&k);
        {
            let mut done = lock_or_recover(&self.xa_shares_done);
            if done.len() > 10_000 {
                done.clear();
            }
            done.insert(k);
        }
        if let Some(id) = gone {
            self.hold_until_durable(ticket.clone(), id);
        }
    }

    /// Whether `xid`'s share in `unit` is being finished here (see
    /// [`TxnShared::release_xa_share_at`]); `put`: a share record of it is
    /// being written (a new branch under the XID), which ends that.
    pub(crate) fn xa_share_done(&self, unit: u64, xid: &[u8], put: bool) -> bool {
        let mut done = lock_or_recover(&self.xa_shares_done);
        let k = (unit, xid.to_vec());
        if put {
            done.remove(&k);
            false
        } else {
            done.contains(&k)
        }
    }

    /// Releases the share locks held here for `xid`: it was committed or
    /// rolled back.
    pub(crate) fn release_xa_shares(&self, xid: &[u8]) {
        let gone: Vec<TxnId> = {
            let mut m = lock_or_recover(&self.xa_shares);
            let keys: Vec<(u64, Vec<u8>)> = m.keys().filter(|(_, x)| x == xid).cloned().collect();
            keys.into_iter().filter_map(|k| m.remove(&k)).collect()
        };
        for id in gone {
            self.locks.release_all(id);
        }
        lock_or_recover(&self.xa_tries).remove(xid);
    }

    /// Forgets the refused tries of `xid` (it was finished).
    pub(crate) fn xa_forget_tries(&self, xid: &[u8]) {
        lock_or_recover(&self.xa_tries).remove(xid);
    }

    /// Counts a refused `XA COMMIT` or `XA ROLLBACK` of `xid`: its try
    /// number.
    pub(crate) fn xa_refused_try(&self, xid: &[u8]) -> u32 {
        let mut m = lock_or_recover(&self.xa_tries);
        if m.len() > 10_000 {
            m.clear();
        }
        let n = m.entry(xid.to_vec()).or_default();
        *n += 1;
        *n
    }

    /// Lists a prepared transaction read back after a restart.
    pub(crate) fn xa_restore(&self, xid: &[u8], prepared: PreparedTxn) {
        lock_or_recover(&self.prepared).insert(xid.to_vec(), prepared);
    }

    /// Each prepared transaction's XID and lock owner, and whether it
    /// wrote a key `pick` accepts.
    pub(crate) fn xa_wrote(&self, pick: &dyn Fn(&[u8]) -> bool) -> Vec<(Vec<u8>, TxnId, bool)> {
        let mut out: Vec<(Vec<u8>, TxnId, bool)> = lock_or_recover(&self.prepared)
            .iter()
            .map(|(x, p)| (x.clone(), p.id, p.writes.iter().any(|(k, _)| pick(k))))
            .collect();
        // By XID: the branch a cutover names doesn't depend on the map's
        // order (the simulations compare reruns' traces).
        out.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// The XIDs of the prepared transactions, sorted.
    pub(crate) fn xa_list(&self) -> Vec<Vec<u8>> {
        let mut xids: Vec<Vec<u8>> = lock_or_recover(&self.prepared).keys().cloned().collect();
        xids.sort_unstable();
        xids
    }

    /// The XIDs listed here whose record is in a unit of `tenant`, sorted
    /// (`XA RECOVER` of one tenant, SE2332).
    pub(crate) fn xa_list_of(&self, tenant: u64) -> Vec<Vec<u8>> {
        let mut xids: Vec<Vec<u8>> = lock_or_recover(&self.prepared)
            .iter()
            .filter(|(_, p)| crate::shards::unit_tenant(crate::log::UnitId(p.home)) == tenant)
            .map(|(x, _)| x.clone())
            .collect();
        xids.sort_unstable();
        xids
    }

    /// Prepared transactions waiting to be finished.
    #[must_use]
    pub fn prepared_transactions(&self) -> usize {
        lock_or_recover(&self.prepared).len()
    }

    pub(crate) fn next_txn_id(&self) -> TxnId {
        self.open_txns.fetch_add(1, Ordering::Relaxed);
        self.next_txn.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn txn_closed(&self) {
        self.open_txns.fetch_sub(1, Ordering::Relaxed);
    }

    // ----- read views -------------------------------------------------------

    pub(crate) fn open_view(&self, txn: TxnId) -> Ts {
        let mut shard = lock_or_recover(&self.views[shard_of(txn)]);
        // Read under the shard latch: the watermark reads `visible_ts`
        // before the shards, so it can never pass a view being opened.
        let rts = Ts(self.visible_ts.load(Ordering::Acquire));
        *shard.entry(rts).or_insert(0) += 1;
        rts
    }

    /// Opens a read view at `rts` (a replica's view of a unit it doesn't
    /// lead: see `Engine::follower_read`).
    pub(crate) fn open_view_at(&self, txn: TxnId, rts: Ts) -> Ts {
        let mut shard = lock_or_recover(&self.views[shard_of(txn)]);
        *shard.entry(rts).or_insert(0) += 1;
        rts
    }

    pub(crate) fn close_view(&self, txn: TxnId, rts: Ts) {
        let mut shard = lock_or_recover(&self.views[shard_of(txn)]);
        if let Some(n) = shard.get_mut(&rts) {
            *n -= 1;
            if *n == 0 {
                shard.remove(&rts);
            }
        }
    }

    /// Keeps every version a reader at `at` needs, like an open read view
    /// at `at`, until [`TxnShared::release_versions`] with the same `at`
    /// (holds count). The change log's consumers hold their position so
    /// they can read before-images. A hold below the GC watermark already
    /// reached keeps nothing that compaction has dropped.
    pub fn hold_versions(&self, at: Ts) {
        let mut shard = lock_or_recover(&self.views[0]);
        *shard.entry(at).or_insert(0) += 1;
    }

    /// Releases one [`TxnShared::hold_versions`] at `at`.
    pub fn release_versions(&self, at: Ts) {
        self.close_view(0, at);
    }

    /// The timestamp at or below which only the newest version of each key
    /// is still needed: the oldest open read view, the last queued commit,
    /// and `now_ms - min_retention_ms`, whichever is oldest.
    #[must_use]
    pub fn gc_watermark(&self, now_ms: u64) -> Ts {
        let mut wm = Ts(self.visible_ts.load(Ordering::Acquire));
        for s in &self.views {
            if let Some((&oldest, _)) = lock_or_recover(s).iter().next() {
                wm = wm.min(oldest);
            }
        }
        let retention = self.min_retention_ms.load(Ordering::Relaxed);
        wm.min(Ts::from_parts(now_ms.saturating_sub(retention), 0))
    }

    // ----- commit -------------------------------------------------------------

    /// Queues one transaction's writes: takes `cts`, proposes the versions to
    /// the log, publishes them in the overlay, then releases the locks
    /// (early lock release) or hands them to the releaser (released at
    /// durability). `also_delete` is a reserved key the same entry removes
    /// (a prepared transaction's record); `notes` go in the same commit
    /// (an XA branch's share records, SE2290).
    pub(crate) fn commit_writes_noted(
        &self,
        path: &dyn CommitPath,
        txn: TxnId,
        writes: Vec<(Bytes, Option<Bytes>)>,
        durability: Option<Durability>,
        also_delete: Option<&[u8]>,
        notes: &[super::transaction::Extra],
    ) -> Result<(Ts, DurableTicket)> {
        let done = self.commit_full(
            path,
            txn,
            writes,
            durability,
            also_delete,
            notes,
            &DurableTicket::Ready,
            &Remotes::new(),
            false,
        )?;
        Ok((done.cts, done.ticket.max(done.later)))
    }

    /// A commit whose units are all led by other nodes, on a node leading
    /// none of the tenant's units (SE1628): the leader of the unit with
    /// most writes (ties: the lowest unit) commits the whole transaction
    /// as its coordinator, through that unit's proxy, preparing the others
    /// on theirs. This node observes the commit timestamp, so the
    /// session's next read view sees the commit.
    fn commit_elsewhere(
        &self,
        txn: TxnId,
        parts: BTreeMap<u64, UnitPart<'_>>,
        far: &Remotes,
        durability: Option<Durability>,
    ) -> Result<Committed> {
        let units: Vec<u64> = parts.keys().copied().collect();
        let mut best: Option<(usize, u64)> = None;
        for (u, p) in &parts {
            if best.is_none_or(|(n, _)| p.writes.len() > n) {
                best = Some((p.writes.len(), *u));
            }
        }
        let Some((_, anchor)) = best else {
            return Err(sprig_common::SprigError::internal("commit: no part"));
        };
        let mut writes = Vec::new();
        let mut others = Vec::new();
        for (u, p) in parts {
            if u == anchor {
                writes = p.writes;
                continue;
            }
            let Some((_, at)) = far.get(&u) else {
                return Err(sprig_common::SprigError::internal("commit: no participant"));
            };
            others.push(crate::txn::participant::OtherShare {
                part: at.clone(),
                writes: p.writes,
            });
        }
        let Some((h, at)) = far.get(&anchor) else {
            return Err(sprig_common::SprigError::internal("commit: no participant"));
        };
        let req = crate::txn::participant::PrepareReq {
            anchor: 0,
            txid: 0,
            units,
            writes,
            one_phase: true,
            durability,
        };
        // Decided there once sent (SE2631).
        self.pass_commit_gate(txn)?;
        let cts = h.commit(at, &req, &others).map_err(|e| e.error)?;
        self.observe(cts);
        // The commit is durable on the units' leaders: the locks this
        // node's table holds for the transaction (rows of units led here
        // that it locked but didn't write, such as a foreign key's parent)
        // go now, as a local commit's do (SE2035).
        self.locks.release_all(txn);
        crate::reads::note_commit(cts.0);
        self.stats.commits.fetch_add(1, Ordering::Relaxed);
        Ok(Committed {
            cts,
            ticket: DurableTicket::Ready,
            later: DurableTicket::Ready,
        })
    }

    /// Commits a transaction's writes and notes.
    ///
    /// Each write goes to the unit its key belongs to, notes to the unit
    /// that carries them. Writes to one unit are one log entry. Writes to
    /// several commit through the protocol across units (module `cross`), all at
    /// one commit timestamp. `dep` is what the transaction read while it
    /// was pending: on a log whose units become durable independently, it
    /// must be durable before the commit is written to another unit.
    /// `plain`: a session's `COMMIT`, whose locks a leadership change may
    /// have doomed (SE2370); not an XA branch's or a bookkeeping commit.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    pub(crate) fn commit_full(
        &self,
        path: &dyn CommitPath,
        txn: TxnId,
        writes: Vec<(Bytes, Option<Bytes>)>,
        durability: Option<Durability>,
        also_delete: Option<&[u8]>,
        notes: &[super::transaction::Extra],
        dep: &DurableTicket,
        remote: &Remotes,
        plain: bool,
    ) -> Result<Committed> {
        use super::transaction::Extra;
        self.drive_cross(path);
        path.wait_split_fences(&mut writes.iter().map(|(k, _)| k.as_ref()));
        let notes_unit = path.notes_unit();
        let mut parts: BTreeMap<u64, UnitPart<'_>> = BTreeMap::new();
        for (k, v) in writes {
            parts
                .entry(path.unit_of(&k))
                .or_default()
                .writes
                .push((k, v));
        }
        if let Some(key) = also_delete {
            parts.entry(path.unit_of(key)).or_default().delete = Some(key);
        }
        for n in notes {
            let u = match n {
                Extra::Note(None, _) => notes_unit,
                Extra::Note(Some(t), _) => path.unit_of(&t.to_be_bytes()),
                Extra::Put(_, k, _) | Extra::Delete(_, k) => path.unit_of(k),
            };
            parts.entry(u).or_default().extras.push(n);
        }
        if parts.is_empty() {
            parts.entry(notes_unit).or_default();
        }
        // S2: a unit it only locked rows of through a participant elsewhere
        // joins as an empty share while that unit is a building source:
        // the participant's prepare record then holds that node's cutover
        // back until the commit is resolved, as it holds a written share's
        // (SE2196). Its locks don't keep writers in the rows' new shards
        // out, so without it the cutover could land between this commit's
        // check of its maps and its timestamp, and a writer of a locked row
        // in its new shard commit below it (SE2190's case 3 across nodes).
        if !parts.is_empty() {
            for u in remote.keys() {
                if !parts.contains_key(u) && path.split_building(*u) {
                    parts.entry(*u).or_default();
                }
            }
        }
        // S2: units served by a participant on their leader elsewhere.
        let far: Remotes = remote
            .iter()
            .filter(|(u, _)| parts.contains_key(u))
            .map(|(u, x)| (*u, x.clone()))
            .collect();
        if !far.is_empty() {
            // Notes and plain writes go only with a unit led here; a delete
            // of a reserved key (XA) likewise. Those fall back to moving
            // the unit's leadership (SE142).
            if let Some((u, _)) = parts
                .iter()
                .find(|(u, p)| far.contains_key(u) && (!p.extras.is_empty() || p.delete.is_some()))
            {
                // With sessions on any node (SE1628) the tenant's own unit
                // keeps its leader: sessions on every node pulling it here
                // would move it back and forth.
                if path.sessions_anywhere()
                    && crate::shards::shard_of_unit(crate::log::UnitId(*u)).is_none()
                {
                    return Err(sprig_common::SprigError::new(
                        sprig_common::SprigCode::ShardMoved,
                        format!(
                            "unit {u} is led by another node and the commit carries notes for it, which a transaction coordinated here can't send there; retry"
                        ),
                    ));
                }
                path.request_lead(*u);
                return Err(sprig_common::SprigError::new(
                    sprig_common::SprigCode::ShardMoved,
                    format!(
                        "unit {u} is led by another node and the commit carries notes for it; its leadership is moving here; retry"
                    ),
                ));
            }
            if parts.len() == 1 {
                // One unit, led elsewhere: its leader commits it alone.
                let Some((u, part)) = parts.into_iter().next() else {
                    return Err(sprig_common::SprigError::internal("commit: no part"));
                };
                let Some((h, at)) = far.get(&u) else {
                    return Err(sprig_common::SprigError::internal("commit: no participant"));
                };
                let req = crate::txn::participant::PrepareReq {
                    anchor: 0,
                    txid: 0,
                    units: vec![u],
                    writes: part.writes,
                    one_phase: true,
                    durability,
                };
                // Committed there on receipt (SE2631).
                self.pass_commit_gate(txn)?;
                let cts = h.prepare(at, &req).map_err(|e| e.error)?;
                // The session's next read view sees it.
                self.observe(cts);
                // Durable there: this node's own locks of the transaction
                // go too (SE2035).
                self.locks.release_all(txn);
                crate::reads::note_commit(cts.0);
                self.stats.commits.fetch_add(1, Ordering::Relaxed);
                return Ok(Committed {
                    cts,
                    ticket: DurableTicket::Ready,
                    later: DurableTicket::Ready,
                });
            }
            // The commit point is an entry of a unit led here: when every
            // written unit is led elsewhere, the tenant's own unit anchors
            // (an empty share) if this node leads it.
            if parts.keys().all(|u| far.contains_key(u)) {
                let first = *parts.keys().next().unwrap_or(&0);
                let tenant = crate::shards::unit_tenant(crate::log::UnitId(first));
                let home = crate::Engine::unit_of_tenant(tenant).0;
                if path.leader_epoch_of(home) == 0
                    || far.contains_key(&home)
                    || path.unit_participant(home).is_some()
                {
                    // This node leads none of the tenant's units (a session
                    // on any node, SE1628): the leader of the unit with most
                    // writes coordinates the commit from there.
                    return self.commit_elsewhere(txn, parts, &far, durability);
                }
                parts.entry(home).or_default();
            }
        }
        if parts.len() > 1 {
            let first = (!notes.is_empty()).then_some(notes_unit);
            let shares: BTreeMap<u64, Share> = parts
                .into_iter()
                .map(|(u, p)| {
                    (
                        u,
                        Share {
                            writes: p.writes,
                            extras: p.extras.into_iter().cloned().collect(),
                            delete: p.delete.map(<[u8]>::to_vec),
                            locks: Vec::new(),
                        },
                    )
                })
                .collect();
            let done =
                self.commit_across(path, txn, shares, durability, first, dep, &far, plain)?;
            self.wait_visible(done.cts);
            crate::reads::note_commit(done.cts.0);
            let n = self.stats.commits.fetch_add(1, Ordering::Relaxed) + 1;
            self.prune(path);
            if n.is_multiple_of(WATERMARK_EVERY) {
                path.set_gc_watermark(self.gc_watermark(self.hlc.physical_ms()));
            }
            return Ok(done);
        }
        // SE1600: a write into one shard whose leadership is elsewhere (shard
        // leaders spread) on the node leading its tenant's own unit (where
        // the tenant's sessions run) asks for the shard's leadership, as
        // SE142 does for a commit across units: the proposal below fails as
        // retryable meanwhile, and the retry commits here.
        if let Some(&u) = parts.keys().next() {
            ask_lead_of_shard(path, u);
        }
        // A read of another unit's pending version must be durable first,
        // unless the log makes entries durable in order across units.
        if let Some(&u) = parts.keys().next()
            && waits_beyond(dep, u)
            && !self.ordered(path)
        {
            path.settle(dep)?;
        }
        // SE2370: a plain commit goes in under the epoch its unit had when
        // its doom was checked. `lead_at` dooms the unit's lock holders
        // before it sets the new epoch, so an epoch read before the check
        // is either the one after a doom the check sees, or one that has
        // passed when the proposal is refused. Before, the check came
        // first and the proposal read the epoch late: a take in between
        // let a transaction that locked and read under the old leadership
        // commit under the new one.
        let pinned = match parts.keys().next() {
            Some(&u) if plain && path.unit_has_leader(u) => {
                let epoch = path.leader_epoch_of(u);
                self.doom_error(txn)?;
                self.run_commit_probe(txn);
                Some((u, epoch))
            }
            _ => None,
        };
        // Just before the timestamp is taken (SE2631).
        self.pass_commit_gate(txn)?;
        let (cts, tickets) = if self.commit_batching() && parts.len() == 1 {
            let Some((u, part)) = parts.into_iter().next() else {
                return Err(sprig_common::SprigError::internal("commit: no part"));
            };
            let job = Arc::new(CommitJob::new(
                part.writes,
                part.delete.map(<[u8]>::to_vec),
                part.extras.into_iter().cloned().collect(),
                durability,
                pinned.map(|(_, e)| e),
            ));
            let (cts, tickets) = self.commit_batched(path, u, &job)?;
            parts = BTreeMap::new();
            parts.insert(u, UnitPart::default());
            (cts, tickets)
        } else {
            let latches: Vec<Arc<Mutex<()>>> = parts.keys().map(|u| self.latch(*u)).collect();
            let _held: Vec<MutexGuard<'_, ()>> =
                latches.iter().map(|l| lock_or_recover(l)).collect();
            let cts = self.take_commit_ts();
            let payloads: Vec<(u64, Vec<u8>)> = parts
                .iter()
                .map(|(u, part)| {
                    (
                        *u,
                        unit_payload(&part.writes, part.delete, part.extras.iter().copied(), cts),
                    )
                })
                .collect();
            let proposed = match pinned {
                Some((u, e)) if payloads.len() == 1 => {
                    let p = payloads.into_iter().next().map(|(_, p)| p);
                    path.propose_led(u, e, p.unwrap_or_default(), durability)
                        .map(|t| vec![t])
                }
                _ => path.propose_many(payloads, durability),
            };
            let tickets = match proposed {
                Ok(t) => t,
                Err(e) => {
                    self.publish_commit_ts(cts);
                    return Err(e);
                }
            };
            for (part, ticket) in parts.values().zip(&tickets) {
                self.note_pending(cts, ticket, &part.writes);
            }
            self.commit_seq.fetch_add(1, Ordering::AcqRel);
            self.publish_commit_ts(cts);
            (cts, tickets)
        };
        // The unit carrying the notes comes first: its entry is the one
        // observers report outcomes under.
        let mut ordered: Vec<DurableTicket> = Vec::with_capacity(tickets.len());
        let mut rest = Vec::with_capacity(tickets.len());
        for (u, t) in parts.keys().zip(tickets) {
            if *u == notes_unit && !notes.is_empty() {
                ordered.push(t);
            } else {
                rest.push(t);
            }
        }
        ordered.extend(rest);
        let ticket = DurableTicket::all(ordered);
        // The session's next read view must see this commit.
        self.wait_visible(cts);
        if self.early_lock_release() {
            self.locks.release_all(txn);
        } else {
            self.hold_until_durable(ticket.clone(), txn);
        }
        let n = self.stats.commits.fetch_add(1, Ordering::Relaxed) + 1;
        self.prune(path);
        if n.is_multiple_of(WATERMARK_EVERY) {
            path.set_gc_watermark(self.gc_watermark(self.hlc.physical_ms()));
        }
        crate::reads::note_commit(cts.0);
        Ok(Committed {
            cts,
            ticket,
            later: DurableTicket::Ready,
        })
    }

    /// A commit's versions go into the overlay and its keys into the list
    /// of commits the store hasn't applied yet (under the unit's latch).
    fn note_pending(&self, cts: Ts, ticket: &DurableTicket, writes: &[(Bytes, Option<Bytes>)]) {
        if writes.is_empty() {
            return;
        }
        self.overlay
            .insert(cts, ticket, writes.iter().map(|(k, v)| (k, v)));
        lock_or_recover(&self.unapplied).push_back((
            ticket.unit_key().unwrap_or(u64::MAX),
            ticket.index(),
            writes.iter().map(|(k, _)| k.clone()).collect(),
        ));
    }

    /// `unit`'s queue of commits waiting for its latch.
    fn queue(&self, unit: u64) -> Arc<CommitQueue> {
        if let Some(q) = self
            .queues
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&unit)
        {
            return Arc::clone(q);
        }
        let mut w = self
            .queues
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(w.entry(unit).or_default())
    }

    /// A single-unit commit through the unit's commit queue (SE980): the
    /// committer that finds no one combining takes the latch once for
    /// every commit queued so far (its own first if it came first) and
    /// commits each in queue order, exactly as one latch hold per commit
    /// would (a timestamp, then its log entry, then the overlay and
    /// publication). Each committer is woken once, with its own outcome;
    /// a combiner hands the role to the queue's next waiter instead of
    /// waking everyone. A lone committer combines at once.
    fn commit_batched(
        &self,
        path: &dyn CommitPath,
        unit: u64,
        job: &Arc<CommitJob>,
    ) -> Result<(Ts, Vec<DurableTicket>)> {
        let q = self.queue(unit);
        let mut combine = {
            let mut g = lock_or_recover(&q.state);
            g.jobs.push_back(Arc::clone(job));
            !std::mem::replace(&mut g.active, true)
        };
        loop {
            if combine {
                let batch: Vec<Arc<CommitJob>> = {
                    let mut g = lock_or_recover(&q.state);
                    let n = g.jobs.len().min(BATCH_MAX);
                    g.jobs.drain(..n).collect()
                };
                {
                    let latch = self.latch(unit);
                    let _held = lock_or_recover(&latch);
                    for j in &batch {
                        let r = self.commit_one_locked(path, unit, j);
                        j.finish(r);
                    }
                }
                let next = {
                    let mut g = lock_or_recover(&q.state);
                    let next = g.jobs.front().cloned();
                    if next.is_none() {
                        g.active = false;
                    }
                    next
                };
                if let Some(n) = next {
                    n.hand_over();
                }
            }
            match job.wait() {
                JobWake::Done(r) => return r,
                JobWake::Combine => combine = true,
            }
        }
    }

    /// One queued commit, under its unit's latch.
    fn commit_one_locked(
        &self,
        path: &dyn CommitPath,
        unit: u64,
        job: &CommitJob,
    ) -> Result<(Ts, Vec<DurableTicket>)> {
        let cts = self.take_commit_ts();
        let payload = unit_payload(&job.writes, job.delete.as_deref(), job.extras.iter(), cts);
        let proposed = match job.epoch {
            Some(e) => path
                .propose_led(unit, e, payload, job.durability)
                .map(|t| vec![t]),
            None => path.propose_many(vec![(unit, payload)], job.durability),
        };
        let tickets = match proposed {
            Ok(t) => t,
            Err(e) => {
                self.publish_commit_ts(cts);
                return Err(e);
            }
        };
        if let Some(ticket) = tickets.first() {
            self.note_pending(cts, ticket, &job.writes);
        }
        self.commit_seq.fetch_add(1, Ordering::AcqRel);
        self.publish_commit_ts(cts);
        Ok((cts, tickets))
    }

    /// `unit`'s commit latch.
    pub(crate) fn latch(&self, unit: u64) -> Arc<Mutex<()>> {
        if let Some(l) = self
            .latches
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&unit)
        {
            return Arc::clone(l);
        }
        let mut w = self
            .latches
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(w.entry(unit).or_default())
    }

    /// Takes a commit timestamp and records it as in flight, so read views
    /// stay below it until it is published.
    fn take_commit_ts(&self) -> Ts {
        let mut g = lock_or_recover(&self.inflight);
        let cts = self.hlc.now();
        *g.open.entry(cts).or_insert(0) += 1;
        cts
    }

    /// `cts`'s commit is in the overlay (or failed): read views may move up
    /// to just below the oldest commit still in flight.
    fn publish_commit_ts(&self, cts: Ts) {
        let mut g = lock_or_recover(&self.inflight);
        if let Some(n) = g.open.get_mut(&cts) {
            *n -= 1;
            if *n == 0 {
                g.open.remove(&cts);
            }
        }
        g.done_max = g.done_max.max(cts);
        let visible = match g.open.keys().next() {
            Some(oldest) => Ts(oldest.0.saturating_sub(1)).min(g.done_max),
            None => g.done_max,
        };
        self.visible_ts.fetch_max(visible.0, Ordering::AcqRel);
        drop(g);
        self.published.notify_all();
    }

    /// Waits until read views see `cts`: until every commit that took an
    /// older timestamp (on another unit) is published too. A commit in
    /// flight holds every latch it needs, so this never waits on the
    /// caller.
    fn wait_visible(&self, cts: Ts) {
        if self.visible_ts.load(Ordering::Acquire) >= cts.0 {
            return;
        }
        let mut g = lock_or_recover(&self.inflight);
        while self.visible_ts.load(Ordering::Acquire) < cts.0 {
            g = self
                .published
                .wait(g)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Changes whenever a commit enters the overlay.
    pub(crate) fn commit_seq(&self) -> u64 {
        self.commit_seq.load(Ordering::Acquire)
    }

    /// Drops overlay versions the store has applied.
    pub(crate) fn prune(&self, path: &dyn CommitPath) {
        if self.overlay.is_empty() {
            return;
        }
        let Ok(mut q) = self.unapplied.try_lock() else {
            return;
        };
        while let Some(&(unit, i, _)) = q.front() {
            if i > path.applied_index_of(unit) {
                break;
            }
            if let Some((unit, i, keys)) = q.pop_front() {
                self.overlay.remove_applied(unit, i, keys.iter());
            }
        }
    }

    fn hold_until_durable(&self, ticket: DurableTicket, txn: TxnId) {
        self.releaser.get_or_init(|| {
            let held = Arc::downgrade(&self.held);
            let locks = Arc::downgrade(&self.locks);
            let _ = std::thread::Builder::new()
                .name("sprig-txn-release".into())
                .spawn(move || release_loop(&held, &locks));
        });
        let (q, cv) = &*self.held;
        lock_or_recover(q).push_back((ticket, txn));
        cv.notify_one();
    }
}

/// A one-unit commit into `unit`: when it is a shard's unit led elsewhere
/// and this node leads the shard's tenant's own unit, asks for the shard's
/// leadership (SE1600; SE142's rule for one unit). Shard units only, so
/// other commits pay one bit test.
fn ask_lead_of_shard(path: &dyn CommitPath, unit: u64) {
    if let Some((tenant, _)) = crate::shards::shard_of_unit(crate::log::UnitId(unit))
        && path.leader_epoch_of(unit) == 0
        && path.leader_epoch_of(crate::Engine::unit_of_tenant(tenant).0) > 0
    {
        path.request_lead(unit);
    }
}

/// Releases held locks in commit order as each commit becomes durable (or
/// its log fails). Ends when the unit is gone.
fn release_loop(held: &Weak<HeldQueue>, locks: &Weak<LockTable>) {
    loop {
        let Some(h) = held.upgrade() else { return };
        let next = {
            let (q, cv) = &*h;
            let mut g = lock_or_recover(q);
            if g.is_empty() {
                g = cv
                    .wait_timeout(g, Duration::from_millis(100))
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .0;
            }
            g.pop_front()
        };
        drop(h);
        if let Some((ticket, txn)) = next {
            let _ = ticket.wait();
            if let Some(l) = locks.upgrade() {
                l.release_all(txn);
            }
        }
    }
}

/// Whether `dep` waits on a log entry of a unit other than `unit`.
fn waits_beyond(dep: &DurableTicket, unit: u64) -> bool {
    match dep {
        DurableTicket::Ready | DurableTicket::Watch(..) => false,
        DurableTicket::Log(t) => t.unit().0 != unit,
        DurableTicket::Many(_) => true,
    }
}

fn shard_of(txn: TxnId) -> usize {
    usize::try_from(txn % VIEW_SHARDS as u64).unwrap_or(0)
}
