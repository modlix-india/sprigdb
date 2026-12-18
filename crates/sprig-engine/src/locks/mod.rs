//! The per-unit lock table.
//!
//! Locks live in memory on the unit leader and are never replicated. There
//! are two kinds, both keyed by logical keys (no version suffix):
//!
//! - **Record locks**, shared (S) and exclusive (X), on one key each, in an
//!   ordered map. A key need not exist to be locked.
//! - **Gap locks** ([`gaps`]): stretches of an index a transaction has
//!   closed to other transactions' inserts. A next-key lock is a record lock
//!   plus the gap below it; a locking range read holds the range it scanned.
//!
//! The rules follow `InnoDB` as clients observe it:
//! - S is compatible with S; X conflicts with everything. A transaction never
//!   conflicts with itself, and a granted X covers a later S request.
//! - Record waits are FIFO: a request waits if it conflicts with a lock
//!   another transaction holds, or with an earlier request still waiting.
//!   Releasing grants waiters in queue order while they stay compatible.
//! - Gap locks are always granted at once and never conflict with each
//!   other. They block only inserts: an insert waits (its *insert
//!   intention*) while another transaction's gap covers its key. Nobody
//!   waits for a waiting insert.
//! - A range read must not miss a row another transaction has inserted but
//!   not yet committed. Such a row is invisible in the store, but its
//!   inserter holds the key's X lock, so [`LockTable::gap_acquire`] reports
//!   the first key in the range that another transaction holds exclusively,
//!   and the reader waits for it like for any locked row.
//! - Every new wait runs a cycle check over the waits-for graph. The victim is
//!   the transaction in the cycle with the smallest weight (write-set entries
//!   plus locks held); on a tie the requester is the victim.
//! - Lock memory is charged per transaction; past the cap the request fails
//!   with 1206.
//!
//! Latches (SE2176). The record locks are split by key into [`STRIPES`]
//! stripes, each under its own mutex: a grant or release that waits for no
//! one takes only its key's stripe, so sessions locking different rows (a
//! SERIALIZABLE read takes a shared lock per row it reads) don't queue on
//! one latch. The rest (gap locks, waiting inserts, the keys held
//! exclusively in order, every transaction's wait, doomed and distributed
//! transactions) is the *hub*, under one more mutex, taken by gap locks and
//! exclusive grants and releases. Whatever queues a wait, ends one from
//! outside or reads the waits-for graph (deadlock checks, `KILL`, a
//! leadership change, the detector across nodes) holds every stripe and
//! the hub, so it sees what the one latch of before saw. A request that
//! finds it must wait lets its stripe go and asks again under them all.
//! The order is fixed: stripes in index order, then the hub, then the
//! registry of transactions (a leaf). A stripe's keys are the ones hashed
//! there without their last byte, so the rows a scan reads in key order
//! mostly share one: a scan locks each chunk's rows a stripe at a time
//! ([`LockTable::acquire_run`]), and a commit frees its keys a stripe at a
//! time (SE820).

pub mod detector;
mod gaps;
pub mod global;
mod report;
mod wait;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ops::{Bound, RangeBounds};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// The key type of the lock table's calls, for callers without `bytes`
/// of their own (the simulator).
pub use bytes::Bytes;
use gaps::GapSet;
pub use gaps::Pos;
pub use global::{GlobalTxn, WaitEdge};
pub use report::{DeadlockMember, DeadlockReport, utc_stamp};
pub use wait::{LockWait, WaitOutcome};
use wait::{Slot, SlotState};

/// A transaction's id inside one unit. Ids increase with age: a higher id is
/// a younger transaction.
pub type TxnId = u64;

/// A record lock's mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockMode {
    /// `FOR SHARE` / `LOCK IN SHARE MODE`, duplicate and FK checks.
    Shared,
    /// `FOR UPDATE`, `UPDATE`, `DELETE`, writes.
    Exclusive,
}

impl LockMode {
    /// Whether two transactions may hold `self` and `other` on one key.
    #[must_use]
    pub fn compatible(self, other: LockMode) -> bool {
        self == LockMode::Shared && other == LockMode::Shared
    }

    /// Whether holding `self` already satisfies a request for `req`.
    #[must_use]
    pub fn covers(self, req: LockMode) -> bool {
        self == LockMode::Exclusive || req == LockMode::Shared
    }
}

/// How long a locking request may wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Wait {
    /// Up to the transaction's `innodb_lock_wait_timeout`.
    #[default]
    Block,
    /// `NOWAIT`: fail at once (1205 for MariaDB, 3572 for MySQL).
    NoWait,
    /// `SKIP LOCKED`: skip the row silently.
    SkipLocked,
    /// `WAIT n`.
    Seconds(u32),
}

/// Why a wait was ended from outside the lock table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Interrupt {
    /// `KILL QUERY` (1317).
    Kill,
    /// The statement's time limit passed (1969 for MariaDB, 3024 for MySQL).
    StatementTimeout,
}

/// Lock table settings.
#[derive(Debug, Clone)]
pub struct LockConfig {
    /// Per-transaction lock memory, in bytes, before 1206.
    pub max_lock_bytes_per_txn: usize,
}

impl Default for LockConfig {
    fn default() -> Self {
        Self {
            max_lock_bytes_per_txn: 512 << 20,
        }
    }
}

/// Approximate memory charged per record lock beyond its key bytes.
const LOCK_OVERHEAD_BYTES: usize = 64;

/// The answer to a lock request.
#[derive(Debug)]
pub enum Acquire {
    /// Held now. `fresh` is false when the transaction already held a lock
    /// that covers the request.
    Granted {
        /// Whether this request created or upgraded the lock.
        fresh: bool,
        /// Whether it upgraded a shared lock the transaction already held.
        upgrade: bool,
    },
    /// Queued; wait on the handle.
    Wait(LockWait),
    /// Must wait, but the caller asked not to (`NOWAIT`, `SKIP LOCKED`). Not
    /// queued.
    WouldWait,
    /// Queuing would close a cycle and the requester is the victim. Not
    /// queued; the caller rolls back the whole transaction (1213).
    Deadlock,
    /// The transaction's lock memory is exhausted (1206). Not queued.
    TableFull,
    /// The key is in a unit this node is taking the leadership of, between
    /// the doom of the unit's old lock holders and the restore of its
    /// prepared transactions' locks ([`LockTable::doom_and_close`],
    /// SE2356). Not queued; the caller rolls back the whole transaction
    /// (1213, retryable).
    Closed,
}

/// What [`LockTable::try_grant`] did.
enum TryGrant {
    Granted {
        fresh: bool,
        upgrade: bool,
    },
    /// Another transaction's lock or waiter is in the way; the mode the
    /// requester already held, if any.
    Blocked(Option<LockMode>),
    /// The transaction's lock memory can't take it.
    Full,
    /// The key is in a closed range ([`Acquire::Closed`]).
    Closed,
}

/// The answer to a gap lock request. A gap lock never waits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GapAcquire {
    /// The whole interval is held.
    Granted,
    /// Another transaction holds this key exclusively inside the interval
    /// (it may be inserting it). The interval is held only up to that key,
    /// which is left out; the caller locks the key (waiting for its holder)
    /// and carries on from there.
    StoppedAt(Bytes),
    /// The transaction's lock memory is exhausted (1206).
    TableFull,
}

/// Counters for status output (`Innodb_row_lock_*`, `Innodb_deadlocks`).
#[derive(Debug, Default)]
pub struct LockStats {
    /// Requests that had to wait.
    pub waits: AtomicU64,
    /// Waits that timed out.
    pub timeouts: AtomicU64,
    /// Deadlocks found.
    pub deadlocks: AtomicU64,
    /// Total time spent waiting, in microseconds.
    pub wait_micros: AtomicU64,
    /// Inserts that waited for another transaction's gap lock.
    pub insert_waits: AtomicU64,
    /// Deadlocks across nodes this table's waits were ended for (the
    /// detector's victim waited here, or was coordinated here).
    pub cross_node_deadlocks: AtomicU64,
    /// Waits of transactions with participants on several units that timed
    /// out at the 10 s cap: cycles no detector broke (one spanning two
    /// tenants' detectors, or formed while reports were lost).
    pub capped_timeouts: AtomicU64,
}

/// Why a transaction was doomed: its next lock request, wait or commit
/// fails with 1213 and the transaction is rolled back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Doom {
    /// The leadership of a unit whose locks it held or waited for left this
    /// node (SE128).
    LeaderChange,
    /// The deadlock detector across nodes chose it as a cycle's victim
    /// (SE43).
    Deadlock,
}

/// What [`LockTable::abort_cross_node`] did here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CrossAbort {
    /// The victim was waiting here; its wait ended with a deadlock.
    WaitEnded,
    /// The victim is coordinated here and wasn't waiting: it is doomed.
    Doomed,
    /// Nothing here: the victim has no wait here and isn't coordinated
    /// here (or has gone).
    NotHere,
}

struct Waiter {
    txn: TxnId,
    mode: LockMode,
    slot: Arc<Slot>,
}

#[derive(Default)]
struct KeyLocks {
    granted: Granted,
    waiters: VecDeque<Waiter>,
}

/// The transactions holding a key's lock and their modes. Almost every key
/// has one holder, kept in place: a lock costs no allocation of its own and
/// no second pointer to follow (SE1543).
#[derive(Default)]
enum Granted {
    #[default]
    None,
    One([(TxnId, LockMode); 1]),
    Many(Vec<(TxnId, LockMode)>),
}

impl Granted {
    fn as_slice(&self) -> &[(TxnId, LockMode)] {
        match self {
            Granted::None => &[],
            Granted::One(one) => one,
            Granted::Many(v) => v,
        }
    }

    fn iter(&self) -> std::slice::Iter<'_, (TxnId, LockMode)> {
        self.as_slice().iter()
    }

    fn iter_mut(&mut self) -> std::slice::IterMut<'_, (TxnId, LockMode)> {
        match self {
            Granted::None => [].iter_mut(),
            Granted::One(one) => one.iter_mut(),
            Granted::Many(v) => v.iter_mut(),
        }
    }

    fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    fn push(&mut self, g: (TxnId, LockMode)) {
        *self = match std::mem::take(self) {
            Granted::None => Granted::One([g]),
            Granted::One([a]) => Granted::Many(vec![a, g]),
            Granted::Many(mut v) => {
                v.push(g);
                Granted::Many(v)
            }
        };
    }

    fn retain(&mut self, mut keep: impl FnMut(&(TxnId, LockMode)) -> bool) {
        match self {
            Granted::None => {}
            Granted::One([a]) => {
                if !keep(a) {
                    *self = Granted::None;
                }
            }
            Granted::Many(v) => {
                v.retain(|g| keep(g));
                if v.is_empty() {
                    *self = Granted::None;
                }
            }
        }
    }
}

impl<'a> IntoIterator for &'a Granted {
    type Item = &'a (TxnId, LockMode);
    type IntoIter = std::slice::Iter<'a, (TxnId, LockMode)>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Hashes a transaction id (a counter, never chosen by a client) with one
/// multiplication instead of `SipHash`: the lock table looks one up per key
/// it grants (SE1543).
#[derive(Default, Clone, Copy)]
struct IdHasher(u64);

impl std::hash::Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(b)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

type IdMap<V> = HashMap<TxnId, V, std::hash::BuildHasherDefault<IdHasher>>;

/// What a waiting transaction waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WaitOn {
    /// A record lock on this key.
    Record(Bytes),
    /// Other transactions' gap locks over this key (an insert intention).
    Insert(Bytes),
}

/// An insert waiting for gap locks over its key to go.
struct InsertWaiter {
    txn: TxnId,
    key: Bytes,
    slot: Arc<Slot>,
}

/// How a transaction with a part on another node stands in this table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Dist {
    /// A proxy taking locks here for a transaction coordinated elsewhere,
    /// with that transaction's identity.
    Proxy(GlobalTxn),
    /// A transaction coordinated here that holds or waits for locks on
    /// another node; its identity's start, fixed when it was marked.
    Local { start_ms: u64 },
}

/// A step of [`LockTable::find_cycle`]'s path: the member's waiter on
/// the edge being followed, its edges (waiter, holder), the next edge.
type PathStep = (TxnId, Vec<(TxnId, TxnId)>, usize);

/// How many stripes the record locks are split into (SE2176). A power of
/// two, at most 32 (a transaction's stripes are bits of one word).
const STRIPES: usize = 16;

/// The longest a request that doesn't wait waits for holders that have
/// ended to finish giving their locks back (SE2403): a release takes
/// microseconds; past this the request is refused as before.
const ENDING_WAIT: std::time::Duration = std::time::Duration::from_millis(100);
const _: () = assert!(STRIPES.is_power_of_two() && STRIPES <= 32);

/// The top bits of a 64-bit hash that pick one of [`STRIPES`].
const STRIPE_SHIFT: u32 = 64 - STRIPES.trailing_zeros();

/// The stripe of `key`: a hash of the key without its last byte, so the
/// rows a scan reads in key order mostly share a stripe while rows read
/// far apart spread over them all.
fn stripe_of(key: &[u8]) -> usize {
    const M: u64 = 0x9E37_79B9_7F4A_7C15;
    let k = &key[..key.len().saturating_sub(1)];
    let mut h = M ^ u64::try_from(k.len()).unwrap_or(0);
    let mut words = k.chunks_exact(8);
    for w in &mut words {
        let mut b = [0u8; 8];
        b.copy_from_slice(w);
        h = (h ^ u64::from_le_bytes(b)).wrapping_mul(M).rotate_left(31);
    }
    for &b in words.remainder() {
        h = (h ^ u64::from(b)).wrapping_mul(M);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    h ^= h >> 33;
    usize::try_from(h >> STRIPE_SHIFT).unwrap_or(0)
}

/// The registry shard of `txn`.
fn shard_of(txn: TxnId) -> usize {
    usize::try_from(txn.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> STRIPE_SHIFT).unwrap_or(0)
}

/// Takes `m`. A panic while holding an engine latch aborts the process
/// (the engine's rule for engine latches), so poisoning can't be observed
/// in a running node; tests recover the guard.
fn latch<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A transaction's entry in the table, shared by every stripe it has
/// locks in. Its counters change only under the latch of the stripe or
/// hub whose locks they count; a transaction's own requests come one at a
/// time, so the cap check reads them without a race.
struct Core {
    writes: Arc<AtomicUsize>,
    /// When the transaction first came to this table, in the table's
    /// clock's milliseconds: its [`GlobalTxn::start`] when it is
    /// coordinated here.
    start_ms: u64,
    /// Lock memory charged: record locks in every stripe, and gap locks.
    bytes: AtomicUsize,
    /// Record locks held, in every stripe.
    held: AtomicUsize,
    /// The stripes holding an entry of this transaction, a bit each.
    stripes: AtomicU32,
    /// Whether the hub holds an entry of it (a wait, or gap locks).
    in_hub: AtomicBool,
    /// Set when [`LockTable::release_all`] starts giving its locks back a
    /// stripe at a time, and `released` when every stripe is done: a
    /// request that doesn't wait waits for that instead of failing on a
    /// transaction that has ended (SE2403).
    releasing: AtomicBool,
    released: AtomicBool,
}

impl Core {
    fn new(writes: &Arc<AtomicUsize>, start_ms: u64) -> Self {
        Self {
            writes: writes.clone(),
            start_ms,
            bytes: AtomicUsize::new(0),
            held: AtomicUsize::new(0),
            stripes: AtomicU32::new(0),
            in_hub: AtomicBool::new(false),
            releasing: AtomicBool::new(false),
            released: AtomicBool::new(false),
        }
    }

    /// Charges one more record lock on `key`.
    fn charge(&self, key: &Bytes) {
        self.bytes
            .fetch_add(key.len() + LOCK_OVERHEAD_BYTES, Ordering::Relaxed);
        self.held.fetch_add(1, Ordering::Relaxed);
    }

    /// Frees `n` record locks of `bytes` key bytes in all.
    fn free(&self, n: usize, bytes: usize) {
        let _ = self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |b| {
                Some(b.saturating_sub(bytes + n * LOCK_OVERHEAD_BYTES))
            });
        let _ = self
            .held
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |h| {
                Some(h.saturating_sub(n))
            });
    }

    /// The deadlock weight: write-set entries plus locks held.
    fn weight(&self) -> usize {
        self.held.load(Ordering::Relaxed) + self.writes.load(Ordering::Relaxed)
    }
}

/// A transaction's record locks in one stripe.
struct StripeTxn {
    core: Arc<Core>,
    keys: Vec<Bytes>,
}

/// One stripe of the record locks.
#[derive(Default)]
struct Stripe {
    keys: HashMap<Bytes, KeyLocks>,
    txns: IdMap<StripeTxn>,
    /// Ranges no record lock is granted in ([`LockTable::doom_and_close`],
    /// SE2356). Every stripe has the same list, written with every stripe
    /// held, so a grant reads the stripe it already holds: no cost while
    /// the list is empty.
    closed: Vec<crate::keys::KeyRange>,
}

/// Whether `key` is in one of a stripe's closed ranges.
fn closed_to(closed: &[crate::keys::KeyRange], key: &[u8]) -> bool {
    !closed.is_empty() && closed.iter().any(|r| r.contains(key))
}

/// A transaction's entry in the hub: its wait and its gap locks.
struct HubTxn {
    core: Arc<Core>,
    waiting_on: Option<WaitOn>,
    slot: Option<Arc<Slot>>,
    /// When its current wait began (meaningful while `waiting_on` is set).
    since_ms: u64,
    /// The indexes this transaction holds gap locks in.
    gap_buckets: Vec<Bytes>,
}

/// What every stripe shares.
#[derive(Default)]
struct Hub {
    /// The keys some transaction holds exclusively (at most one can), in
    /// order, with that transaction: the only keys a range read's gap lock
    /// must stop at.
    xkeys: BTreeMap<Bytes, TxnId>,
    txns: IdMap<HubTxn>,
    /// Gap locks: index → transaction → its merged intervals. The empty
    /// index holds intervals that span more than one index.
    gaps: HashMap<Bytes, IdMap<GapSet>>,
    inserters: Vec<InsertWaiter>,
    last_deadlock: Option<DeadlockReport>,
    /// Each tenant's latest deadlock (the tenant of the key its first
    /// member waited for), for that tenant's engine status (SE1571): one
    /// tenant never sees another's.
    last_by_tenant: HashMap<u64, DeadlockReport>,
    /// Doomed transactions: their next lock request, wait or commit fails
    /// with 1213 ([`Doom`]).
    doomed: IdMap<Doom>,
    /// Transactions with a part on another node. Their waits, and waits
    /// for them, are the edges the detector across nodes reads
    /// ([`LockTable::remote_edges`]).
    dist: HashMap<TxnId, Dist>,
}

impl Hub {
    /// `txn`'s hub entry, made on first use.
    fn txn(&mut self, txn: TxnId, core: &Arc<Core>) -> &mut HubTxn {
        LockTable::hub_txn(&mut self.txns, txn, core)
    }

    /// Whether `t` is waiting to insert `key` itself.
    fn inserting(&self, t: TxnId, key: &Bytes) -> bool {
        matches!(
            self.txns.get(&t).and_then(|ht| ht.waiting_on.as_ref()),
            Some(WaitOn::Insert(w)) if w == key
        )
    }
}

/// The hub's latch, taken on first need while a stripe is held (stripes
/// come before the hub), or held from the start.
struct HubLatch<'a> {
    m: &'a Mutex<Hub>,
    g: Option<MutexGuard<'a, Hub>>,
}

impl<'a> HubLatch<'a> {
    fn new(m: &'a Mutex<Hub>) -> Self {
        Self { m, g: None }
    }

    fn get(&mut self) -> &mut Hub {
        let m = self.m;
        self.g.get_or_insert_with(|| latch(m))
    }

    /// Lets the hub go (before another stripe is taken).
    fn release(&mut self) {
        self.g = None;
    }
}

/// Every stripe and the hub: what queues or ends a wait from outside, and
/// what reads the waits-for graph, holds.
struct All<'a> {
    s: Vec<MutexGuard<'a, Stripe>>,
    hub: HubLatch<'a>,
}

impl All<'_> {
    fn hub(&mut self) -> &mut Hub {
        self.hub.get()
    }

    fn view(&mut self) -> View<'_> {
        let All { s, hub } = self;
        View {
            s: s.as_slice(),
            hub: hub.get(),
        }
    }
}

/// Read-only views of every stripe and the hub (deadlock checks).
struct View<'v> {
    s: &'v [MutexGuard<'v, Stripe>],
    hub: &'v Hub,
}

impl View<'_> {
    fn entry(&self, key: &Bytes) -> Option<&KeyLocks> {
        self.s[stripe_of(key)].keys.get(key)
    }
}

/// The per-unit lock table.
pub struct LockTable {
    stripes: Box<[Mutex<Stripe>]>,
    hub: Mutex<Hub>,
    /// Every transaction with an entry here, by [`shard_of`].
    registry: Box<[Mutex<IdMap<Arc<Core>>>]>,
    config: LockConfig,
    /// How many (index, transaction) pairs hold gap locks. Zero lets an
    /// insert skip its gap check without taking the latch.
    gap_sets: AtomicUsize,
    /// `Hub::doomed`'s size: zero lets every check skip the latch.
    doomed: AtomicUsize,
    /// `Hub::dist`'s size: zero lets [`LockTable::remote_edges`] answer
    /// without the latch, so a one-node workload pays one atomic read.
    dist: AtomicUsize,
    /// This node's id in [`GlobalTxn`]s (0 until the engine sets it).
    node: AtomicU64,
    /// Transactions' start and waits' start times.
    clock: Arc<dyn crate::txn::hlc::Clock>,
    /// Status counters.
    pub stats: LockStats,
}

impl std::fmt::Debug for LockTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LockTable").finish_non_exhaustive()
    }
}

impl Default for LockTable {
    fn default() -> Self {
        Self::new(LockConfig::default())
    }
}

impl LockTable {
    /// An empty table over the system clock.
    #[must_use]
    pub fn new(config: LockConfig) -> Self {
        Self::with_clock(config, Arc::new(crate::txn::hlc::SystemClock))
    }

    /// An empty table whose start and wait times come from `clock` (the
    /// engine's, which a simulation drives).
    #[must_use]
    pub fn with_clock(config: LockConfig, clock: Arc<dyn crate::txn::hlc::Clock>) -> Self {
        Self {
            stripes: (0..STRIPES).map(|_| Mutex::default()).collect(),
            hub: Mutex::default(),
            registry: (0..STRIPES).map(|_| Mutex::default()).collect(),
            config,
            gap_sets: AtomicUsize::new(0),
            doomed: AtomicUsize::new(0),
            dist: AtomicUsize::new(0),
            node: AtomicU64::new(0),
            clock,
            stats: LockStats::default(),
        }
    }

    fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Every stripe in order, then the hub.
    fn all(&self) -> All<'_> {
        let s = self.stripes.iter().map(latch).collect();
        let mut hub = HubLatch::new(&self.hub);
        hub.get();
        All { s, hub }
    }

    /// `txn`'s entry, made (starting now) when it has none.
    fn core_of(&self, txn: TxnId, writes: &Arc<AtomicUsize>) -> Arc<Core> {
        latch(&self.registry[shard_of(txn)])
            .entry(txn)
            .or_insert_with(|| Arc::new(Core::new(writes, self.now_ms())))
            .clone()
    }

    /// `txn`'s entry, if it has one.
    fn core_if(&self, txn: TxnId) -> Option<Arc<Core>> {
        latch(&self.registry[shard_of(txn)]).get(&txn).cloned()
    }

    /// `txn`'s entry in stripe `si`, made on first use.
    fn stripe_txn<'s>(
        &self,
        txns: &'s mut IdMap<StripeTxn>,
        si: usize,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
    ) -> &'s mut StripeTxn {
        txns.entry(txn).or_insert_with(|| {
            let core = self.core_of(txn, writes);
            core.stripes.fetch_or(1 << si, Ordering::AcqRel);
            StripeTxn {
                core,
                keys: Vec::new(),
            }
        })
    }

    /// The unit whose keys fall in `range` stopped being led here: every
    /// transaction holding or waiting for a record or gap lock in it is
    /// doomed (its wait ends now; its next lock request or commit fails
    /// with 1213, and its rollback releases its locks). Returns them.
    pub fn doom_range(&self, range: &crate::keys::KeyRange) -> Vec<TxnId> {
        let mut g = self.all();
        Self::doom_in(&mut g, &self.doomed, range)
    }

    /// [`LockTable::doom_range`], and no record lock is granted in `range`
    /// from then on ([`Acquire::Closed`]) until [`LockTable::reopen`],
    /// except the locks [`LockTable::restore_exclusive`] gives back to
    /// prepared transactions (SE2356). Under one latch of the whole table:
    /// every holder of a lock in the range when it closes is doomed, so
    /// while it is closed nothing but doomed transactions and restored
    /// owners holds a lock there. A node taking a unit's leadership closes
    /// the unit's range before it restores the unit's prepared
    /// transactions' locks, and reopens it after: a writer that came in
    /// between would hold a row a prepared transaction holds, and one of
    /// the two writes would be lost.
    pub fn doom_and_close(&self, range: &crate::keys::KeyRange) -> Vec<TxnId> {
        let mut g = self.all();
        let out = Self::doom_in(&mut g, &self.doomed, range);
        for s in &mut g.s {
            s.closed.push(range.clone());
        }
        out
    }

    /// Ends one [`LockTable::doom_and_close`] of `range`. One stripe at a
    /// time: a stripe open before the others only lets writers in after
    /// the restore, as the last one does.
    pub fn reopen(&self, range: &crate::keys::KeyRange) {
        for stripe in &*self.stripes {
            let mut s = latch(stripe);
            if let Some(i) = s.closed.iter().position(|r| r == range) {
                s.closed.swap_remove(i);
            }
        }
    }

    /// Whether a record lock on `key` would be refused as closed.
    #[must_use]
    pub fn is_closed(&self, key: &[u8]) -> bool {
        closed_to(&latch(&self.stripes[stripe_of(key)]).closed, key)
    }

    fn doom_in(g: &mut All<'_>, doomed: &AtomicUsize, range: &crate::keys::KeyRange) -> Vec<TxnId> {
        let mut hit: HashSet<TxnId> = HashSet::new();
        let upper = match &range.end {
            Some(e) => Bound::Excluded(Bytes::copy_from_slice(e)),
            None => Bound::Unbounded,
        };
        let lower = Bound::Included(Bytes::copy_from_slice(&range.start));
        for s in &g.s {
            for (k, kl) in &s.keys {
                if !RangeBounds::<Bytes>::contains(&(lower.as_ref(), upper.as_ref()), k) {
                    continue;
                }
                hit.extend(kl.granted.iter().map(|(t, _)| *t));
                hit.extend(kl.waiters.iter().map(|w| w.txn));
            }
        }
        let hub = g.hub();
        for (index, holders) in &hub.gaps {
            if range.contains(index) {
                hit.extend(holders.keys().copied());
            }
        }
        for w in &hub.inserters {
            if range.contains(&w.key) {
                hit.insert(w.txn);
            }
        }
        let mut out: Vec<TxnId> = hit.into_iter().collect();
        out.sort_unstable();
        for t in &out {
            if g.hub().doomed.insert(*t, Doom::LeaderChange).is_none() {
                doomed.fetch_add(1, Ordering::AcqRel);
            }
            if let Some(slot) = Self::withdraw(g, *t) {
                slot.set(SlotState::Interrupted(Interrupt::Kill));
            }
        }
        out
    }

    /// Whether `txn` was doomed ([`LockTable::doom_range`], or the deadlock
    /// detector across nodes).
    #[must_use]
    pub fn is_doomed(&self, txn: TxnId) -> bool {
        self.doom_of(txn).is_some()
    }

    /// Why `txn` was doomed, if it was.
    #[must_use]
    pub fn doom_of(&self, txn: TxnId) -> Option<Doom> {
        if self.doomed.load(Ordering::Acquire) == 0 {
            return None;
        }
        latch(&self.hub).doomed.get(&txn).copied()
    }

    // ----- record locks -----------------------------------------------------

    /// Requests `mode` on `key` for `txn`. `writes` is the transaction's
    /// write-set size, read for deadlock weights. With `enqueue` false a
    /// request that would wait returns [`Acquire::WouldWait`]. With
    /// `detect_deadlocks` false a wait is never refused, and only the
    /// timeout ends a cycle.
    pub fn acquire(
        self: &Arc<Self>,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        key: &Bytes,
        mode: LockMode,
        enqueue: bool,
        detect_deadlocks: bool,
    ) -> Acquire {
        let si = stripe_of(key);
        let until = std::time::Instant::now() + ENDING_WAIT;
        loop {
            let ending = {
                let mut s = latch(&self.stripes[si]);
                let mut hub = HubLatch::new(&self.hub);
                match self.try_grant(&mut s, si, &mut hub, txn, writes, key, mode) {
                    TryGrant::Granted { fresh, upgrade } => {
                        return Acquire::Granted { fresh, upgrade };
                    }
                    TryGrant::Full => return Acquire::TableFull,
                    TryGrant::Closed => return Acquire::Closed,
                    TryGrant::Blocked(_) if !enqueue => {
                        let Some(ending) = Self::ending_holders(&s, txn, key, mode) else {
                            Self::drop_if_empty(&mut s, key);
                            return Acquire::WouldWait;
                        };
                        ending
                    }
                    TryGrant::Blocked(_) => break,
                }
            };
            if !Self::wait_released(&ending, until) {
                return Acquire::WouldWait;
            }
        }
        // It must wait: asked again with every stripe and the hub held.
        let mut g = self.all();
        self.acquire_in(&mut g, txn, writes, key, mode, enqueue, detect_deadlocks)
    }

    /// The lock an insert's duplicate check takes on `key`. If no other
    /// transaction holds or waits for the key, the insert takes X at once
    /// (nobody is there to conflict with). Otherwise someone else is working
    /// on the key, and the request is for `dup_mode`: S for a plain insert,
    /// so several inserters of one key can all learn whether it exists; X
    /// for `REPLACE` and `ON DUPLICATE KEY UPDATE`. Returns the mode asked
    /// for with the answer.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_insert_probe(
        self: &Arc<Self>,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        key: &Bytes,
        dup_mode: LockMode,
        enqueue: bool,
        detect_deadlocks: bool,
    ) -> (Acquire, LockMode) {
        let probe = |s: &Stripe| {
            let contended = s.keys.get(key).is_some_and(|e| {
                e.granted.iter().any(|(t, _)| *t != txn) || e.waiters.iter().any(|w| w.txn != txn)
            });
            if contended {
                dup_mode
            } else {
                LockMode::Exclusive
            }
        };
        let si = stripe_of(key);
        let until = std::time::Instant::now() + ENDING_WAIT;
        loop {
            let ending = {
                let mut s = latch(&self.stripes[si]);
                let mode = probe(&s);
                let mut hub = HubLatch::new(&self.hub);
                match self.try_grant(&mut s, si, &mut hub, txn, writes, key, mode) {
                    TryGrant::Granted { fresh, upgrade } => {
                        return (Acquire::Granted { fresh, upgrade }, mode);
                    }
                    TryGrant::Full => return (Acquire::TableFull, mode),
                    TryGrant::Closed => return (Acquire::Closed, mode),
                    TryGrant::Blocked(_) if !enqueue => {
                        let Some(ending) = Self::ending_holders(&s, txn, key, mode) else {
                            Self::drop_if_empty(&mut s, key);
                            return (Acquire::WouldWait, mode);
                        };
                        ending
                    }
                    TryGrant::Blocked(_) => break,
                }
            };
            if !Self::wait_released(&ending, until) {
                let mode = probe(&latch(&self.stripes[si]));
                return (Acquire::WouldWait, mode);
            }
        }
        let mut g = self.all();
        let mode = probe(&g.s[si]);
        let got = self.acquire_in(&mut g, txn, writes, key, mode, enqueue, detect_deadlocks);
        (got, mode)
    }

    /// The holders in the way of `txn`'s `mode` on `key`, when every one
    /// of them is in [`LockTable::release_all`] (it has ended and is
    /// giving its locks back a stripe at a time) and no waiter is in the
    /// way: a request that doesn't wait waits for those releases instead of
    /// failing on transactions that have ended, as it never did with one
    /// latch (SE2403). `None` otherwise.
    fn ending_holders(
        s: &Stripe,
        txn: TxnId,
        key: &Bytes,
        mode: LockMode,
    ) -> Option<Vec<Arc<Core>>> {
        let entry = s.keys.get(key)?;
        if entry
            .waiters
            .iter()
            .any(|w| w.txn != txn && !w.mode.compatible(mode))
        {
            return None;
        }
        let mut out = Vec::new();
        for (t, m) in &entry.granted {
            if *t == txn || m.compatible(mode) {
                continue;
            }
            let core = s.txns.get(t).map(|x| Arc::clone(&x.core))?;
            if !core.releasing.load(Ordering::Acquire) {
                return None;
            }
            out.push(core);
        }
        (!out.is_empty()).then_some(out)
    }

    /// Waits, holding no latch, until each of `ending` has given every lock
    /// back; `false` if `until` came first.
    fn wait_released(ending: &[Arc<Core>], until: std::time::Instant) -> bool {
        for core in ending {
            while !core.released.load(Ordering::Acquire) {
                if std::time::Instant::now() >= until {
                    return false;
                }
                std::thread::yield_now();
            }
        }
        true
    }

    /// Grants `mode` on `key` to `txn` if nothing is in the way. Leaves no
    /// empty entry behind when it doesn't.
    #[allow(clippy::too_many_arguments)]
    fn try_grant(
        &self,
        stripe: &mut Stripe,
        si: usize,
        hub: &mut HubLatch<'_>,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        key: &Bytes,
        mode: LockMode,
    ) -> TryGrant {
        let Stripe { keys, txns, closed } = stripe;
        if closed_to(closed, key) {
            return TryGrant::Closed;
        }
        let tx = self.stripe_txn(txns, si, txn, writes);
        Self::grant_in(
            self.config.max_lock_bytes_per_txn,
            keys,
            hub,
            tx,
            txn,
            key,
            mode,
        )
    }

    /// [`LockTable::try_grant`] with the transaction's own entry in the
    /// stripe already found (a scan's run looks it up once per stripe,
    /// SE1543). The hub is taken only for an exclusive grant.
    fn grant_in(
        max_bytes: usize,
        keys: &mut HashMap<Bytes, KeyLocks>,
        hub: &mut HubLatch<'_>,
        tx: &mut StripeTxn,
        txn: TxnId,
        key: &Bytes,
        mode: LockMode,
    ) -> TryGrant {
        let entry = keys.entry(key.clone()).or_default();
        let held = entry
            .granted
            .iter()
            .find(|(t, _)| *t == txn)
            .map(|(_, m)| *m);
        if held.is_some_and(|m| m.covers(mode)) {
            return TryGrant::Granted {
                fresh: false,
                upgrade: false,
            };
        }
        let blocked = entry
            .granted
            .iter()
            .any(|(t, m)| *t != txn && !m.compatible(mode))
            || entry
                .waiters
                .iter()
                .any(|w| w.txn != txn && !w.mode.compatible(mode));
        let full = held.is_none()
            && tx.core.bytes.load(Ordering::Relaxed) + key.len() + LOCK_OVERHEAD_BYTES > max_bytes;
        if full || blocked {
            if full && entry.granted.is_empty() && entry.waiters.is_empty() {
                keys.remove(key);
            }
            return if full {
                TryGrant::Full
            } else {
                TryGrant::Blocked(held)
            };
        }
        if let Some(g) = entry.granted.iter_mut().find(|(t, _)| *t == txn) {
            g.1 = mode;
        } else {
            entry.granted.push((txn, mode));
            tx.keys.push(key.clone());
            tx.core.charge(key);
        }
        if mode == LockMode::Exclusive {
            hub.get().xkeys.insert(key.clone(), txn);
        }
        TryGrant::Granted {
            fresh: true,
            upgrade: held.is_some(),
        }
    }

    /// Grants `mode` on each of `keys`, in order, to `txn` while nothing is
    /// in the way: stops, queuing nothing, at the first key another
    /// transaction's lock or waiter blocks, or that the transaction's lock
    /// memory can't take (the caller asks for that one alone, waiting or
    /// failing as [`LockTable::acquire`] does). Pushes, for each key
    /// granted, whether this request created the lock (not held before, not
    /// an upgrade) onto `new`, and returns how many were granted. A scan
    /// takes the locks of the rows it read in one go this way, holding one
    /// stripe's latch for each stretch of keys in that stripe.
    pub fn acquire_run<'a>(
        &self,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        keys: impl IntoIterator<Item = &'a Bytes>,
        mode: LockMode,
        new: &mut Vec<bool>,
    ) -> usize {
        let max = self.config.max_lock_bytes_per_txn;
        let mut n = 0;
        let mut cur: Option<(usize, MutexGuard<'_, Stripe>)> = None;
        let mut hub = HubLatch::new(&self.hub);
        for key in keys {
            let si = stripe_of(key);
            if cur.as_ref().is_none_or(|(c, _)| *c != si) {
                // One stripe at a time, and the hub never held while a
                // stripe is taken.
                hub.release();
                drop(cur.take());
                cur = Some((si, latch(&self.stripes[si])));
            }
            let Some((_, s)) = cur.as_mut() else {
                break;
            };
            let Stripe {
                keys: map,
                txns,
                closed,
            } = &mut **s;
            if closed_to(closed, key) {
                // The caller asks for it alone, and is refused.
                break;
            }
            let tx = self.stripe_txn(txns, si, txn, writes);
            match Self::grant_in(max, map, &mut hub, tx, txn, key, mode) {
                TryGrant::Granted { fresh, upgrade } => new.push(fresh && !upgrade),
                TryGrant::Blocked(_) | TryGrant::Full | TryGrant::Closed => {
                    if map
                        .get(key)
                        .is_some_and(|e| e.granted.is_empty() && e.waiters.is_empty())
                    {
                        map.remove(key);
                    }
                    break;
                }
            }
            n += 1;
        }
        n
    }

    /// A record lock request, with every stripe and the hub held: granted,
    /// refused or queued (with a deadlock check).
    #[allow(clippy::too_many_arguments)]
    fn acquire_in(
        self: &Arc<Self>,
        g: &mut All<'_>,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        key: &Bytes,
        mode: LockMode,
        enqueue: bool,
        detect_deadlocks: bool,
    ) -> Acquire {
        let si = stripe_of(key);
        let held = {
            let All { s, hub } = &mut *g;
            match self.try_grant(&mut s[si], si, hub, txn, writes, key, mode) {
                TryGrant::Granted { fresh, upgrade } => {
                    return Acquire::Granted { fresh, upgrade };
                }
                TryGrant::Full => return Acquire::TableFull,
                TryGrant::Closed => return Acquire::Closed,
                TryGrant::Blocked(held) => held,
            }
        };
        if !enqueue {
            Self::drop_if_empty(&mut g.s[si], key);
            return Acquire::WouldWait;
        }
        let slot = Arc::new(Slot::default());
        let core = {
            let Stripe { keys, txns, .. } = &mut *g.s[si];
            let entry = keys.entry(key.clone()).or_default();
            entry.waiters.push_back(Waiter {
                txn,
                mode,
                slot: slot.clone(),
            });
            // Its entry in the key's stripe exists before a grant can come.
            self.stripe_txn(txns, si, txn, writes).core.clone()
        };
        let since = self.now_ms();
        let ht = g.hub().txn(txn, &core);
        ht.waiting_on = Some(WaitOn::Record(key.clone()));
        ht.slot = Some(slot.clone());
        ht.since_ms = since;
        self.stats.waits.fetch_add(1, Ordering::Relaxed);
        if detect_deadlocks && self.resolve_deadlocks(g, txn) {
            // The requester is the victim: withdraw its request.
            Self::withdraw(g, txn);
            self.stats.deadlocks.fetch_add(1, Ordering::Relaxed);
            return Acquire::Deadlock;
        }
        Acquire::Wait(LockWait::new(
            self.clone(),
            txn,
            key.clone(),
            false,
            held.is_some(),
            slot,
        ))
    }

    /// Gives `txn` the X lock on `key` outright: no queue, no memory cap.
    /// Only for rebuilding a prepared transaction's locks (after a restart,
    /// or where a unit's leadership changes); a lock it must hold can't be
    /// refused.
    ///
    /// Returns the other transactions that held `key` exclusively and
    /// weren't doomed (SE2331): the caller checks that each is one of its
    /// own bookkeeping owners of the same rows; any other is a writer that
    /// got the row while a prepared transaction should have held it.
    pub fn restore_exclusive(
        &self,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        key: &Bytes,
    ) -> Vec<TxnId> {
        let si = stripe_of(key);
        let mut s = latch(&self.stripes[si]);
        let mut hub = HubLatch::new(&self.hub);
        let Stripe { keys, txns, .. } = &mut *s;
        let entry = keys.entry(key.clone()).or_default();
        let mut others: Vec<TxnId> = entry
            .granted
            .iter()
            .filter(|(t, m)| *t != txn && *m == LockMode::Exclusive)
            .map(|(t, _)| *t)
            .collect();
        if !others.is_empty() && self.doomed.load(Ordering::Acquire) > 0 {
            let h = hub.get();
            others.retain(|t| !h.doomed.contains_key(t));
        }
        let tx = self.stripe_txn(txns, si, txn, writes);
        if let Some(g) = entry.granted.iter_mut().find(|(t, _)| *t == txn) {
            g.1 = LockMode::Exclusive;
        } else {
            entry.granted.push((txn, LockMode::Exclusive));
            tx.keys.push(key.clone());
            tx.core.charge(key);
        }
        hub.get().xkeys.insert(key.clone(), txn);
        others
    }

    // ----- gap locks ----------------------------------------------------------

    /// Whether any transaction holds a gap lock. Read without the latch.
    #[must_use]
    pub fn has_gaps(&self) -> bool {
        self.gap_sets.load(Ordering::Acquire) != 0
    }

    /// Takes a gap lock on the places in `[lo, hi)` for `txn`. It is granted
    /// at once: gap locks never wait and never conflict with each other.
    ///
    /// With `stop_at_foreign_x`, the interval stops short of the first key
    /// in it (the last, when `reverse`) that another transaction holds
    /// exclusively, unless that transaction is itself waiting to insert the
    /// key: the holder may be inserting a row this reader can't see yet.
    /// Then only the part before that key is locked (after it, when
    /// `reverse`) and the key is returned in [`GapAcquire::StoppedAt`].
    pub fn gap_acquire(
        &self,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        lo: &Pos,
        hi: &Pos,
        reverse: bool,
        stop_at_foreign_x: bool,
    ) -> GapAcquire {
        if lo >= hi {
            return GapAcquire::Granted;
        }
        let mut guard = latch(&self.hub);
        let hub = &mut *guard;
        let (mut lo, mut hi) = (lo.clone(), hi.clone());
        let mut stopped = None;
        if stop_at_foreign_x && !hub.xkeys.is_empty() {
            let from: Bound<&[u8]> = match &lo {
                Pos::Key(k, false) => Bound::Included(&k[..]),
                Pos::Key(k, true) => Bound::Excluded(&k[..]),
                Pos::End => Bound::Unbounded,
            };
            let to: Bound<&[u8]> = match &hi {
                Pos::Key(k, false) => Bound::Excluded(&k[..]),
                Pos::Key(k, true) => Bound::Included(&k[..]),
                Pos::End => Bound::Unbounded,
            };
            let foreign = |(k, t): &(&Bytes, &TxnId)| **t != txn && !hub.inserting(**t, k);
            let mut range = hub.xkeys.range::<[u8], _>((from, to));
            let hit = if reverse {
                range.rfind(foreign)
            } else {
                range.find(foreign)
            };
            if let Some((k, _)) = hit {
                stopped = Some(k.clone());
            }
        }
        if let Some(k) = &stopped {
            if reverse {
                lo = Pos::after(k.clone());
            } else {
                hi = Pos::at(k.clone());
            }
        }
        if lo < hi {
            let core = self.core_of(txn, writes);
            let bucket = gaps::bucket_of(&lo, &hi);
            let already = hub.gaps.get(&bucket).and_then(|m| m.get(&txn));
            if already.is_none_or(|gs| !gs.covers_range(&lo, &hi))
                && core.bytes.load(Ordering::Relaxed) + gaps::cost_of(&lo, &hi)
                    > self.config.max_lock_bytes_per_txn
            {
                return GapAcquire::TableFull;
            }
            let Hub { txns, gaps, .. } = hub;
            let sets = gaps.entry(bucket.clone()).or_default();
            let gs = match sets.entry(txn) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    Self::hub_txn(txns, txn, &core).gap_buckets.push(bucket);
                    self.gap_sets.fetch_add(1, Ordering::AcqRel);
                    e.insert(GapSet::default())
                }
            };
            let (before, after) = gs.add(lo, hi);
            let _ = core
                .bytes
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |b| {
                    Some((b + after).saturating_sub(before))
                });
        }
        match stopped {
            Some(k) => GapAcquire::StoppedAt(k),
            None => GapAcquire::Granted,
        }
    }

    /// [`Hub::txn`] on the hub's map alone (while its gap map is borrowed).
    fn hub_txn<'h>(txns: &'h mut IdMap<HubTxn>, txn: TxnId, core: &Arc<Core>) -> &'h mut HubTxn {
        txns.entry(txn).or_insert_with(|| {
            core.in_hub.store(true, Ordering::Release);
            HubTxn {
                core: core.clone(),
                waiting_on: None,
                slot: None,
                since_ms: 0,
                gap_buckets: Vec::new(),
            }
        })
    }

    /// The other transactions whose gap locks cover `key`.
    fn gap_holders(hub: &Hub, txn: TxnId, key: &Bytes, out: &mut Vec<TxnId>) {
        if hub.gaps.is_empty() {
            return;
        }
        let p = Pos::at(key.clone());
        let own = gaps::bucket_of_key(key).and_then(|b| hub.gaps.get(b));
        let wide = hub.gaps.get(&b""[..]);
        for sets in [own, wide].into_iter().flatten() {
            for (t, gs) in sets {
                if *t != txn && gs.covers(&p) && !out.contains(t) {
                    out.push(*t);
                }
            }
        }
    }

    /// An insert's check before it writes `key`, whose X lock `txn` already
    /// holds: granted when no other transaction's gap lock covers the key.
    /// Otherwise the insert waits (or, with `enqueue` false, is refused with
    /// [`Acquire::WouldWait`]). A wait that ends with
    /// [`WaitOutcome::Granted`] means the gaps that blocked it are gone; the
    /// caller asks again, because a new one may have appeared.
    pub fn insert_intent(
        self: &Arc<Self>,
        txn: TxnId,
        writes: &Arc<AtomicUsize>,
        key: &Bytes,
        enqueue: bool,
        detect_deadlocks: bool,
    ) -> Acquire {
        if !self.has_gaps() {
            return Acquire::Granted {
                fresh: false,
                upgrade: false,
            };
        }
        let mut holders = Vec::new();
        {
            let hub = latch(&self.hub);
            Self::gap_holders(&hub, txn, key, &mut holders);
            if holders.is_empty() {
                return Acquire::Granted {
                    fresh: false,
                    upgrade: false,
                };
            }
            if !enqueue {
                return Acquire::WouldWait;
            }
        }
        // It must wait: asked again with every stripe and the hub held.
        let mut g = self.all();
        holders.clear();
        Self::gap_holders(g.hub(), txn, key, &mut holders);
        if holders.is_empty() {
            return Acquire::Granted {
                fresh: false,
                upgrade: false,
            };
        }
        let slot = Arc::new(Slot::default());
        let core = self.core_of(txn, writes);
        let since = self.now_ms();
        let hub = g.hub();
        hub.inserters.push(InsertWaiter {
            txn,
            key: key.clone(),
            slot: slot.clone(),
        });
        let ht = hub.txn(txn, &core);
        ht.waiting_on = Some(WaitOn::Insert(key.clone()));
        ht.slot = Some(slot.clone());
        ht.since_ms = since;
        self.stats.waits.fetch_add(1, Ordering::Relaxed);
        self.stats.insert_waits.fetch_add(1, Ordering::Relaxed);
        if detect_deadlocks && self.resolve_deadlocks(&mut g, txn) {
            Self::withdraw(&mut g, txn);
            self.stats.deadlocks.fetch_add(1, Ordering::Relaxed);
            return Acquire::Deadlock;
        }
        Acquire::Wait(LockWait::new(
            self.clone(),
            txn,
            key.clone(),
            true,
            false,
            slot,
        ))
    }

    /// Wakes every waiting insert whose key no gap lock covers any more.
    fn recheck_inserters(hub: &mut Hub) {
        let mut i = 0;
        let mut holders = Vec::new();
        while i < hub.inserters.len() {
            holders.clear();
            Self::gap_holders(
                hub,
                hub.inserters[i].txn,
                &hub.inserters[i].key,
                &mut holders,
            );
            if !holders.is_empty() {
                i += 1;
                continue;
            }
            let w = hub.inserters.swap_remove(i);
            if let Some(ht) = hub.txns.get_mut(&w.txn) {
                ht.waiting_on = None;
                ht.slot = None;
            }
            w.slot.set(SlotState::Granted);
        }
    }

    /// Drops `txn`'s gap locks. Returns whether it held any.
    fn drop_gaps(&self, hub: &mut Hub, txn: TxnId) -> bool {
        let Some(ht) = hub.txns.get_mut(&txn) else {
            return false;
        };
        let buckets = std::mem::take(&mut ht.gap_buckets);
        let core = ht.core.clone();
        let mut freed = 0;
        for b in &buckets {
            if let Some(sets) = hub.gaps.get_mut(b) {
                if let Some(gs) = sets.remove(&txn) {
                    freed += gs.bytes();
                    self.gap_sets.fetch_sub(1, Ordering::AcqRel);
                }
                if sets.is_empty() {
                    hub.gaps.remove(b);
                }
            }
        }
        let _ = core
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |b| {
                Some(b.saturating_sub(freed))
            });
        !buckets.is_empty()
    }

    // ----- deadlocks ------------------------------------------------------------

    /// Breaks every cycle through `requester`. Returns true when the
    /// requester itself is the victim; other victims are woken with
    /// [`WaitOutcome::Deadlock`].
    fn resolve_deadlocks(&self, g: &mut All<'_>, requester: TxnId) -> bool {
        loop {
            let (victim, report) = {
                let v = g.view();
                let Some(cycle) = Self::find_cycle(&v, requester) else {
                    return false;
                };
                let weight = |t: TxnId| self.weight_of(v.hub, t);
                // Smallest weight. On a tie the requester is the victim;
                // among other tied members, the youngest.
                let min = cycle.iter().map(|&t| weight(t)).min().unwrap_or(0);
                let victim = if weight(requester) == min {
                    requester
                } else {
                    cycle
                        .iter()
                        .copied()
                        .filter(|&t| weight(t) == min)
                        .max()
                        .unwrap_or(requester)
                };
                (victim, self.describe(&v, &cycle, victim))
            };
            let hub = g.hub();
            if let Some(tenant) = report.tenant() {
                hub.last_by_tenant.insert(tenant, report.clone());
            }
            hub.last_deadlock = Some(report);
            if victim == requester {
                return true;
            }
            self.stats.deadlocks.fetch_add(1, Ordering::Relaxed);
            if let Some(slot) = Self::withdraw(g, victim) {
                slot.set(SlotState::Deadlock);
            }
        }
    }

    /// `t`'s entry: from the hub (every waiting transaction has one), else
    /// from the registry.
    fn core_in(&self, hub: &Hub, t: TxnId) -> Option<Arc<Core>> {
        hub.txns
            .get(&t)
            .map(|ht| ht.core.clone())
            .or_else(|| self.core_if(t))
    }

    /// `t`'s deadlock weight (0 without an entry).
    fn weight_of(&self, hub: &Hub, t: TxnId) -> usize {
        self.core_in(hub, t).map_or(0, |c| c.weight())
    }

    /// What the deadlock report says about a cycle.
    fn describe(&self, v: &View<'_>, cycle: &[TxnId], victim: TxnId) -> DeadlockReport {
        let mut buf = Vec::new();
        let members = cycle
            .iter()
            .map(|&t| {
                let core = self.core_in(v.hub, t);
                let (waits_for_key, insert) =
                    match v.hub.txns.get(&t).and_then(|ht| ht.waiting_on.as_ref()) {
                        Some(WaitOn::Record(k)) => (k.clone(), false),
                        Some(WaitOn::Insert(k)) => (k.clone(), true),
                        None => (Bytes::new(), false),
                    };
                let mode = if insert {
                    LockMode::Exclusive
                } else {
                    v.entry(&waits_for_key)
                        .and_then(|e| e.waiters.iter().find(|w| w.txn == t).map(|w| w.mode))
                        .unwrap_or(LockMode::Exclusive)
                };
                Self::blockers(v, t, &mut buf);
                DeadlockMember {
                    txn: t,
                    waits_for_key,
                    mode,
                    insert_intention: insert,
                    blocked_by: buf.clone(),
                    locks_held: core.as_ref().map_or(0, |c| c.held.load(Ordering::Relaxed)),
                    undo_entries: core.map_or(0, |c| c.writes.load(Ordering::Relaxed)),
                }
            })
            .collect();
        DeadlockReport {
            at: std::time::SystemTime::now(),
            members,
            victim,
        }
    }

    /// The most recent deadlock this table found, for the `LATEST DETECTED
    /// DEADLOCK` section of the engine status.
    #[must_use]
    pub fn latest_deadlock(&self) -> Option<DeadlockReport> {
        latch(&self.hub).last_deadlock.clone()
    }

    /// The most recent deadlock among `tenant`'s keys (SE1571): what that
    /// tenant's `SHOW ENGINE INNODB STATUS` shows.
    #[must_use]
    pub fn latest_deadlock_of(&self, tenant: u64) -> Option<DeadlockReport> {
        latch(&self.hub).last_by_tenant.get(&tenant).cloned()
    }

    /// The transactions `t`'s pending request waits for.
    fn blockers(v: &View<'_>, t: TxnId, out: &mut Vec<TxnId>) {
        out.clear();
        let key = match v.hub.txns.get(&t).and_then(|ht| ht.waiting_on.as_ref()) {
            None => return,
            Some(WaitOn::Insert(key)) => {
                Self::gap_holders(v.hub, t, key, out);
                return;
            }
            Some(WaitOn::Record(key)) => key,
        };
        let Some(entry) = v.entry(key) else {
            return;
        };
        let Some(pos) = entry.waiters.iter().position(|w| w.txn == t) else {
            return;
        };
        let mode = entry.waiters[pos].mode;
        for (h, m) in &entry.granted {
            if *h != t && !m.compatible(mode) {
                out.push(*h);
            }
        }
        for w in entry.waiters.iter().take(pos) {
            if w.txn != t && !w.mode.compatible(mode) {
                out.push(w.txn);
            }
        }
    }

    /// The transactions of this table that stand for `t`'s transaction:
    /// `t` itself and, for a proxy, every other proxy of the same remote
    /// transaction (one per unit it locks here, SE2032).
    fn siblings(hub: &Hub, t: TxnId) -> Vec<TxnId> {
        match hub.dist.get(&t) {
            Some(Dist::Proxy(g)) => hub
                .dist
                .iter()
                .filter(|(_, d)| matches!(d, Dist::Proxy(r) if r == g))
                .map(|(x, _)| *x)
                .collect(),
            _ => vec![t],
        }
    }

    /// Every wait of `members`, as (waiter, holder) pairs.
    fn edges_from(v: &View<'_>, members: &[TxnId], buf: &mut Vec<TxnId>) -> Vec<(TxnId, TxnId)> {
        let mut out = Vec::new();
        for &m in members {
            Self::blockers(v, m, buf);
            out.extend(buf.iter().map(|&h| (m, h)));
        }
        out
    }

    /// A cycle in the waits-for graph through `start`'s wait, as the list
    /// of its waiting members (including `start`). Proxies of one remote
    /// transaction are one member (SE2032): a transaction that locks two
    /// units led on this node has a proxy for each, and a cycle through it
    /// runs from a wait of one proxy to a lock of the other.
    fn find_cycle(v: &View<'_>, start: TxnId) -> Option<Vec<TxnId>> {
        let home = Self::siblings(v.hub, start);
        let mut visited: HashSet<TxnId> = home.iter().copied().collect();
        let mut buf = Vec::new();
        // (the member's waiter on the edge being followed, its edges, next)
        let mut path: Vec<PathStep> = vec![(start, Self::edges_from(v, &[start], &mut buf), 0)];
        while let Some((at, next, idx)) = path.last_mut() {
            if *idx >= next.len() {
                path.pop();
                continue;
            }
            let (w, b) = next[*idx];
            *idx += 1;
            *at = w;
            if home.contains(&b) {
                return Some(path.iter().map(|(t, _, _)| *t).collect());
            }
            if visited.insert(b) {
                let group = Self::siblings(v.hub, b);
                visited.extend(group.iter().copied());
                let edges = Self::edges_from(v, &group, &mut buf);
                path.push((b, edges, 0));
            }
        }
        None
    }

    // ----- waits ----------------------------------------------------------------

    /// Withdraws whatever request `txn` has queued (record or insert),
    /// granting whoever was behind it. Returns the request's slot.
    fn withdraw(g: &mut All<'_>, txn: TxnId) -> Option<Arc<Slot>> {
        let target = g.hub().txns.get_mut(&txn).and_then(|ht| {
            ht.slot = None;
            ht.waiting_on.take()
        })?;
        match target {
            WaitOn::Record(key) => {
                let All { s, hub } = &mut *g;
                let stripe = &mut *s[stripe_of(&key)];
                let mut slot = None;
                if let Some(entry) = stripe.keys.get_mut(&key)
                    && let Some(pos) = entry.waiters.iter().position(|w| w.txn == txn)
                {
                    slot = entry.waiters.remove(pos).map(|w| w.slot);
                }
                Self::regrant(stripe, hub, &key);
                slot
            }
            WaitOn::Insert(_) => {
                let hub = g.hub();
                hub.inserters
                    .iter()
                    .position(|w| w.txn == txn)
                    .map(|pos| hub.inserters.swap_remove(pos).slot)
            }
        }
    }

    fn drop_if_empty(stripe: &mut Stripe, key: &Bytes) {
        if stripe
            .keys
            .get(key)
            .is_some_and(|e| e.granted.is_empty() && e.waiters.is_empty())
        {
            stripe.keys.remove(key);
        }
    }

    /// Takes `txn`'s grant off `key`'s entry, keeping the exclusive-key
    /// index in step; regrants the key's waiters, or drops the entry when
    /// nothing is left on it.
    fn ungrant(stripe: &mut Stripe, hub: &mut HubLatch<'_>, txn: TxnId, key: &Bytes) {
        // One lookup: the entry found is the one removed (SE1543).
        let std::collections::hash_map::Entry::Occupied(mut found) = stripe.keys.entry(key.clone())
        else {
            return;
        };
        let entry = found.get_mut();
        let mut had_x = false;
        entry.granted.retain(|(t, m)| {
            if *t == txn {
                had_x |= *m == LockMode::Exclusive;
                false
            } else {
                true
            }
        });
        if had_x {
            hub.get().xkeys.remove(key);
        }
        if !entry.waiters.is_empty() {
            Self::regrant(stripe, hub, key);
        } else if entry.granted.is_empty() {
            found.remove();
        }
    }

    /// Grants queued requests on `key` in FIFO order while they are
    /// compatible with what is granted and with earlier waiters.
    fn regrant(stripe: &mut Stripe, hub: &mut HubLatch<'_>, key: &Bytes) {
        let Stripe { keys, txns, .. } = &mut *stripe;
        let Some(entry) = keys.get_mut(key) else {
            return;
        };
        let mut i = 0;
        while i < entry.waiters.len() {
            let w = &entry.waiters[i];
            let ok = entry
                .granted
                .iter()
                .all(|(t, m)| *t == w.txn || m.compatible(w.mode))
                && entry
                    .waiters
                    .iter()
                    .take(i)
                    .all(|e| e.txn == w.txn || e.mode.compatible(w.mode));
            if !ok {
                i += 1;
                continue;
            }
            let Some(w) = entry.waiters.remove(i) else {
                break;
            };
            if let Some(g) = entry.granted.iter_mut().find(|(t, _)| *t == w.txn) {
                g.1 = w.mode;
            } else {
                entry.granted.push((w.txn, w.mode));
                if let Some(tx) = txns.get_mut(&w.txn) {
                    tx.keys.push(key.clone());
                    tx.core.charge(key);
                }
            }
            let h = hub.get();
            if w.mode == LockMode::Exclusive {
                h.xkeys.insert(key.clone(), w.txn);
            }
            if let Some(ht) = h.txns.get_mut(&w.txn) {
                ht.waiting_on = None;
                ht.slot = None;
            }
            w.slot.set(SlotState::Granted);
        }
        Self::drop_if_empty(stripe, key);
    }

    /// Ends a wait that timed out or was abandoned. Returns the outcome
    /// that won the race if the wait had already ended, otherwise withdraws
    /// the request.
    pub(crate) fn cancel_wait(&self, txn: TxnId, slot: &Arc<Slot>) -> WaitOutcome {
        let mut g = self.all();
        match slot.get() {
            SlotState::Granted => return WaitOutcome::Granted,
            SlotState::Deadlock => return WaitOutcome::Deadlock,
            SlotState::Interrupted(why) => return WaitOutcome::Interrupted(why),
            SlotState::Waiting => {}
        }
        // Only this request: the transaction can't have queued another
        // while this one's handle is alive.
        if g.hub()
            .txns
            .get(&txn)
            .and_then(|ht| ht.slot.as_ref())
            .is_some_and(|s| Arc::ptr_eq(s, slot))
        {
            Self::withdraw(&mut g, txn);
        }
        self.stats.timeouts.fetch_add(1, Ordering::Relaxed);
        WaitOutcome::TimedOut
    }

    /// Ends `txn`'s current wait, if it has one, with
    /// [`WaitOutcome::Interrupted`] (`KILL QUERY`, a statement time limit).
    /// Returns whether a wait was ended.
    pub fn interrupt(&self, txn: TxnId, why: Interrupt) -> bool {
        let mut g = self.all();
        match Self::withdraw(&mut g, txn) {
            Some(slot) => {
                slot.set(SlotState::Interrupted(why));
                true
            }
            None => false,
        }
    }

    // ----- release ----------------------------------------------------------------

    /// Releases one record lock (READ COMMITTED's unlock of a row that
    /// failed the `WHERE`).
    pub fn unlock(&self, txn: TxnId, key: &Bytes) {
        let mut s = latch(&self.stripes[stripe_of(key)]);
        let mut hub = HubLatch::new(&self.hub);
        // The row being unlocked is nearly always the last one locked.
        if let Some(tx) = s.txns.get_mut(&txn)
            && let Some(pos) = tx.keys.iter().rposition(|k| k == key)
        {
            tx.keys.swap_remove(pos);
            tx.core.free(1, key.len());
        }
        Self::ungrant(&mut s, &mut hub, txn, key);
    }

    /// Turns `txn`'s X lock on `key` into an S lock, granting waiters that
    /// are compatible with it. An insert that finds its key already present
    /// keeps only a shared lock on it.
    pub fn downgrade(&self, txn: TxnId, key: &Bytes) {
        let mut s = latch(&self.stripes[stripe_of(key)]);
        let mut hub = HubLatch::new(&self.hub);
        if let Some(entry) = s.keys.get_mut(key)
            && let Some(g) = entry.granted.iter_mut().find(|(t, _)| *t == txn)
        {
            if g.1 == LockMode::Exclusive {
                hub.get().xkeys.remove(key);
            }
            g.1 = LockMode::Shared;
        }
        Self::regrant(&mut s, &mut hub, key);
    }

    /// Releases every lock `txn` holds and withdraws any request it has
    /// queued (commit, rollback, deadlock victim). Without a wait queued,
    /// its keys go a stripe at a time; a request that doesn't wait and
    /// meets it on a stripe not freed yet waits for the rest ([`Core`]'s
    /// `releasing`, SE2403).
    pub fn release_all(&self, txn: TxnId) {
        let Some(core) = self.core_if(txn) else {
            self.forget(txn);
            return;
        };
        let mut had_gaps = false;
        if core.in_hub.load(Ordering::Acquire) {
            let mut hub = latch(&self.hub);
            if hub.txns.get(&txn).is_some_and(|ht| ht.waiting_on.is_some()) {
                drop(hub);
                let mut g = self.all();
                self.release_waiting(&mut g, txn, &core);
                return;
            }
            had_gaps = self.drop_gaps(&mut hub, txn);
            if hub.txns.remove(&txn).is_some() {
                core.in_hub.store(false, Ordering::Release);
            }
        }
        let mask = core.stripes.swap(0, Ordering::AcqRel);
        core.releasing.store(true, Ordering::Release);
        for (si, stripe) in self.stripes.iter().enumerate() {
            if mask & (1 << si) == 0 {
                continue;
            }
            let mut s = latch(stripe);
            let Some(tx) = s.txns.remove(&txn) else {
                continue;
            };
            let mut hub = HubLatch::new(&self.hub);
            for key in &tx.keys {
                Self::ungrant(&mut s, &mut hub, txn, key);
            }
        }
        core.released.store(true, Ordering::Release);
        if had_gaps {
            Self::recheck_inserters(&mut latch(&self.hub));
        }
        latch(&self.registry[shard_of(txn)]).remove(&txn);
        self.forget(txn);
    }

    /// [`LockTable::release_all`] of a transaction with a wait queued, with
    /// every stripe and the hub held.
    fn release_waiting(&self, g: &mut All<'_>, txn: TxnId, core: &Arc<Core>) {
        Self::withdraw(g, txn);
        let had_gaps = self.drop_gaps(g.hub(), txn);
        if g.hub().txns.remove(&txn).is_some() {
            core.in_hub.store(false, Ordering::Release);
        }
        let mask = core.stripes.swap(0, Ordering::AcqRel);
        let All { s, hub } = &mut *g;
        for (si, stripe) in s.iter_mut().enumerate() {
            if mask & (1 << si) == 0 {
                continue;
            }
            let Some(tx) = stripe.txns.remove(&txn) else {
                continue;
            };
            for key in &tx.keys {
                Self::ungrant(stripe, hub, txn, key);
            }
        }
        if had_gaps {
            Self::recheck_inserters(g.hub());
        }
        latch(&self.registry[shard_of(txn)]).remove(&txn);
        let hub = g.hub();
        if hub.doomed.remove(&txn).is_some() {
            self.doomed.fetch_sub(1, Ordering::AcqRel);
        }
        if hub.dist.remove(&txn).is_some() {
            self.dist.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Drops `txn` from the doomed and distributed sets, once it holds
    /// nothing here.
    fn forget(&self, txn: TxnId) {
        if self.doomed.load(Ordering::Acquire) == 0 && self.dist.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut hub = latch(&self.hub);
        if hub.doomed.remove(&txn).is_some() {
            self.doomed.fetch_sub(1, Ordering::AcqRel);
        }
        if hub.dist.remove(&txn).is_some() {
            self.dist.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Releases `txn`'s gap locks and shared record locks, keeping its
    /// exclusive record locks: what `XA PREPARE` does, so a prepared
    /// transaction never blocks an insert or a reader's shared lock.
    pub fn release_shared_and_gaps(&self, txn: TxnId) {
        let Some(core) = self.core_if(txn) else {
            return;
        };
        let had_gaps =
            core.in_hub.load(Ordering::Acquire) && self.drop_gaps(&mut latch(&self.hub), txn);
        let mask = core.stripes.load(Ordering::Acquire);
        for (si, stripe) in self.stripes.iter().enumerate() {
            if mask & (1 << si) == 0 {
                continue;
            }
            let mut s = latch(stripe);
            let mut shared = Vec::new();
            let Stripe { keys, txns, .. } = &mut *s;
            if let Some(tx) = txns.get_mut(&txn) {
                let mut bytes = 0;
                tx.keys.retain(|k| {
                    let only_shared = keys.get(k).is_some_and(|e| {
                        e.granted
                            .iter()
                            .any(|(t, m)| *t == txn && *m == LockMode::Shared)
                    });
                    if only_shared {
                        bytes += k.len();
                        shared.push(k.clone());
                    }
                    !only_shared
                });
                tx.core.free(shared.len(), bytes);
            }
            let mut hub = HubLatch::new(&self.hub);
            for key in &shared {
                Self::ungrant(&mut s, &mut hub, txn, key);
            }
        }
        if had_gaps {
            Self::recheck_inserters(&mut latch(&self.hub));
        }
    }

    // ----- inspection ---------------------------------------------------------------

    /// Number of record locks `txn` holds.
    #[must_use]
    pub fn held_by(&self, txn: TxnId) -> usize {
        self.core_if(txn)
            .map_or(0, |c| c.held.load(Ordering::Relaxed))
    }

    /// The exclusive record locks `txn` holds, in key order.
    #[must_use]
    pub fn exclusive_keys(&self, txn: TxnId) -> Vec<Bytes> {
        let g = self.all();
        let mut out: Vec<Bytes> = Vec::new();
        for s in &g.s {
            if let Some(tx) = s.txns.get(&txn) {
                out.extend(
                    tx.keys
                        .iter()
                        .filter(|k| {
                            s.keys.get(*k).is_some_and(|e| {
                                e.granted
                                    .iter()
                                    .any(|(t, m)| *t == txn && *m == LockMode::Exclusive)
                            })
                        })
                        .cloned(),
                );
            }
        }
        out.sort_unstable();
        out
    }

    /// Lock memory charged to `txn`, in bytes.
    #[must_use]
    pub fn bytes_held_by(&self, txn: TxnId) -> usize {
        self.core_if(txn)
            .map_or(0, |c| c.bytes.load(Ordering::Relaxed))
    }

    /// The mode `txn` holds on `key`, if any.
    #[must_use]
    pub fn mode_held(&self, txn: TxnId, key: &[u8]) -> Option<LockMode> {
        latch(&self.stripes[stripe_of(key)])
            .keys
            .get(key)
            .and_then(|e| e.granted.iter().find(|(t, _)| *t == txn).map(|(_, m)| *m))
    }

    /// Whether a gap lock of `txn` covers `key`: another transaction's
    /// insert of `key` would wait for `txn`.
    #[must_use]
    pub fn gap_covers(&self, txn: TxnId, key: &Bytes) -> bool {
        let hub = latch(&self.hub);
        let p = Pos::at(key.clone());
        let own = gaps::bucket_of_key(key).and_then(|b| hub.gaps.get(b));
        let wide = hub.gaps.get(&b""[..]);
        [own, wide]
            .into_iter()
            .flatten()
            .any(|sets| sets.get(&txn).is_some_and(|gs| gs.covers(&p)))
    }

    /// The merged gap intervals `txn` holds, over every index.
    #[must_use]
    pub fn gaps_held_by(&self, txn: TxnId) -> Vec<(Pos, Pos)> {
        let hub = latch(&self.hub);
        let mut out: Vec<(Pos, Pos)> = hub
            .gaps
            .values()
            .filter_map(|sets| sets.get(&txn))
            .flat_map(|gs| gs.intervals().map(|(l, h)| (l.clone(), h.clone())))
            .collect();
        out.sort_unstable();
        out
    }

    /// Keys with any record lock or waiter (for leak checks in tests).
    #[must_use]
    pub fn key_count(&self) -> usize {
        self.all().s.iter().map(|s| s.keys.len()).sum()
    }

    /// Gap intervals held by all transactions, plus waiting inserts (for
    /// leak checks in tests).
    #[must_use]
    pub fn gap_count(&self) -> usize {
        let hub = latch(&self.hub);
        hub.gaps
            .values()
            .flat_map(|sets| sets.values())
            .map(GapSet::len)
            .sum::<usize>()
            + hub.inserters.len()
    }

    /// The current waits-for edges, `(waiter, holder)`. Distribution's
    /// cross-unit detector consumes these.
    #[must_use]
    pub fn waits_for(&self) -> Vec<(TxnId, TxnId)> {
        let mut g = self.all();
        let v = g.view();
        let mut out = Vec::new();
        let mut buf = Vec::new();
        for (&t, ht) in &v.hub.txns {
            if ht.waiting_on.is_some() {
                Self::blockers(&v, t, &mut buf);
                out.extend(buf.iter().map(|&h| (t, h)));
            }
        }
        out
    }

    // ----- deadlocks across nodes (SE43) ---------------------------------------

    /// Sets this node's id, which names the transactions coordinated here
    /// in [`GlobalTxn`]s.
    pub fn set_node(&self, node: u64) {
        self.node.store(node, Ordering::Release);
    }

    /// This node's id in [`GlobalTxn`]s.
    #[must_use]
    pub fn node(&self) -> u64 {
        self.node.load(Ordering::Acquire)
    }

    /// Marks `txn` as having a part on another node. `remote` is the
    /// identity of the transaction a proxy stands for (coordinated on
    /// another node, its locks here taken on its behalf); `None` for a
    /// transaction coordinated here that holds or waits for locks
    /// elsewhere. Its waits, and the waits for it, are reported to the
    /// detector across nodes from then on, until [`LockTable::release_all`].
    pub fn mark_distributed(&self, txn: TxnId, remote: Option<GlobalTxn>) {
        let mut hub = latch(&self.hub);
        if hub.dist.contains_key(&txn) {
            return;
        }
        // A local transaction keeps the start it has (its first lock here),
        // or takes now: its identity doesn't change once others may name
        // it.
        let d = match remote {
            Some(g) => Dist::Proxy(g),
            None => Dist::Local {
                start_ms: self
                    .core_if(txn)
                    .map_or_else(|| self.now_ms(), |c| c.start_ms),
            },
        };
        hub.dist.insert(txn, d);
        self.dist.fetch_add(1, Ordering::AcqRel);
    }

    /// Whether any transaction here has a part on another node (one atomic
    /// read).
    #[must_use]
    pub fn has_distributed(&self) -> bool {
        self.dist.load(Ordering::Acquire) != 0
    }

    /// `t`'s cluster-wide identity: a proxy's remote transaction, or the
    /// local transaction with this node and its first lock's time.
    fn global_of(&self, hub: &Hub, t: TxnId) -> GlobalTxn {
        let start_ms = match hub.dist.get(&t) {
            Some(Dist::Proxy(g)) => return *g,
            Some(Dist::Local { start_ms }) => *start_ms,
            None => self.core_in(hub, t).map_or(0, |c| c.start_ms),
        };
        GlobalTxn {
            node: self.node(),
            id: t,
            start: crate::keys::Ts::from_parts(start_ms, 0),
        }
    }

    /// The local transactions `g` names here: the proxies standing for it
    /// (one per unit it locks here, SE2032), or the transaction itself
    /// when it is coordinated here.
    fn locals_of(&self, hub: &Hub, g: &GlobalTxn) -> Vec<TxnId> {
        let mut out: Vec<TxnId> = hub
            .dist
            .iter()
            .filter(|(_, d)| matches!(d, Dist::Proxy(r) if r == g))
            .map(|(t, _)| *t)
            .collect();
        if out.is_empty() {
            let here = self.core_if(g.id).is_some()
                || matches!(hub.dist.get(&g.id), Some(Dist::Local { .. }));
            if g.node == self.node() && here {
                out.push(g.id);
            }
        }
        out
    }

    /// The cluster-wide identity of `txn` here (see [`GlobalTxn`]).
    #[must_use]
    pub fn global(&self, txn: TxnId) -> GlobalTxn {
        let hub = latch(&self.hub);
        self.global_of(&hub, txn)
    }

    /// The wait-for edges the detector across nodes needs from this table:
    /// while any transaction here has a part on another node, every wait
    /// older than `min_age`, record and insert-intention waits alike. Not
    /// only the waits that touch such a transaction: a cycle across nodes
    /// can run through a chain of transactions that never left this node
    /// (a local transaction waiting for another that waits for a proxy),
    /// and without those links no detector sees the cycle. A cycle made
    /// only of this table's waits is still this table's (broken when its
    /// last wait queues); the detector leaves it alone. With no
    /// distributed transaction here this is one atomic read.
    #[must_use]
    pub fn remote_edges(&self, min_age: Duration) -> Vec<WaitEdge> {
        if !self.has_distributed() {
            return Vec::new();
        }
        let age = u64::try_from(min_age.as_millis()).unwrap_or(u64::MAX);
        let now = self.now_ms();
        let mut g = self.all();
        let v = g.view();
        let mut out = Vec::new();
        let mut buf = Vec::new();
        for (&t, ht) in &v.hub.txns {
            let Some(on) = &ht.waiting_on else {
                continue;
            };
            if now.saturating_sub(ht.since_ms) < age {
                continue;
            }
            Self::blockers(&v, t, &mut buf);
            let (key, insert) = match on {
                WaitOn::Record(k) => (k.clone(), false),
                WaitOn::Insert(k) => (k.clone(), true),
            };
            for &h in &buf {
                out.push(WaitEdge {
                    waiter: self.global_of(v.hub, t),
                    holder: self.global_of(v.hub, h),
                    key: key.clone(),
                    insert,
                    since_ms: ht.since_ms,
                });
            }
        }
        out
    }

    /// Whether `waiter` still waits here for `holder` (the detector's check
    /// before it aborts anyone: a stale edge must not cost a transaction
    /// outside a real cycle).
    #[must_use]
    pub fn confirm_wait(&self, waiter: &GlobalTxn, holder: &GlobalTxn) -> bool {
        let mut g = self.all();
        let v = g.view();
        let mut buf = Vec::new();
        self.locals_of(v.hub, waiter).into_iter().any(|w| {
            Self::blockers(&v, w, &mut buf);
            buf.iter().any(|&h| self.global_of(v.hub, h) == *holder)
        })
    }

    /// The detector across nodes chose `victim`: a wait it has here ends
    /// with a deadlock (1213), whatever is queued behind it is granted; one
    /// coordinated here that isn't waiting is doomed, so its next lock
    /// request, wait or commit fails with 1213. A transaction past its
    /// commit point holds no wait and is never doomed by this.
    pub fn abort_cross_node(&self, victim: &GlobalTxn) -> CrossAbort {
        let mut g = self.all();
        let locals = self.locals_of(g.hub(), victim);
        let Some(&t) = locals.first() else {
            return CrossAbort::NotHere;
        };
        // The proxy that waits, of those standing for it here.
        if let Some(slot) = locals.iter().find_map(|&x| Self::withdraw(&mut g, x)) {
            self.stats
                .cross_node_deadlocks
                .fetch_add(1, Ordering::Relaxed);
            slot.set(SlotState::Deadlock);
            return CrossAbort::WaitEnded;
        }
        let hub = g.hub();
        if victim.node == self.node() && !matches!(hub.dist.get(&t), Some(Dist::Proxy(_))) {
            if hub.doomed.insert(t, Doom::Deadlock).is_none() {
                self.doomed.fetch_add(1, Ordering::AcqRel);
            }
            self.stats
                .cross_node_deadlocks
                .fetch_add(1, Ordering::Relaxed);
            return CrossAbort::Doomed;
        }
        CrossAbort::NotHere
    }

    /// Whether `txn` has participants on several units: it has a part on
    /// another node, or it holds a record lock on a unit other than `key`'s
    /// (`unit_of` maps a key to its unit). Read on a wait only, to cap
    /// `innodb_lock_wait_timeout` (SE43's backstop); stops at the first
    /// lock on another unit.
    pub fn spans_units(&self, txn: TxnId, key: &[u8], unit_of: impl Fn(&[u8]) -> u64) -> bool {
        let mut g = self.all();
        let v = g.view();
        if v.hub.dist.contains_key(&txn) {
            return true;
        }
        let unit = unit_of(key);
        v.s.iter().any(|st| {
            st.txns
                .get(&txn)
                .is_some_and(|tx| tx.keys.iter().any(|k| unit_of(k) != unit))
        })
    }

    /// Records time spent waiting.
    pub(crate) fn note_wait(&self, waited: Duration) {
        self.stats.wait_micros.fetch_add(
            u64::try_from(waited.as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

#[cfg(test)]
mod tests;
