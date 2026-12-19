//! A transaction: snapshot reads, locking (current) reads, buffered writes,
//! statement and savepoint rollback, and commit with a durability ticket.

use std::cmp::Ordering as CmpOrdering;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::{Result, SprigError};

use super::durable::DurableTicket;
use super::errors;
use super::hlc::Ts;
use super::mvcc::{self, VersionScan};
use super::participant::{LockOp, LockReply, PartError, PartRef, SCAN_PAGE_ROWS, UnitParticipant};
use super::remote::{ReadAt, ReadOutcome, RemoteRead, RemoteScan, RemoteUnit, Uncertain};
use super::write_set::{Mark, WriteSet};
use super::{CommitPath, Dir, Isolation, Persona, ReadMode, TxnOptions, TxnShared};
use crate::Engine;
use crate::keys::{self, KeyRange};
use crate::locks::{
    Acquire, GapAcquire, Interrupt, LockMode, LockTable, Pos, TxnId, Wait, WaitOutcome,
};
use crate::log::Ticket;
use crate::store::{Cf, Read, SortedStore};

/// A locking read or write request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockRequest {
    /// S or X.
    pub mode: LockMode,
    /// The wait policy.
    pub wait: Wait,
    /// Apply MariaDB's snapshot-isolation check (1020). True for locking
    /// accesses to primary-key rows; false for secondary entries and blind
    /// single-command writes.
    pub check_snapshot: bool,
}

impl LockRequest {
    /// `FOR UPDATE` / DML on a primary-key row.
    #[must_use]
    pub const fn for_update() -> Self {
        Self {
            mode: LockMode::Exclusive,
            wait: Wait::Block,
            check_snapshot: true,
        }
    }

    /// `FOR SHARE` on a primary-key row.
    #[must_use]
    pub const fn for_share() -> Self {
        Self {
            mode: LockMode::Shared,
            wait: Wait::Block,
            check_snapshot: true,
        }
    }

    /// An exclusive lock for a write that reads nothing (Redis `SET`,
    /// secondary index entries).
    #[must_use]
    pub const fn write() -> Self {
        Self {
            mode: LockMode::Exclusive,
            wait: Wait::Block,
            check_snapshot: false,
        }
    }

    /// The same request with another wait policy.
    #[must_use]
    pub const fn with_wait(mut self, wait: Wait) -> Self {
        self.wait = wait;
        self
    }

    /// The request a [`ReadMode`] stands for; `None` for a plain read.
    #[must_use]
    pub const fn for_mode(mode: ReadMode) -> Option<Self> {
        match mode {
            ReadMode::Snapshot => None,
            ReadMode::ForShare => Some(Self::for_share()),
            ReadMode::ForUpdate => Some(Self::for_update()),
            ReadMode::NoWait => Some(Self::for_update().with_wait(Wait::NoWait)),
        }
    }
}

/// The result of a locking read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Locked {
    /// The row's latest committed value (or this transaction's own), now
    /// locked. `None`: the key is absent.
    Row(Option<Bytes>),
    /// `SKIP LOCKED` skipped it.
    Skipped,
}

/// How an insert locks its key ([`Txn::lock_insert`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InsertLock {
    dup: LockMode,
    wait: Wait,
    check_snapshot: bool,
}

impl InsertLock {
    /// A plain `INSERT`: if the key is already there, the duplicate check
    /// keeps a shared lock on it.
    #[must_use]
    pub const fn insert() -> Self {
        Self {
            dup: LockMode::Shared,
            wait: Wait::Block,
            check_snapshot: false,
        }
    }

    /// `REPLACE`, `INSERT … ON DUPLICATE KEY UPDATE`, `LOAD DATA … REPLACE`:
    /// an existing row is locked exclusively, because the statement goes on
    /// to change it.
    #[must_use]
    pub const fn replace() -> Self {
        Self {
            dup: LockMode::Exclusive,
            wait: Wait::Block,
            check_snapshot: false,
        }
    }

    /// The duplicate check's lock, the wait and the snapshot check (S2's
    /// wire form).
    #[must_use]
    pub const fn parts(self) -> (LockMode, Wait, bool) {
        (self.dup, self.wait, self.check_snapshot)
    }

    /// [`InsertLock::parts`] back.
    #[must_use]
    pub const fn from_parts(dup: LockMode, wait: Wait, check_snapshot: bool) -> Self {
        Self {
            dup,
            wait,
            check_snapshot,
        }
    }

    /// The same request with another wait policy (`SKIP LOCKED` is treated
    /// as `NOWAIT`: an insert can't skip its own row).
    #[must_use]
    pub const fn with_wait(mut self, wait: Wait) -> Self {
        self.wait = wait;
        self
    }

    /// Also apply MariaDB's snapshot-isolation check (1020) to the row the
    /// duplicate check finds.
    #[must_use]
    pub const fn with_snapshot_check(mut self) -> Self {
        self.check_snapshot = true;
        self
    }
}

/// What [`Txn::lock_insert`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InsertProbe {
    /// The key is absent. The transaction holds its exclusive lock and no
    /// other transaction's gap lock covers it: the caller may `put`.
    Free,
    /// The key is present with this value (1062 for a plain insert). The
    /// duplicate check's lock stays until the transaction ends.
    Exists(Bytes),
}

/// Ends a transaction's lock wait from another thread (`KILL QUERY`, a
/// statement time limit). Get one from [`Txn::interrupt_handle`].
#[derive(Debug, Clone)]
pub struct InterruptHandle {
    flag: Arc<AtomicU8>,
    locks: Arc<LockTable>,
    txn: TxnId,
}

impl InterruptHandle {
    /// Interrupts the transaction's current statement: a lock wait in
    /// progress ends now, and any lock request the statement makes later
    /// fails at once. The statement is rolled back (1317; for a time limit
    /// 1969 on MariaDB, 3024 on MySQL); the transaction stays open with its
    /// locks. The next [`Txn::begin_statement`] clears the interrupt.
    pub fn interrupt(&self, why: Interrupt) {
        let code = match why {
            Interrupt::Kill => 1,
            Interrupt::StatementTimeout => 2,
        };
        self.flag.store(code, Ordering::Release);
        self.locks.interrupt(self.txn, why);
    }
}

/// Why core ended a transaction on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortReason {
    /// Deadlock victim (1213).
    Deadlock,
    /// Lock wait timeout with `innodb_rollback_on_timeout` (1205).
    Timeout {
        /// Always true here: without the setting a timeout ends only the
        /// statement.
        rollback_on_timeout: bool,
    },
    /// Snapshot-isolation conflict (1020).
    CheckRead,
    /// Lock memory exhausted (1206).
    LockTableFull,
    /// The log refused the commit or failed; reported as 1213.
    LeaderChange,
    /// A read of a shard on its leader elsewhere met a version inside the
    /// view's uncertainty window, and the statement couldn't restart (an
    /// earlier statement read at the view, or its rows had gone to the
    /// client); reported as 1213 (SE1613).
    Uncertain,
    /// A split's or merge's cutover moved rows of an object it had locked
    /// or written; reported as 39424 (SE2140).
    MapChanged,
}

/// What the protocol layer needs for OK-packet status flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnState {
    /// Still open.
    pub is_open: bool,
    /// Has buffered writes.
    pub has_writes: bool,
    /// Declared read-only.
    pub read_only: bool,
    /// Set when core rolled the transaction back by itself.
    pub aborted_by: Option<AbortReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Active,
    Aborted(AbortReason),
    Done,
}

/// A savepoint (`SAVEPOINT s`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Savepoint(Mark, usize);

/// A queued commit: answer the client only once it is durable.
#[derive(Debug, Clone)]
pub struct CommitTicket {
    cts: Option<Ts>,
    token: Ts,
    ticket: DurableTicket,
    /// Entries queued after the ones the reply waits for (a commit across
    /// units resolving its participants on a log that needs waits).
    later: DurableTicket,
}

impl CommitTicket {
    pub(super) fn new(cts: Option<Ts>, token: Ts, ticket: DurableTicket) -> Self {
        Self {
            cts,
            token,
            ticket,
            later: DurableTicket::Ready,
        }
    }

    /// The commit timestamp, or, for a transaction that wrote nothing, the
    /// timestamp of everything it could see (a causal token either way).
    #[must_use]
    pub fn cts(&self) -> Ts {
        self.cts.unwrap_or(self.token)
    }

    /// The commit timestamp, if the transaction wrote.
    #[must_use]
    pub fn commit_ts(&self) -> Option<Ts> {
        self.cts
    }

    /// The commit log's ticket: the transaction's own entry (across units:
    /// the entry carrying its notes, else its first unit's), or the entry
    /// of the newest pending version it read.
    #[must_use]
    pub fn log_ticket(&self) -> Option<&Ticket> {
        self.ticket.first_log()
    }

    /// The commit's log ticket on `unit`, if it wrote there.
    #[must_use]
    pub fn log_ticket_of(&self, unit: u64) -> Option<&Ticket> {
        self.ticket.log_of(unit).or_else(|| self.later.log_of(unit))
    }

    /// What the reply waits for.
    #[must_use]
    pub fn durable_ticket(&self) -> &DurableTicket {
        &self.ticket
    }

    /// Whether the client may be answered now.
    #[must_use]
    pub fn is_durable(&self) -> bool {
        self.ticket.is_durable()
    }

    /// Blocks until the client may be answered.
    ///
    /// # Errors
    /// The log failed first (1213): the commit is lost.
    pub fn wait(&self) -> Result<()> {
        let _engine = sprig_common::telemetry::engine::call();
        self.ticket.wait()
    }

    /// The async form of [`CommitTicket::wait`].
    ///
    /// # Errors
    /// As for [`CommitTicket::wait`].
    pub async fn wait_async(&self) -> Result<()> {
        let _engine = sprig_common::telemetry::engine::call();
        self.ticket.wait_async().await
    }
}

/// Whether a wait parks the task (sessions on the runtime) or the thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    Async,
    Blocking,
}

/// Runs a future built with [`How::Blocking`]. Such a future does all its
/// waiting on the calling thread and never yields, so one poll finishes it.
fn run_now<F: Future>(f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
        std::thread::yield_now();
    }
}

/// A granted record lock request.
#[derive(Debug, Clone, Copy)]
struct Grant {
    /// The transaction held no lock on the key before this request.
    new: bool,
    /// The request had to wait.
    waited: bool,
}

/// A key the locking scan saw in the latest state.
struct Seen {
    key: Bytes,
    /// The version's commit timestamp; `None` for the transaction's own
    /// write.
    ts: Option<Ts>,
    /// `None`: deleted (reported only when the caller asks for deletes).
    value: Option<Bytes>,
}

/// A row filter for locking scans: `(key, value) → keep`.
type RowPred<'a> = &'a mut (dyn FnMut(&[u8], &[u8]) -> bool + Send);

/// Rows a locking scan reads per round.
const SCAN_CHUNK: usize = 256;

/// The store bound that stands for the place `p`: as a range's inclusive
/// start, the range begins at `p`; as its exclusive end, it stops there.
/// `None`: after every key.
///
/// "At `k`" is `k` itself, which sorts before every stored version of `k`
/// (`k | !ts`). "Just after `k`" must sort after all of them and before
/// the next logical key: `k` followed by more `0xFF` bytes than a version
/// suffix has. Logical keys are prefix-free, so no other key starts with
/// `k` and none can fall in between.
fn bound(p: &Pos) -> Option<Vec<u8>> {
    match p {
        Pos::Key(k, false) => Some(k.to_vec()),
        Pos::Key(k, true) => {
            let mut v = Vec::with_capacity(k.len() + keys::VERSION_LEN + 1);
            v.extend_from_slice(k);
            v.resize(k.len() + keys::VERSION_LEN + 1, 0xFF);
            Some(v)
        }
        Pos::End => None,
    }
}

/// The keys between two places; `None` when there are none.
fn range_between(lo: &Pos, hi: &Pos) -> Option<KeyRange> {
    if lo >= hi {
        return None;
    }
    let start = bound(lo)?;
    let end = bound(hi);
    if end.as_ref().is_some_and(|e| *e <= start) {
        return None;
    }
    Some(KeyRange { start, end })
}

/// A key's newest version at a view, with its timestamp (`None`: no
/// version; a `None` value: a delete).
pub(crate) type VersionAt = Option<(Ts, Option<Bytes>)>;

/// [`Txn`]'s `own` bit: a snapshot read's result went back (SE2260).
const SERVED: u8 = 1;
/// [`Txn`]'s `own` bit: the transaction runs statements (SE2260).
const STATEMENTS: u8 = 2;

/// One transaction on one unit.
// Independent per-transaction flags (follower reads, remote reads, pinned,
// block-cache fill).
#[allow(clippy::struct_excessive_bools)]
pub struct Txn {
    pub(super) path: Arc<dyn CommitPath>,
    pub(super) id: TxnId,
    pub(super) opts: TxnOptions,
    pub(super) writes: WriteSet,
    weight: Arc<AtomicUsize>,
    /// The open read view, if any.
    view: Option<Ts>,
    stmt_mark: Mark,
    /// The newest pending version this transaction read.
    pub(super) dep: DurableTicket,
    /// Keys this transaction holds exclusively. The number is the statement
    /// (`stmt_seq`) in which an insert of the key passed its check against
    /// other transactions' gap locks; 0 if none did. Only the same
    /// statement's `put` may rely on it.
    xlocked: HashMap<Bytes, u32>,
    /// Counts statements, from 1.
    stmt_seq: u32,
    /// READ COMMITTED: record locks the current statement was the first to
    /// take, which [`Txn::unlock`] may give back.
    stmt_fresh: Vec<Bytes>,
    /// Keys on which an insert put this transaction's first lock, each with
    /// the undo position the insert started at. When a statement rollback or
    /// `ROLLBACK TO SAVEPOINT` undoes the insert, the key's lock goes the
    /// way the persona's server lets it go (see [`Txn::undo_insert_locks`]).
    inserted: Vec<(Mark, Bytes)>,
    /// Set by an [`InterruptHandle`]: 0 none, 1 killed, 2 time limit.
    interrupt: Arc<AtomicU8>,
    phase: Phase,
    /// Log notes and plain store writes the commit carries
    /// ([`Txn::add_note`], [`Txn::add_plain_put`]).
    notes: Vec<Extra>,
    /// `notes.len()` when the current statement started.
    stmt_notes: usize,
    /// Whether reads may land on a replica that doesn't lead their unit
    /// (a replicated engine).
    follows: bool,
    /// Units this read view has already caught up on (see
    /// [`Txn::follow`]), each with this node's leader epoch of it then (0:
    /// not led here). A unit read while led here whose epoch changes ends
    /// the transaction at its next read ([`Txn::check_led`], SE1611).
    followed: Vec<(u64, u64)>,
    /// The engine's count of leadership changes on this node when the
    /// epochs in `followed` were last known current: while it is unchanged,
    /// [`Txn::check_led`] costs one atomic load.
    lead_seen: u64,
    /// Whether snapshot reads of shards led on other nodes go to their
    /// leaders (`super::remote`, S3): the engine's switch when the
    /// transaction began, on a replicated engine, below SERIALIZABLE.
    remote_on: bool,
    /// Keys are taken as given, never placed by a shard map: a reference
    /// job's copy writing a table's rows home while its map still places
    /// them in the reference unit (SE2560, [`Txn::set_unplaced`]).
    unplaced: bool,
    /// Units this read view reads on their leaders elsewhere.
    pub(super) remote: Vec<RemoteUnit>,
    /// With `remote_on`: the open view's uncertainty limit (SE1612), taken
    /// when the view opens; `Ts(0)` without a view.
    limit: Ts,
    /// With `remote_on`: the statement (`stmt_seq`) that first read at the
    /// open view; 0: none yet. A statement may restart after an uncertainty
    /// conflict only while no earlier one read at the view (SE1613).
    view_read: u32,
    /// An uncertainty conflict the current statement may restart from
    /// ([`Txn::restart_statement`]): the view moves up to it. Left pending
    /// (the caller sent rows, or didn't restart), the transaction ends with
    /// 1213 at the statement's rollback, the next statement or the commit.
    restart_at: Option<Ts>,
    /// Restarts of the current statement ([`MAX_UNCERTAIN_RESTARTS`]).
    restarts: u32,
    /// What stops a read restarting itself ([`Txn::own_restart`], SE2260),
    /// as bits (one byte, so the transaction doesn't grow): [`SERVED`], a
    /// snapshot read's result went back to the caller; [`STATEMENTS`],
    /// [`Txn::begin_statement`] was called (the caller restarts its
    /// statements itself, SE1613).
    own: u8,
    /// A read-only transaction pinned at one timestamp
    /// (`Engine::begin_at`): writes and locks are refused.
    pinned: bool,
    /// The write set's bytes held from the engine's transaction pool, in
    /// [`CHARGE_CHUNK`] steps (SE446).
    charge: Option<crate::budget::Permit>,
    /// The statement (`stmt_seq`) whose first write passed the node's write
    /// admission (SE900); 0: none yet.
    admitted_seq: u32,
    /// Record locks this transaction made (roughly: those given back early
    /// are taken off), for the charge of what the lock table holds for it
    /// (SE1112).
    locks_made: usize,
    /// Whether its scans put the blocks they read from disk into the block
    /// cache ([`Txn::set_fill_cache`]).
    fill_cache: bool,
    /// S2: whether locks and writes of shard units led on other nodes go
    /// to their leaders' participants (`replication.remote_participant`
    /// when the transaction began, on a replicated engine).
    part_on: bool,
    /// The tenant's own unit stays on this node's copy even with sessions
    /// on any node ([`Txn::keep_home_here`]).
    home_here: bool,
    /// S2: the units it locks through a participant on their leader.
    pub(super) parts: Vec<PartUnit>,
    /// S2: units looked at that aren't served by a participant.
    no_parts: Vec<u64>,
    /// S2: its identity across the cluster, once it has a part elsewhere.
    gtxn: Option<crate::locks::GlobalTxn>,
    /// Per object of a tenant `(tenant, object, epoch)`: the epoch of the
    /// shard map its first lock or write of the object's rows was placed
    /// under (0: not sharded then). Locks are on physical keys, so a lock
    /// taken before a split's or merge's cutover moved the row doesn't
    /// meet one taken after it in the row's new shard: a transaction that
    /// locked or wrote under one map and then locks or writes under
    /// another ends with 39424 instead (SE2140). It also ends with 39424
    /// when it would see anything newer than such a cutover while it holds
    /// those locks (SE2190). Boxed: one word in every transaction (futures
    /// holding a transaction sit near clippy's `large_futures` bound).
    maps: Option<Box<Maps>>,
}

/// What a transaction knows of the shard maps its locks and writes were
/// placed under ([`Txn::hold_map`]).
#[derive(Debug, Default)]
struct Maps {
    /// `(tenant, object, epoch)` per object.
    held: Vec<(u64, u32, u64)>,
    /// `(tenant, object, shard)` per shard unit the transaction locked or
    /// wrote the object's keys in by name (a placed key); shard 0 for a
    /// key placed by the object's map (any shard the map names). A commit
    /// holds back only the cutovers of jobs that may move such rows
    /// ([`CommitPath::hold_cutovers`]).
    places: Vec<(u64, u32, u32)>,
    /// The path's map count ([`CommitPath::map_gen`]) when `held` was last
    /// found current.
    changes: Option<u64>,
    /// The read view `held` was last found current with: a view opened
    /// later may see commits made after a cutover.
    view: Option<Ts>,
}

/// A unit led by another node that a transaction locks through the
/// participant on the unit's leader (S2).
pub(super) struct PartUnit {
    pub(super) unit: u64,
    pub(super) handle: Arc<dyn UnitParticipant>,
    /// A request reached its proxy.
    pub(super) opened: bool,
}

/// A share [`Txn::adopt_parts`] takes: the unit, its participant and its
/// writes.
pub(super) type Adopted = (u64, Arc<dyn UnitParticipant>, Vec<(Bytes, Option<Bytes>)>);

/// `xlocked`'s mark for a key whose row existed when a participant locked
/// it: a later write in any statement needs no insert check there.
const PART_EXISTS: u32 = u32::MAX;

/// The longest a transaction with participants on several units waits for
/// a lock under `innodb_lock_wait_timeout` (chapter 18's rule): the backstop
/// for deadlocks the detector across nodes can't see (SE43).
pub(crate) const MULTI_UNIT_WAIT_CAP: Duration = Duration::from_secs(10);

/// The transaction pool is charged in steps of this many bytes, so most
/// writes don't touch the node-wide counter.
pub(crate) const CHARGE_CHUNK: usize = 256 << 10;

/// What a buffered write costs beside its key and value: its map entry,
/// its undo entry and the two allocations (SE901).
pub(crate) const ENTRY_OVERHEAD: usize = 160;

/// A commit holds its write set's bytes this many more times while it
/// replicates and applies: the log payload (shared by the Raft log's
/// entry and both followers' frames), raft-engine's encoded and
/// compressed batch, and the apply's parts. Measured at 8,192 MB caps on
/// four statements (400,000-row and 1,000,000-row one-table `UPDATE`s, a
/// 150,000-row join `UPDATE`, a 2,000,000-write `DELETE`): the leader's
/// resident set rose by about 3.8 times the bytes written plus about 250
/// bytes a write (SE1757; it was 10 times plus 170 before SE1750-SE1754,
/// SE1301). Charged with a margin.
pub(crate) const COMMIT_COPIES: usize = 5;

/// What a commit holds per write beside its bytes: the overlay's entry,
/// the unapplied key list, the payload's framing, the apply's part.
pub(crate) const COMMIT_ENTRY_OVERHEAD: usize = 256;

/// The memory a write set of `bytes` in `entries` writes holds at its
/// commit: the buffer (bytes and [`ENTRY_OVERHEAD`] a write) and the
/// commit's copies ([`COMMIT_COPIES`], [`COMMIT_ENTRY_OVERHEAD`]).
pub(crate) fn write_set_cost(bytes: usize, entries: usize) -> usize {
    bytes
        .saturating_add(entries.saturating_mul(ENTRY_OVERHEAD))
        .saturating_add(commit_copies_cost(bytes, entries))
}

/// What a commit of `bytes` in `entries` writes takes beside the buffer.
pub(crate) fn commit_copies_cost(bytes: usize, entries: usize) -> usize {
    bytes
        .saturating_mul(COMMIT_COPIES)
        .saturating_add(entries.saturating_mul(COMMIT_ENTRY_OVERHEAD))
}

/// A commit whose copies take less than this goes without looking at the
/// node: small commits are covered by the governor's reserve.
pub(crate) const COMMIT_ROOM_MIN: usize = 32 << 20;

/// What one record lock holds in memory: its entry in the lock table's
/// map (key, holders and waiters), in the ordered set of exclusive keys,
/// in the transaction's key lists there and here, and the key's bytes
/// (SE1112).
pub(crate) const LOCK_COST: usize = 512;

/// Record locks a transaction holds without a charge: a transaction that
/// locks a few rows (every `SERIALIZABLE` read takes one) never touches the
/// node-wide pool for them (SE1112).
pub(crate) const FREE_LOCKS: usize = 4096;

/// What a refused large transaction is told (SE1755): it needs about
/// `need` bytes for `n` writes (or row locks) (`more`: at least that, a
/// statement refused part way), the node's transactions could hold about
/// `room` bytes; commit it in parts that take at most half of that room
/// (rounded down to two significant figures; at least 1,000). `noun`
/// names what `n` counts, `example` how to split. Empty for a transaction
/// too small for splitting to help.
pub(crate) fn split_hint(
    need: usize,
    more: bool,
    n: usize,
    room: u64,
    noun: &str,
    example: &str,
) -> String {
    if n < 2_000 || need == 0 {
        return String::new();
    }
    let per = (need / n).max(1) as u64;
    let mut part = (room / 2 / per).max(1_000);
    let mut scale = 1;
    while part >= 100 {
        part /= 10;
        scale *= 10;
    }
    let part = (part * scale).min(n as u64 / 2).max(1_000);
    format!(
        "; it needs {} {} MiB of memory and the node's transactions can hold about {} MiB now: do it in parts of about {} {noun} each, {}",
        if more { "more than" } else { "about" },
        need.div_ceil(1 << 20),
        room >> 20,
        group(part),
        example.replace("{n}", &part.to_string())
    )
}

/// How [`split_hint`] says to split a write.
const SPLIT_WRITES: &str = "committing each (a write is a row, or an index entry, it changes), for example `UPDATE ... WHERE id BETWEEN a AND b` over key ranges, or `UPDATE ... LIMIT {n}` repeated until it changes nothing";

/// How [`split_hint`] says to split a locking read.
const SPLIT_LOCKS: &str = "for example `... WHERE id BETWEEN a AND b FOR UPDATE` over key ranges, each in a transaction of its own";

/// `n` with thousands separators.
fn group(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// What `locks` record locks cost beyond [`FREE_LOCKS`].
pub(crate) fn lock_cost(locks: usize) -> usize {
    locks.saturating_sub(FREE_LOCKS).saturating_mul(LOCK_COST)
}

/// What a commit's log entry carries beside the versioned writes.
#[derive(Debug, Clone)]
pub(crate) enum Extra {
    /// An opaque note (the apply step skips it; observers read it), in
    /// the entry of the notes unit, or of the unit holding a tenant's keys.
    Note(Option<u64>, Vec<u8>),
    /// A plain put.
    Put(Cf, Vec<u8>, Vec<u8>),
    /// A plain delete.
    Delete(Cf, Vec<u8>),
}

impl std::fmt::Debug for Txn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Txn")
            .field("id", &self.id)
            .field("view", &self.view)
            .field("phase", &self.phase)
            .finish_non_exhaustive()
    }
}

impl Txn {
    /// Starts a transaction on the engine (called by [`Engine::begin`]).
    ///
    /// # Errors
    /// Never in E0.
    pub fn begin(engine: Engine, opts: TxnOptions) -> Result<Txn> {
        Ok(Self::begin_on(Arc::new(engine), opts))
    }

    /// Starts a transaction on any commit path.
    #[must_use]
    pub fn begin_on(path: Arc<dyn CommitPath>, opts: TxnOptions) -> Txn {
        path.shared().recover_once(&*path);
        let id = path.shared().next_txn_id();
        let follows = path.follows();
        let remote_on = follows && opts.isolation != Isolation::Serializable && path.remote_reads();
        let part_on = path.remote_participants();
        let mut t = Self {
            path,
            id,
            opts,
            writes: WriteSet::default(),
            weight: Arc::new(AtomicUsize::new(0)),
            view: None,
            stmt_mark: Mark::default(),
            dep: DurableTicket::Ready,
            xlocked: HashMap::new(),
            stmt_seq: 1,
            stmt_fresh: Vec::new(),
            inserted: Vec::new(),
            interrupt: Arc::new(AtomicU8::new(0)),
            phase: Phase::Active,
            notes: Vec::new(),
            stmt_notes: 0,
            follows,
            followed: Vec::new(),
            lead_seen: 0,
            remote_on,
            unplaced: false,
            remote: Vec::new(),
            limit: Ts(0),
            view_read: 0,
            restart_at: None,
            restarts: 0,
            own: 0,
            pinned: false,
            charge: None,
            admitted_seq: 0,
            locks_made: 0,
            fill_cache: true,
            part_on,
            home_here: false,
            parts: Vec::new(),
            no_parts: Vec::new(),
            gtxn: None,
            maps: None,
        };
        // A consistent snapshot opens the view at once. (SERIALIZABLE with
        // snapshot isolation opens it when the first statement starts: see
        // `begin_statement`.)
        if opts.consistent_snapshot {
            t.view = Some(t.shared().open_view(id));
            t.view_opened();
        }
        t
    }

    /// A proxy (S2): this node's transaction standing for one coordinated
    /// on another node, on a unit this node leads. It takes the remote
    /// transaction's locks here, with its options and read view; it never
    /// routes anything to another node itself.
    pub(super) fn begin_proxy(
        path: Arc<dyn CommitPath>,
        opts: TxnOptions,
        view: Option<Ts>,
    ) -> Txn {
        let mut t = Self::begin_on(path, opts);
        t.remote_on = false;
        t.part_on = false;
        if let Some(ts) = view {
            t.view = Some(t.shared().open_view_at(t.id, ts));
        }
        t
    }

    /// Brings a proxy to the coordinator's statement and read view (S2):
    /// statements started until its number matches; the view moved to the
    /// coordinator's (READ COMMITTED takes one per statement).
    pub(super) fn proxy_sync(&mut self, stmt: u32, view: Option<Ts>) {
        let mut n = 0;
        while self.stmt_seq < stmt && n < 1_000_000 {
            self.begin_statement();
            n += 1;
        }
        if stmt != 0 && self.stmt_seq != stmt {
            // Wrapped, or far apart: one new statement and the number.
            self.begin_statement();
            self.stmt_seq = stmt;
        }
        if self.view != view && self.phase == Phase::Active {
            if let Some(v) = self.view.take() {
                self.shared().close_view(self.id, v);
            }
            if let Some(ts) = view {
                self.view = Some(self.shared().open_view_at(self.id, ts));
            }
        }
    }

    /// A write's locking alone (S2's `Write` on a proxy): the X lock if not
    /// held, and for a put of a new row the wait while another
    /// transaction's gap lock covers the key. `written`: the coordinator
    /// already wrote the key (not a new row to anyone else).
    ///
    /// # Errors
    /// As for [`Txn::put`].
    pub(super) fn lock_for_write(&mut self, key: &Bytes, put: bool, written: bool) -> Result<()> {
        self.ensure_active()?;
        self.ensure_writable()?;
        let (passed, took) = if let Some(passed) = self.xlocked.get(key) {
            (*passed == self.stmt_seq, false)
        } else {
            self.lock_blocking(key, LockRequest::write())?;
            (false, true)
        };
        if !passed && !written && put && self.shared().locks.has_gaps() {
            self.insert_check(key, took)?;
        }
        Ok(())
    }

    /// [`Txn::unlock`], saying whether the lock was given back.
    pub(super) fn unlock_reporting(&mut self, key: &Bytes) -> bool {
        let had = self.xlocked.contains_key(key) || self.stmt_fresh.iter().any(|k| k == key);
        self.unlock(key);
        had && !self.xlocked.contains_key(key)
    }

    /// Whether the transaction locked rows of a unit led by another node
    /// through its participant (S2).
    #[must_use]
    pub fn has_remote_parts(&self) -> bool {
        !self.parts.is_empty()
    }

    /// S2: the participant serving `key`'s unit, when the unit is a shard
    /// unit led by another node and S2 is on (asked once per unit). With
    /// sessions on any node (SE1628) the tenant's own unit too.
    fn part_of(&mut self, key: &[u8]) -> Option<usize> {
        if !self.part_on {
            return None;
        }
        let unit = self.path.unit_of(key);
        if let Some(i) = self.parts.iter().position(|p| p.unit == unit) {
            return Some(i);
        }
        if self.no_parts.contains(&unit) {
            return None;
        }
        let u = crate::log::UnitId(unit);
        let routed = crate::shards::shard_of_unit(u).is_some()
            || (!self.home_here
                && unit == Engine::unit_of_tenant(crate::shards::unit_tenant(u)).0
                && self.path.sessions_anywhere());
        let h = if routed {
            self.path.unit_participant(unit)
        } else {
            None
        };
        if let Some(handle) = h {
            self.parts.push(PartUnit {
                unit,
                handle,
                opened: false,
            });
            Some(self.parts.len() - 1)
        } else {
            self.no_parts.push(unit);
            None
        }
    }

    /// Keeps the tenant's own unit on this node's copy in this transaction
    /// even with sessions on any node (SE1628): its reads stay follower
    /// reads and its locks stay in this node's lock table, as before the
    /// switch. For catalog loads on a replica: a load's locking read at the
    /// unit's leader would wait for a DDL that holds the lock while it
    /// waits for this node to load (catalog writes go to the leader through
    /// `CatalogPeer` anyway). Call before the first read or lock.
    pub fn keep_home_here(&mut self) {
        self.home_here = true;
    }

    /// A commit this node coordinates for a coordinator that leads none of
    /// the transaction's units (SE1628): the shares of its other units
    /// join the write set without local locks (their proxies, `gtxn`'s,
    /// hold them), each served through `handle` on its unit's leader.
    pub(super) fn adopt_parts(&mut self, gtxn: crate::locks::GlobalTxn, parts: Vec<Adopted>) {
        self.gtxn = Some(gtxn);
        for (unit, handle, writes) in parts {
            for (k, v) in writes {
                self.writes.put(k, v);
            }
            self.parts.push(PartUnit {
                unit,
                handle,
                opened: true,
            });
        }
    }

    /// A delegated commit (SE1628): another proxy's share on this node
    /// joins the write set without local locks (that proxy holds them
    /// until the commit is done).
    pub(super) fn adopt_writes(&mut self, writes: Vec<(Bytes, Option<Bytes>)>) {
        for (k, v) in writes {
            self.writes.put(k, v);
        }
    }

    /// The transaction's part on `parts[i]`'s unit, as its participant
    /// must follow it now.
    fn part_ref(&mut self, i: usize) -> PartRef {
        let gtxn = *self
            .gtxn
            .get_or_insert_with(|| super::participant::global_of(self.path.shared(), self.id));
        let unit = self.parts[i].unit;
        PartRef {
            unit,
            tenant: crate::shards::unit_tenant(crate::log::UnitId(unit)),
            gtxn,
            coord_epoch: 0,
            opts: self.opts,
            view: self.view,
            stmt: self.stmt_seq,
            opened: self.parts[i].opened,
        }
    }

    /// Every part's [`PartRef`] with its participant (the commit's
    /// remote participants).
    fn part_refs(&mut self) -> Vec<(u64, Arc<dyn UnitParticipant>, PartRef)> {
        (0..self.parts.len())
            .map(|i| {
                let at = self.part_ref(i);
                (self.parts[i].unit, Arc::clone(&self.parts[i].handle), at)
            })
            .collect()
    }

    /// One locking request on `parts[i]`'s unit, through its participant.
    async fn part_call(&mut self, i: usize, op: LockOp, how: How) -> Result<LockReply> {
        self.ensure_active()?;
        self.ensure_writable()?;
        self.check_interrupt()?;
        let at = self.part_ref(i);
        let h = Arc::clone(&self.parts[i].handle);
        let flag = Arc::clone(&self.interrupt);
        let interrupted = move || flag.load(Ordering::Acquire) != 0;
        let out = match how {
            How::Async => h.lock_async(&at, op, &interrupted).await,
            How::Blocking => h.lock(&at, op, &interrupted),
        };
        // Any answer but "not led here" means the proxy exists now.
        let reached = match &out {
            Ok(_) => true,
            Err(e) => e.ends_txn || e.error.code() != Some(sprig_common::SprigCode::ShardMoved),
        };
        if reached {
            self.parts[i].opened = true;
        }
        out.map_err(|e| self.part_failed(e))
    }

    /// A participant's refusal, with its scope: the whole transaction
    /// when it ended there, else the statement.
    fn part_failed(&mut self, e: PartError) -> SprigError {
        let no = errors::errno(&e.error);
        if e.ends_txn {
            let reason = match no {
                Some(1213) => AbortReason::Deadlock,
                Some(1020) => AbortReason::CheckRead,
                Some(1205) => AbortReason::Timeout {
                    rollback_on_timeout: true,
                },
                _ => AbortReason::LeaderChange,
            };
            return self.abort(reason, e.error);
        }
        if matches!(no, Some(1317 | 1969 | 3024)) {
            self.rollback_statement();
            return e.error;
        }
        self.statement_error(e.error)
    }

    /// Rolls back every proxy the transaction has (best effort).
    fn release_parts(&mut self, except: &[u64]) {
        if self.parts.is_empty() {
            return;
        }
        for (unit, h, at) in self.part_refs() {
            if !except.contains(&unit) {
                h.release(&at, false);
            }
        }
    }

    /// A remote locking scan of one physical range (S2): pages locked on
    /// the unit's leader; the coordinator's own writes win; with a row
    /// filter the pages are [`SCAN_PAGE_ROWS`] and rows it rejects are
    /// given back under READ COMMITTED.
    #[allow(clippy::too_many_arguments)]
    async fn part_scan(
        &mut self,
        i: usize,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        req: LockRequest,
        mut keep: Option<RowPred<'_>>,
        how: How,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let mut out = Vec::new();
        let mut r = range.clone();
        let filtered = keep.is_some();
        loop {
            let page = if filtered {
                SCAN_PAGE_ROWS.min(limit.max(1))
            } else {
                limit
            };
            let LockReply::Rows(rows) = self
                .part_call(
                    i,
                    LockOp::Scan {
                        range: r.clone(),
                        dir,
                        limit: page,
                        req,
                    },
                    how,
                )
                .await?
            else {
                return Err(SprigError::internal(
                    "a remote locking scan answered no rows",
                ));
            };
            let n = rows.len();
            let last = rows.last().map(|(k, _)| k.clone());
            for (k, v) in rows {
                if req.mode == LockMode::Exclusive {
                    self.xlocked.entry(k.clone()).or_insert(PART_EXISTS);
                }
                let v = match self.writes.get(&k) {
                    Some(Some(own)) => own.clone(),
                    Some(None) => continue,
                    None => v,
                };
                if let Some(f) = keep.as_mut()
                    && !f(&k, &v)
                {
                    if self.opts.isolation == Isolation::ReadCommitted
                        && self.writes.get(&k).is_none()
                    {
                        let gone = self
                            .part_call(i, LockOp::Unlock { key: k.clone() }, how)
                            .await?;
                        if gone == LockReply::Granted(true) {
                            self.xlocked.remove(&k);
                        }
                    }
                    continue;
                }
                out.push((k, v));
                if out.len() >= limit {
                    return Ok(out);
                }
            }
            let Some(last) = last else { return Ok(out) };
            if !filtered || n < page {
                return Ok(out);
            }
            match dir {
                Dir::Forward => {
                    let mut next = last.to_vec();
                    next.push(0);
                    r.start = next;
                }
                Dir::Reverse => r.end = Some(last.to_vec()),
            }
        }
    }

    fn shared(&self) -> &TxnShared {
        self.path.shared()
    }

    fn store(&self) -> &dyn SortedStore {
        self.path.store()
    }

    /// Takes every key as given from now on, without placing it by its
    /// object's shard map (SE2560): for a reference job's copy, which
    /// writes a table's keys in the unit the job moves it to while the map
    /// still places them in the other. Its reads and writes are of
    /// physical keys only.
    pub fn set_unplaced(&mut self) {
        self.unplaced = true;
    }

    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        if self.unplaced {
            return None;
        }
        self.path.place_key(key)
    }

    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        if self.unplaced {
            return None;
        }
        self.path.place_range(range)
    }

    /// 39424, with the transaction rolled back, for a snapshot read at
    /// `at` of logical key `key`'s object placed by a reference job since
    /// (SE2561): the job copied only its newest rows, so the view would
    /// find none of the rows it should see. A statement run again reads at
    /// a newer view.
    fn check_since(&mut self, key: &[u8], at: Option<Ts>) -> Result<()> {
        if self.unplaced {
            return Ok(());
        }
        let since = self.path.placement_since(key);
        if since == 0 {
            return Ok(());
        }
        let at = match at {
            Some(t) => t,
            None => self.read_ts(),
        };
        if at.0 >= since {
            return Ok(());
        }
        Err(self.abort(AbortReason::MapChanged, errors::view_before_move()))
    }

    /// The physical key of `key`: under the shard its sharded object's map
    /// routes it to (a table split into shard units), else `key` itself.
    /// Locks, reads and writes all use physical keys; scans of a sharded
    /// object read every shard and merge.
    fn phys<'k>(&self, key: &'k [u8]) -> std::borrow::Cow<'k, [u8]> {
        match self.place_key(key) {
            Some(k) => std::borrow::Cow::Owned(k),
            None => std::borrow::Cow::Borrowed(key),
        }
    }

    /// [`Txn::phys`] for a key held as `Bytes`.
    fn phys_bytes(&self, key: &Bytes) -> Bytes {
        self.path
            .place_key(key)
            .map_or_else(|| key.clone(), Bytes::from)
    }

    /// Notes the shard map a lock or write of `key` (a key of a tenant's
    /// object, logical or already placed in a shard, or the start of a
    /// range inside one) is placed under; called before it is placed. A
    /// transaction keeps to the map it first locked or wrote each object's
    /// rows under (`maps`, SE2140): a lock taken in a row's old shard
    /// doesn't stop a writer in its new one, so after a cutover between its
    /// read and its write an `UPDATE` would write its old read over a newer
    /// commit. Placed keys count too: an S2 participant's proxy is a
    /// transaction on the shard's leader locking the coordinator's placed
    /// keys, and checks that node's own map so (both sides check).
    ///
    /// # Errors
    /// 39424, with the transaction rolled back, when a cutover changed the
    /// object's map since.
    fn hold_map(&mut self, key: &[u8]) -> Result<()> {
        if key.len() < 16 || (key[8..12] == [0; 4] && crate::shards::meta_stays_home(key)) {
            return Ok(());
        }
        let tenant = u64::from_be_bytes(key[..8].try_into().unwrap_or_default());
        let shard = u32::from_be_bytes(key[8..12].try_into().unwrap_or_default());
        let object = u32::from_be_bytes(key[12..16].try_into().unwrap_or_default());
        let epoch = self.path.map_epoch(tenant, object);
        let view = self.view;
        let maps = self.maps.get_or_insert_with(|| {
            // A view opened before the first lock read nothing newer than
            // the maps it is placed under.
            Box::new(Maps {
                view,
                ..Maps::default()
            })
        });
        let place = (
            tenant,
            object,
            if shard < crate::shards::FIRST_UNIT_SHARD {
                0
            } else {
                shard
            },
        );
        if !maps.places.contains(&place) {
            maps.places.push(place);
        }
        match maps
            .held
            .iter()
            .find(|m| m.0 == tenant && m.1 == object)
            .map(|m| m.2)
        {
            None => {
                maps.held.push((tenant, object, epoch));
                Ok(())
            }
            Some(e) if e == epoch => Ok(()),
            Some(_) => Err(self.abort(AbortReason::MapChanged, errors::map_changed())),
        }
    }

    /// For an S2 proxy's prepare (SE2196): holds back this node's cutover
    /// of every source building here that may move rows the proxy locked
    /// or `writes` (its share) holds, until the returned value drops (once
    /// the prepare record is queued: the cutover then waits for it), as a
    /// commit holds them from its check of its maps to its timestamp.
    /// `None` while one of those cutovers is on its way.
    pub(super) fn hold_own_cutovers(
        &self,
        writes: &mut dyn Iterator<Item = &[u8]>,
    ) -> Option<Box<dyn Send>> {
        match self.maps.as_deref() {
            None => Some(Box::new(())),
            Some(maps) => self.path.hold_cutovers(&maps.places, writes),
        }
    }

    /// At commit (and at an S2 proxy's prepare): whether every object this
    /// transaction locked or wrote is still placed by the map it was locked
    /// or written under (SE2140).
    pub(super) fn maps_held(&self) -> bool {
        self.maps.as_deref().is_none_or(|maps| {
            maps.held
                .iter()
                .all(|(t, o, e)| self.path.map_epoch(*t, *o) == *e)
        })
    }

    /// Before a value read now (a current read, a locking read, a scan) or
    /// at a newly opened read view goes back to the caller: 39424, with the
    /// transaction rolled back, if a cutover moved the map of an object it
    /// locked or wrote since (SE2190). Its locks in the rows' old shards
    /// don't keep writers in their new ones out, so what it reads now may
    /// already hold such a writer's commit: half of a transfer whose other
    /// half it locked, say. One load of the path's map count while no map
    /// moved.
    fn check_maps(&mut self) -> Result<()> {
        let Some(maps) = self.maps.as_deref() else {
            return Ok(());
        };
        let changes = self.path.map_gen();
        if maps.changes == Some(changes) {
            return Ok(());
        }
        if !self.maps_held() {
            return Err(self.abort(AbortReason::MapChanged, errors::map_changed()));
        }
        if let Some(maps) = self.maps.as_deref_mut() {
            maps.changes = Some(changes);
        }
        Ok(())
    }

    /// [`Txn::read_ts`] for a read whose rows go back to the caller: a
    /// view opened since the maps were last checked may see commits made
    /// after a cutover, so they are checked again ([`Txn::check_maps`]).
    fn read_ts_checked(&mut self) -> Result<Ts> {
        let ts = self.read_ts();
        if let Some(maps) = self.maps.as_deref()
            && maps.view != Some(ts)
        {
            self.check_maps()?;
            if let Some(m) = self.maps.as_deref_mut() {
                m.view = Some(ts);
            }
        }
        Ok(ts)
    }

    /// This transaction's id (higher is younger).
    #[must_use]
    pub fn id(&self) -> TxnId {
        self.id
    }

    /// The options it was started with.
    #[must_use]
    pub fn options(&self) -> &TxnOptions {
        &self.opts
    }

    /// With `false`, this transaction's scans leave the blocks they read
    /// from disk out of the block cache: a pass over a whole table (the
    /// statistics' collection) would otherwise push out what point reads
    /// keep there, and grow the cache's memory while it runs (SE1753).
    pub fn set_fill_cache(&mut self, fill: bool) {
        self.fill_cache = fill;
    }

    /// The read view's timestamp, if one is open.
    #[must_use]
    pub fn read_view(&self) -> Option<Ts> {
        self.view
    }

    /// The read view's timestamp, opening the view if needed. Every read at
    /// the view asks for it here.
    pub fn read_ts(&mut self) -> Ts {
        if let Some(ts) = self.view {
            if self.remote_on && self.view_read == 0 {
                self.view_read = self.stmt_seq;
            }
            return ts;
        }
        let ts = self.shared().open_view(self.id);
        self.view = Some(ts);
        if self.remote_on {
            self.view_opened();
            self.view_read = self.stmt_seq;
        }
        ts
    }

    /// A read view just opened: with remote reads on, it takes its
    /// uncertainty limit (SE1612). Its timestamp stays this node's
    /// `visible_ts` (or a copy's applied timestamp), so reads of units led
    /// here are as before; only reads on other nodes use the limit.
    fn view_opened(&mut self) {
        if self.remote_on {
            self.limit = super::remote::limit_now(self.shared(), self.path.max_offset_ms());
        }
    }

    /// The open view's uncertainty limit (`Ts(0)`: none: remote reads off,
    /// or no view).
    #[must_use]
    pub fn uncertainty_limit(&self) -> Ts {
        self.limit
    }

    /// State for OK-packet flags.
    #[must_use]
    pub fn state(&self) -> TxnState {
        TxnState {
            is_open: self.phase == Phase::Active,
            has_writes: !self.writes.is_empty(),
            read_only: self.opts.read_only,
            aborted_by: match self.phase {
                Phase::Aborted(r) => Some(r),
                _ => None,
            },
        }
    }

    /// 1792 for a write or a lock in a transaction pinned at a timestamp
    /// (`Engine::begin_at`).
    fn ensure_writable(&self) -> Result<()> {
        if self.pinned {
            return Err(SprigError::standard(
                1792,
                *b"25006",
                "Cannot execute statement in a READ ONLY transaction.",
            ));
        }
        Ok(())
    }

    pub(super) fn ensure_active(&self) -> Result<()> {
        match self.phase {
            Phase::Active => Ok(()),
            Phase::Aborted(_) => Err(SprigError::internal(
                "transaction was rolled back; start a new one",
            )),
            Phase::Done => Err(SprigError::internal("transaction already ended")),
        }
    }

    // ----- statements, savepoints -------------------------------------------

    /// Marks the start of a statement: its writes can be undone alone, and
    /// under READ COMMITTED it gets a fresh read view. Under SERIALIZABLE
    /// with snapshot isolation the transaction's read view opens at its
    /// first statement, whatever that statement is (`BEGIN` alone opens
    /// none), so the snapshot check can fire from that statement on.
    pub fn begin_statement(&mut self) {
        if self.restart_at.is_some() {
            // The last statement's uncertainty conflict wasn't restarted.
            self.give_up_uncertain(super::errors::uncertain());
        }
        self.restarts = 0;
        self.own |= STATEMENTS;
        self.stmt_mark = self.writes.mark();
        self.stmt_notes = self.notes.len();
        self.stmt_seq = self.stmt_seq.wrapping_add(1).max(1);
        self.stmt_fresh.clear();
        self.interrupt.store(0, Ordering::Release);
        match self.opts.isolation {
            Isolation::ReadCommitted => self.close_view(),
            Isolation::Serializable
                if self.opts.snapshot_isolation
                    && self.view.is_none()
                    && self.phase == Phase::Active =>
            {
                self.view = Some(self.shared().open_view(self.id));
                self.view_opened();
            }
            Isolation::Serializable | Isolation::RepeatableRead => {}
        }
    }

    /// Undoes the current statement's writes. Its locks are kept, as
    /// `InnoDB` keeps them, except the lock of a row the statement inserted
    /// (see [`Txn::undo_insert_locks`]).
    pub fn rollback_statement(&mut self) {
        if self.restart_at.is_some() {
            // An uncertainty conflict the caller didn't restart from: the
            // transaction ends, as after a deadlock (SE1613).
            self.give_up_uncertain(super::errors::uncertain());
            return;
        }
        self.writes.rollback_to(self.stmt_mark);
        self.notes.truncate(self.stmt_notes);
        self.undo_insert_locks(self.stmt_mark);
        self.sync_weight();
        self.trim_charge();
    }

    /// The locks of inserts undone back to `mark`. A row whose insert is
    /// undone is gone, and so is the lock the insert held on it:
    /// - MariaDB keeps nothing: another transaction can insert the key at
    ///   once.
    /// - MySQL keeps the key's place closed to other transactions' inserts
    ///   until the transaction ends (a gap lock; at READ COMMITTED, which
    ///   has none, it keeps nothing either).
    ///
    /// Only a key whose first lock in this transaction came from the insert
    /// is touched, and only if no write of the transaction is left on it.
    fn undo_insert_locks(&mut self, mark: Mark) {
        while let Some((at, _)) = self.inserted.last() {
            if *at < mark {
                break;
            }
            let Some((_, key)) = self.inserted.pop() else {
                break;
            };
            if self.phase != Phase::Active || self.writes.get(&key).is_some() {
                continue;
            }
            if self.opts.persona == Persona::MySql && self.gap_locks() {
                // If the lock table is full the record lock simply stays.
                let closed = self.shared().locks.gap_acquire(
                    self.id,
                    &self.weight,
                    &Pos::at(key.clone()),
                    &Pos::after(key.clone()),
                    false,
                    false,
                );
                if matches!(closed, GapAcquire::TableFull) {
                    continue;
                }
            }
            if self.xlocked.remove(&key).is_some() {
                if let Some(pos) = self.stmt_fresh.iter().rposition(|k| *k == key) {
                    self.stmt_fresh.swap_remove(pos);
                }
                self.locks_made = self.locks_made.saturating_sub(1);
                self.shared().locks.unlock(self.id, &key);
            }
        }
    }

    /// `SAVEPOINT`.
    #[must_use]
    pub fn savepoint(&self) -> Savepoint {
        Savepoint(self.writes.mark(), self.notes.len())
    }

    /// `ROLLBACK TO SAVEPOINT`: later writes go, later locks stay (but see
    /// [`Txn::undo_insert_locks`] for rows inserted since).
    pub fn rollback_to(&mut self, sp: Savepoint) {
        self.writes.rollback_to(sp.0);
        self.notes.truncate(sp.1);
        self.stmt_notes = self.stmt_notes.min(sp.1);
        self.undo_insert_locks(sp.0);
        if self.stmt_mark > sp.0 {
            self.stmt_mark = sp.0;
        }
        self.sync_weight();
        self.trim_charge();
    }

    /// Holds what a write set of `bytes` in `entries` writes costs
    /// ([`write_set_cost`]), and what the transaction's record locks hold
    /// ([`lock_cost`]), from the engine's transaction pool (rounded up to
    /// [`CHARGE_CHUNK`]). `false`: the pool is full and the governor could
    /// make no room.
    fn charge_for(&mut self, bytes: usize, entries: usize) -> bool {
        let bytes = write_set_cost(bytes, entries).saturating_add(lock_cost(self.locks_made));
        let held = self.charge.as_ref().map_or(0, crate::budget::Permit::bytes);
        if (bytes as u64) <= held {
            return true;
        }
        let Some(pool) = self.shared().txn_pool().cloned() else {
            return true;
        };
        let want = bytes.div_ceil(CHARGE_CHUNK) as u64 * CHARGE_CHUNK as u64;
        match self.charge.as_mut() {
            Some(p) => p.grow(want - held),
            None => match pool.try_acquire(want) {
                Some(p) => {
                    self.charge = Some(p);
                    true
                }
                None => false,
            },
        }
    }

    /// Write admission (SE900), at a statement's first write: while the node
    /// is short of memory the statement waits (commits already made apply
    /// and leave memory meanwhile); still short after the governor's wait,
    /// it is refused retryably and rolled back, and the transaction stays
    /// open. On a runtime worker the wait gives the worker's other tasks to
    /// another thread first.
    fn admit_write(&mut self) -> Result<()> {
        let Some(gov) = self.shared().txn_pool().and_then(|p| p.governor()).cloned() else {
            return Ok(());
        };
        if !gov.pressed() {
            return Ok(());
        }
        let path = self.path.clone();
        let wait = || gov.admit_write(|| path.shared().prune(&*path));
        let got = sprig_common::cpu::block_in_place(wait);
        match got {
            Ok(()) => Ok(()),
            Err(waited) => Err(self.statement_error(SprigError::new(
                sprig_common::SprigCode::MemoryLimit,
                format!(
                    "the node is short of memory: the write waited {} ms and was refused; retry it",
                    waited.as_millis()
                ),
            ))),
        }
    }

    /// Before a large commit (its copies [`COMMIT_ROOM_MIN`] or more), waits
    /// until the node has them free ([`sprig_common::memgov::Governor::wait_free`]):
    /// they are charged already, but the caches that made room may not have
    /// given the memory back yet, and a commit's copies are taken within half
    /// a second. Refused retryably (39003) after the governor's write wait.
    fn room_for_commit(&self) -> Result<()> {
        let copies = commit_copies_cost(self.writes.bytes(), self.writes.len());
        if copies < COMMIT_ROOM_MIN {
            return Ok(());
        }
        let Some(gov) = self.shared().txn_pool().and_then(|p| p.governor()).cloned() else {
            return Ok(());
        };
        let path = self.path.clone();
        let wait = || gov.wait_free(copies as u64, || path.shared().prune(&*path));
        let got = sprig_common::cpu::block_in_place(wait);
        got.map_err(|waited| {
            let writes = self.writes.len();
            let need = write_set_cost(self.writes.bytes(), writes);
            let hint = split_hint(need, false, writes, self.pool_room(), "writes", SPLIT_WRITES);
            SprigError::new(
                sprig_common::SprigCode::MemoryLimit,
                format!(
                    "the node is short of memory for this transaction's commit ({} MiB of copies): it waited {} ms and was rolled back; retry it, or commit smaller transactions{hint}",
                    copies >> 20,
                    waited.as_millis()
                ),
            )
        })
    }

    /// About how much the node's transactions can hold now: the
    /// transaction pool's limit (the governor grows it while the node has
    /// room), or what this transaction holds if more.
    fn pool_room(&self) -> u64 {
        self.shared()
            .txn_pool()
            .map_or(0, |p| p.limit())
            .max(self.charged_bytes())
    }

    /// Gives back what the write set no longer holds (after a rollback).
    fn trim_charge(&mut self) {
        let keep = (write_set_cost(self.writes.bytes(), self.writes.undo_len())
            .saturating_add(lock_cost(self.locks_made))
            .div_ceil(CHARGE_CHUNK)
            * CHARGE_CHUNK) as u64;
        if let Some(p) = self.charge.as_mut()
            && p.bytes() > keep
        {
            let less = p.bytes() - keep;
            p.shrink(less);
        }
    }

    /// Charges the record locks taken since the last charge (a locking read
    /// over many rows, which may write nothing): past [`FREE_LOCKS`] they
    /// come from the transaction pool too. Full after the governor shrank
    /// every cache it could, the statement is refused retryably (39003) and
    /// rolled back; its locks stay, as after any failed statement (SE1112).
    fn charge_locks(&mut self) -> Result<()> {
        if self.locks_made <= FREE_LOCKS
            || self.charge_for(self.writes.bytes(), self.writes.undo_len())
        {
            return Ok(());
        }
        let need = write_set_cost(self.writes.bytes(), self.writes.undo_len())
            .saturating_add(lock_cost(self.locks_made));
        // A statement that writes what it locks (an UPDATE takes a lock on
        // each row it reads too) is told in writes; a locking read in locks.
        let hint = if self.writes.undo_len().saturating_mul(4) >= self.locks_made {
            split_hint(
                need,
                true,
                self.writes.undo_len(),
                self.pool_room(),
                "writes",
                SPLIT_WRITES,
            )
        } else {
            split_hint(
                need,
                true,
                self.locks_made,
                self.pool_room(),
                "row locks",
                SPLIT_LOCKS,
            )
        };
        Err(self.statement_error(SprigError::new(
            sprig_common::SprigCode::MemoryLimit,
            format!(
                "the node's transaction memory is full: the transaction's {} row locks and {} writes ({} MiB) don't fit; the statement was rolled back; retry it, or lock fewer rows at a time{hint}",
                self.locks_made,
                self.writes.undo_len(),
                self.charged_bytes() >> 20
            ),
        )))
    }

    /// Bytes this transaction holds from the transaction pool.
    #[must_use]
    pub fn charged_bytes(&self) -> u64 {
        self.charge.as_ref().map_or(0, crate::budget::Permit::bytes)
    }

    fn sync_weight(&self) {
        self.weight.store(self.writes.undo_len(), Ordering::Relaxed);
    }

    fn close_view(&mut self) {
        self.followed.clear();
        self.remote.clear();
        self.limit = Ts(0);
        self.view_read = 0;
        if let Some(ts) = self.view.take() {
            self.path.shared().close_view(self.id, ts);
        }
    }

    /// Before the first read of `key`'s unit under this read view, on a
    /// replica that doesn't lead the unit: catches up with the leader (a
    /// read barrier) and, if this is the view's first such unit and the
    /// transaction hasn't written, opens (or moves up) the view to the
    /// unit's applied timestamp, so the read sees every commit acknowledged
    /// before it started. Later units are caught up and read at the same
    /// view (reads across units see each unit's state at that timestamp,
    /// as on the leader). On a unit this node leads, it records the leader
    /// epoch the view reads it under (see [`Txn::check_led`]).
    fn follow(&mut self, key: &[u8]) -> Result<()> {
        if !self.follows {
            return Ok(());
        }
        let unit = self.path.unit_of(key);
        if self.followed.iter().any(|(u, _)| *u == unit) {
            return Ok(());
        }
        let first = self.followed.is_empty();
        if first {
            // Before any epoch is read: a change after this is seen.
            self.lead_seen = self.shared().leader_changes();
        }
        let (ts, epoch) = self.path.follower_read_epoch(unit)?;
        self.followed.push((unit, epoch));
        let Some(mut ts) = ts else {
            return Ok(());
        };
        // SE1600: on the node leading the unit's tenant (where the tenant's
        // sessions run), a shard led elsewhere (shard leaders spread) takes
        // no writes but this node's until S2, so the view also covers what
        // this node made visible: at the shard's applied timestamp alone it
        // would miss this node's newer commits to its other units.
        let tenant = Engine::unit_of_tenant(crate::shards::unit_tenant(crate::log::UnitId(unit)));
        if tenant.0 != unit && self.path.leader_epoch_of(tenant.0) > 0 {
            ts = ts.max(self.shared().visible_ts());
        }
        match self.view {
            None => {
                self.view = Some(self.shared().open_view_at(self.id, ts));
                self.view_opened();
            }
            Some(v) if v < ts && first && self.writes.is_empty() => {
                self.shared().close_view(self.id, v);
                self.view = Some(self.shared().open_view_at(self.id, ts));
            }
            // The view is above what the copy had applied (an uncertainty
            // restart moved it up, or a read elsewhere opened it at this
            // node's visible timestamp): at the view's timestamp the copy
            // may still lack commits, a commit across units among them
            // whose other half this view reads, so it waits until the copy
            // holds the unit there (staleseq, SE2643). A wait that fails
            // leaves the unit unfollowed, so the next read waits again.
            Some(v) if v > ts => {
                if let Err(e) = self.path.hold_copy_at(unit, v) {
                    self.followed.pop();
                    return Err(e);
                }
            }
            Some(_) => {}
        }
        Ok(())
    }

    /// With remote reads on: the index in `remote` of `key`'s unit when this
    /// view reads it on its leader elsewhere (asked once per unit and view).
    fn remote_of(&mut self, key: &[u8]) -> Option<usize> {
        if !self.remote_on {
            return None;
        }
        let unit = self.path.unit_of(key);
        if let Some(i) = self.remote.iter().position(|r| r.unit == unit) {
            return Some(i);
        }
        // Read here under this node's leadership: stays here (a step-down
        // ends the transaction, `check_led`).
        if self.followed.iter().any(|&(u, e)| u == unit && e > 0) {
            return None;
        }
        if self.home_here && crate::shards::shard_of_unit(crate::log::UnitId(unit)).is_none() {
            return None;
        }
        let reader = self.path.remote_reader(unit)?;
        self.remote.push(RemoteUnit {
            unit,
            reader,
            observed: Ts(0),
        });
        Some(self.remote.len() - 1)
    }

    /// After a read from this node's state: ends the transaction with 1213
    /// (retryable) when this node no longer leads, under the same epoch, a
    /// unit this read view read while it led it (SE1611). A step-down drops
    /// the unit's pending versions (proposed, not yet applied here), so the
    /// view could read a row as the pending version and then as the store's
    /// older one, or as the older one until the entry is applied here and
    /// then as the newer one; a read already answered can't be taken back,
    /// so the view ends (as a SERIALIZABLE transaction's locks do). Costs
    /// one atomic load while no leadership changed on this node.
    ///
    /// # Errors
    /// The leadership of a unit the view read here changed (1213).
    fn check_led(&mut self) -> Result<()> {
        if !self.follows {
            return Ok(());
        }
        let now = self.shared().leader_changes();
        if now == self.lead_seen {
            return Ok(());
        }
        self.check_led_epochs(now)
    }

    #[cold]
    fn check_led_epochs(&mut self, now: u64) -> Result<()> {
        // `now` was read first: a step-down counted after it changes the
        // count again, and its epoch is set before it is counted.
        let moved = self
            .followed
            .iter()
            .any(|&(u, e)| e > 0 && self.path.leader_epoch_of(u) != e);
        if moved {
            return Err(self.abort(AbortReason::LeaderChange, errors::leader_lost()));
        }
        self.lead_seen = now;
        Ok(())
    }

    /// The read of `remote[i]`'s unit at `rts`, with the view's uncertainty
    /// limit (SE1612) capped by the newest timestamp the unit's leader
    /// reported to this view (SE1613: a version above it was committed after
    /// that read, so after the view opened).
    fn read_at_of(&self, i: usize, rts: Ts) -> ReadAt {
        let r = &self.remote[i];
        ReadAt {
            unit: r.unit,
            tenant: crate::shards::unit_tenant(crate::log::UnitId(r.unit)),
            txn: self.id,
            isolation: self.opts.isolation,
            rts,
            uncertainty_limit: super::remote::capped_limit(rts, self.limit, r.observed),
            observed: r.observed,
        }
    }

    /// A remote read's rows; an uncertainty conflict as its typed error
    /// (`super::errors::uncertain`), after [`Txn::uncertain`].
    fn remote_rows<T>(&mut self, i: usize, r: RemoteRead<T>) -> Result<T> {
        let u = &mut self.remote[i];
        u.observed = u.observed.max(r.observed);
        match r.outcome {
            ReadOutcome::Rows(rows) => Ok(rows),
            ReadOutcome::Uncertain(x) => Err(self.uncertain(x)),
        }
    }

    /// A read met a version inside the view's uncertainty window at `u.ts`
    /// (SE1613). The current statement may restart with the view moved to
    /// it when no earlier statement read at the view (nothing read at the
    /// old timestamp reached the client) and it hasn't restarted
    /// [`super::remote::MAX_UNCERTAIN_RESTARTS`] times: the conflict is
    /// kept for [`Txn::restart_statement`] and the read fails with 1213
    /// carrying the [`Uncertain`]. Otherwise the transaction ends with 1213.
    fn uncertain(&mut self, u: Uncertain) -> SprigError {
        let may_restart = self.phase == Phase::Active
            && !self.pinned
            && (self.view_read == 0 || self.view_read == self.stmt_seq)
            && self.restarts < super::remote::MAX_UNCERTAIN_RESTARTS;
        let ts = u.ts;
        // The leader's answer carries a deadlock's text; the client sees
        // one that names the uncertainty (SE2261).
        let e = super::errors::uncertain().with_source(u);
        if may_restart {
            self.restart_at = Some(self.restart_at.map_or(ts, |t| t.max(ts)));
            e
        } else {
            self.give_up_uncertain(e)
        }
    }

    /// An error from a read: an uncertainty conflict a remote scan raised
    /// goes through [`Txn::uncertain`].
    fn read_error(&mut self, e: SprigError) -> SprigError {
        if self.remote_on
            && let Some(u) = super::remote::uncertain_of(&e)
        {
            let u = u.clone();
            return self.uncertain(u);
        }
        e
    }

    /// Ends the transaction with 1213 after an uncertainty conflict it
    /// won't restart from (counted in `TxnStats::uncertain_aborts`).
    fn give_up_uncertain(&mut self, e: SprigError) -> SprigError {
        self.restart_at = None;
        if self.phase == Phase::Active {
            self.shared()
                .stats
                .uncertain_aborts
                .fetch_add(1, Ordering::Relaxed);
        }
        self.abort(AbortReason::Uncertain, e)
    }

    /// Whether the current statement met an uncertainty conflict it may
    /// restart from ([`Txn::restart_statement`]).
    #[must_use]
    pub fn restart_pending(&self) -> bool {
        self.restart_at.is_some()
    }

    /// Before a commit (or `XA PREPARE`): a pending uncertainty conflict
    /// ends the transaction with 1213.
    ///
    /// # Errors
    /// 1213 when an uncertainty conflict is pending.
    pub(super) fn check_uncertain(&mut self) -> Result<()> {
        if self.restart_at.is_some() {
            return Err(self.give_up_uncertain(super::errors::uncertain()));
        }
        Ok(())
    }

    /// Restarts the current statement after an uncertainty conflict
    /// ([`Txn::restart_pending`]), for a caller that sent none of the
    /// statement's rows to its client (SE1613): the statement's writes are
    /// undone, its locks and every earlier statement's stay (as after any
    /// failed statement), and the read view moves up to the conflicting
    /// version's timestamp, keeping its uncertainty limit and the observed
    /// timestamps. This node's clock first moves to that timestamp and the
    /// views wait for every commit at or below it, so reads of units led
    /// here see all of them and later commits here land above. The caller
    /// then runs the statement again, without [`Txn::begin_statement`].
    /// `None`: nothing to restart.
    ///
    /// # Errors
    /// Commits at or below the new timestamp didn't finish here in time
    /// (39110, retryable; the statement fails and the view stays where it
    /// was).
    pub fn restart_statement(&mut self) -> Result<Option<Ts>> {
        let Some(ts) = self.restart_at.take() else {
            return Ok(None);
        };
        if self.phase != Phase::Active {
            return Ok(None);
        }
        // A view a step-down doomed (SE1611) ends with 1213; it never
        // restarts as if only uncertain.
        if let Err(e) = self.check_led() {
            self.shared()
                .stats
                .uncertain_aborts
                .fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }
        self.rollback_statement();
        super::remote::catch_up(self.shared(), ts, super::remote::READ_AT_WAIT, "this node")?;
        if let Some(v) = self.view.take() {
            self.shared().close_view(self.id, v);
        }
        self.view = Some(self.shared().open_view_at(self.id, ts));
        // Units caught up by a follower read are caught up again (the view
        // may now be above what their copies had applied); units led here
        // stay listed with their epochs (SE1611's check).
        self.followed.retain(|&(_, e)| e > 0);
        self.view_read = self.stmt_seq;
        self.restarts += 1;
        self.shared()
            .stats
            .uncertain_restarts
            .fetch_add(1, Ordering::Relaxed);
        Ok(Some(ts))
    }

    /// Runs `read`, snapshot reads whose results go nowhere until it
    /// returns, and restarts it ([`Txn::restart_statement`]) after each
    /// uncertainty conflict it may restart from, as the gateway restarts a
    /// SQL statement (SE1613, SE2260). For the server's own reads in a
    /// transaction of their own (catalog and stream records): without it
    /// such a read of a unit led elsewhere, just after a write on a node
    /// whose clock is ahead, fails with 1213 that nothing retries. Writes
    /// of the current statement are undone at a restart, so `read` writes
    /// nothing. The error once the conflict can't restart any more.
    ///
    /// # Errors
    /// `read`'s; 39110 from [`Txn::restart_statement`].
    pub fn restarting<T>(&mut self, mut read: impl FnMut(&mut Self) -> Result<T>) -> Result<T> {
        let mark = self.read_mark();
        loop {
            match read(self) {
                Err(e) => {
                    if !self.restart_read(mark)? {
                        return Err(e);
                    }
                }
                r => return r,
            }
        }
    }

    /// Where a read made of several reads starts, for a caller that can't
    /// use [`Txn::restarting`] (its read awaits): after the read failed, it
    /// calls [`Txn::restart_read`] with the mark and runs the whole read
    /// again on `true` (SE2262).
    #[must_use]
    pub fn read_mark(&self) -> super::remote::ReadMark {
        super::remote::ReadMark {
            escaped: self.own & SERVED != 0,
        }
    }

    /// After a read that started at `mark` ([`Txn::read_mark`]) failed:
    /// restarts it ([`Txn::restart_statement`]) when it met an uncertainty
    /// conflict it may restart from, nothing is written yet and no snapshot
    /// read's result had gone back to the caller before the mark. `true`:
    /// the view moved up, so the caller runs the whole read again from the
    /// mark, keeping none of its results. `false`: the caller answers its
    /// error (SE2262).
    ///
    /// # Errors
    /// 39110 from [`Txn::restart_statement`]; a view a step-down doomed
    /// (1213).
    pub fn restart_read(&mut self, mark: super::remote::ReadMark) -> Result<bool> {
        if !self.restart_pending() || mark.escaped || !self.unwritten() {
            return Ok(false);
        }
        Ok(self.restart_statement()?.is_some())
    }

    /// Nothing written yet: no write and no note (a restart would undo
    /// them).
    fn unwritten(&self) -> bool {
        self.writes.is_empty() && self.notes.is_empty()
    }

    /// One snapshot read (`read`) that restarts itself after an uncertainty
    /// conflict it may restart from while the transaction has written
    /// nothing and no read's result has gone back to its caller (SE2260):
    /// nothing was read at the old view, so the read runs again at the
    /// conflicting version's timestamp, at most
    /// [`super::remote::MAX_UNCERTAIN_RESTARTS`] times, counted in
    /// `TxnStats::uncertain_restarts` (and a give-up in `uncertain_aborts`).
    /// Every transaction that runs no statements ([`Txn::begin_statement`])
    /// gets it: the server's own reads (catalog, stream, document and graph
    /// records, sequences, sizes). A statement's caller restarts the
    /// statement itself; otherwise the conflict stays pending for the
    /// caller ([`Txn::restart_statement`], [`Txn::restarting`]) as before.
    fn own_restart<T>(&mut self, mut read: impl FnMut(&mut Self) -> Result<T>) -> Result<T> {
        loop {
            match read(self) {
                Ok(v) => {
                    self.own |= SERVED;
                    return Ok(v);
                }
                Err(e) if self.restart_pending() && self.own == 0 && self.unwritten() => {
                    if self.restart_statement()?.is_none() {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Snapshot reads of `keys` (all of `remote[i]`'s unit) on its leader.
    fn get_remote(&mut self, i: usize, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let rts = self.read_ts_checked()?;
        let reader = Arc::clone(&self.remote[i].reader);
        let mut out = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(super::remote::MAX_GET_KEYS) {
            let at = self.read_at_of(i, rts);
            let r = reader.get(&at, chunk)?;
            let mut rows = self.remote_rows(i, r)?;
            rows.resize(chunk.len(), None);
            out.extend(rows);
        }
        Ok(out)
    }

    fn note_pending(&mut self, ticket: &DurableTicket) {
        self.shared()
            .stats
            .pending_reads
            .fetch_add(1, Ordering::Relaxed);
        self.dep = std::mem::take(&mut self.dep).max(ticket.clone());
    }

    // ----- reads ----------------------------------------------------------

    /// Reads `key`: a plain read for [`ReadMode::Snapshot`], otherwise a
    /// locking read that waits on this thread (async callers lock first
    /// with [`Txn::lock`]).
    ///
    /// # Errors
    /// The store failed, or a lock error (see [`Txn::lock`]).
    pub fn get(&mut self, key: &[u8], mode: ReadMode) -> Result<Read<Option<Bytes>>> {
        let _engine = sprig_common::telemetry::engine::call();
        match LockRequest::for_mode(mode) {
            None => self.get_snapshot(key).map(Read::Ready),
            Some(req) => {
                let k = Bytes::copy_from_slice(key);
                match self.lock_get_blocking(&k, req)? {
                    Locked::Row(v) => Ok(Read::Ready(v)),
                    Locked::Skipped => Ok(Read::Ready(None)),
                }
            }
        }
    }

    /// A consistent (snapshot) read: this transaction's own writes, else
    /// the newest version at its read view.
    ///
    /// # Errors
    /// The transaction is not active, or the store failed.
    pub fn get_snapshot(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        let _engine = sprig_common::telemetry::engine::call();
        self.own_restart(|t| t.get_snapshot_once(key))
    }

    fn get_snapshot_once(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        self.check_since(key, None)?;
        let key = &*self.phys(key);
        self.ensure_active()?;
        if let Some(v) = self.writes.get(key) {
            return Ok(v.clone());
        }
        if let Some(i) = self.remote_of(key) {
            return Ok(self.get_remote(i, &[key])?.pop().flatten());
        }
        self.get_local(key)
    }

    /// [`Txn::get_snapshot`] of a physical key from this node's state.
    fn get_local(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        self.follow(key)?;
        let rts = self.read_ts_checked()?;
        if !self.shared().overlay.is_empty() {
            self.shared().prune(&*self.path);
            if let Some(p) = self.shared().overlay.read_at(key, rts) {
                self.note_pending(&p.ticket);
                self.check_led()?;
                return Ok(p.value);
            }
        }
        let v = mvcc::read_at(self.store(), key, rts)?.and_then(|v| v.value);
        self.check_led()?;
        Ok(v)
    }

    /// [`Txn::get_snapshot`] for several keys, in the order given: this
    /// transaction's own writes and versions still being applied first,
    /// the rest read from the store in key order through one cursor.
    ///
    /// # Errors
    /// The transaction is not active, or the store failed.
    pub fn get_snapshot_many(&mut self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let _engine = sprig_common::telemetry::engine::call();
        self.own_restart(|t| t.get_snapshot_many_once(keys))
    }

    fn get_snapshot_many_once(&mut self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        for k in keys {
            self.check_since(k, None)?;
        }
        let placed: Vec<std::borrow::Cow<'_, [u8]>> = keys.iter().map(|k| self.phys(k)).collect();
        let placed_refs: Vec<&[u8]> = placed.iter().map(AsRef::as_ref).collect();
        let keys = placed_refs.as_slice();
        self.ensure_active()?;
        let mut out: Vec<Option<Bytes>> = vec![None; keys.len()];
        let mut rest: Vec<usize> = Vec::with_capacity(keys.len());
        // With remote reads on: (index in `remote`, key indexes).
        let mut remote: Vec<(usize, Vec<usize>)> = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            if let Some(v) = self.writes.get(key) {
                out[i].clone_from(v);
            } else if self.remote_on
                && let Some(r) = self.remote_of(key)
            {
                match remote.iter_mut().find(|(x, _)| *x == r) {
                    Some((_, idx)) => idx.push(i),
                    None => remote.push((r, vec![i])),
                }
            } else {
                self.follow(key)?;
                rest.push(i);
            }
        }
        self.get_remote_units(remote, keys, &mut out)?;
        if rest.is_empty() {
            return Ok(out);
        }
        let rts = self.read_ts_checked()?;
        if !self.shared().overlay.is_empty() {
            self.shared().prune(&*self.path);
            let mut still = Vec::with_capacity(rest.len());
            for i in rest {
                if let Some(p) = self.shared().overlay.read_at(keys[i], rts) {
                    self.note_pending(&p.ticket);
                    out[i] = p.value;
                } else {
                    still.push(i);
                }
            }
            rest = still;
        }
        rest.sort_by(|a, b| keys[*a].cmp(keys[*b]));
        let sorted: Vec<&[u8]> = rest.iter().map(|&i| keys[i]).collect();
        let got = mvcc::read_many_at(self.store(), &sorted, rts)?;
        for (i, v) in rest.into_iter().zip(got) {
            out[i] = v.and_then(|v| v.value);
        }
        self.check_led()?;
        Ok(out)
    }

    /// [`Txn::get_snapshot_many`]'s keys of units read on their leaders
    /// elsewhere (`remote`: index in `self.remote`, indexes in `keys`),
    /// into `out`. Two or more units, each with keys for one get, are asked
    /// at once (`super::remote::get_all`, SE2450): the read waits for one
    /// round trip, not one per unit. Their answers are taken in unit order,
    /// and the first error is the read's, as when they were asked one
    /// after another (the later units' answers then go unused).
    fn get_remote_units(
        &mut self,
        remote: Vec<(usize, Vec<usize>)>,
        keys: &[&[u8]],
        out: &mut [Option<Bytes>],
    ) -> Result<()> {
        let one_get = remote
            .iter()
            .all(|(_, idx)| idx.len() <= super::remote::MAX_GET_KEYS);
        if remote.len() < 2 || !one_get {
            for (r, idx) in remote {
                let ks: Vec<&[u8]> = idx.iter().map(|&i| keys[i]).collect();
                for (i, v) in idx.into_iter().zip(self.get_remote(r, &ks)?) {
                    out[i] = v;
                }
            }
            return Ok(());
        }
        let rts = self.read_ts_checked()?;
        let parts: Vec<super::remote::GetPart<'_>> = remote
            .iter()
            .map(|(r, idx)| super::remote::GetPart {
                reader: Arc::clone(&self.remote[*r].reader),
                at: self.read_at_of(*r, rts),
                keys: idx.iter().map(|&i| keys[i]).collect(),
            })
            .collect();
        let got = super::remote::get_all(&parts);
        for ((r, idx), read) in remote.into_iter().zip(got) {
            let mut rows = self.remote_rows(r, read?)?;
            rows.resize(idx.len(), None);
            for (i, v) in idx.into_iter().zip(rows) {
                out[i] = v;
            }
        }
        Ok(())
    }

    /// The newest version of `key`, pending or applied, with its timestamp.
    fn latest(&mut self, key: &[u8]) -> Result<Option<(Ts, Option<Bytes>)>> {
        self.follow(key)?;
        if let Some(p) = self.shared().overlay.read_at(key, Ts::MAX) {
            self.note_pending(&p.ticket);
            return Ok(Some((p.ts, p.value)));
        }
        Ok(mvcc::read_latest(self.store(), key)?.map(|v| (v.ts, v.value)))
    }

    /// A current read without locking: this transaction's own write, else
    /// the latest committed version (pending included). Callers lock first.
    ///
    /// # Errors
    /// The transaction is not active, or the store failed.
    pub fn read_current(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        let _engine = sprig_common::telemetry::engine::call();
        let key = &*self.phys(key);
        self.ensure_active()?;
        if let Some(v) = self.writes.get(key) {
            return Ok(v.clone());
        }
        let v = if let Some(i) = self.part_of(key) {
            let k = Bytes::copy_from_slice(key);
            match run_now(self.part_call(i, LockOp::Current { key: k }, How::Blocking))? {
                LockReply::Value(v) => v,
                _ => {
                    return Err(SprigError::internal(
                        "a remote current read answered no value",
                    ));
                }
            }
        } else {
            self.latest(key)?.and_then(|(_, v)| v)
        };
        self.check_maps()?;
        Ok(v)
    }

    /// Reads up to `limit` live keys in `range`, in `dir` order. A plain
    /// read for [`ReadMode::Snapshot`]; otherwise a locking current read
    /// that waits on this thread, with the locks of [`Txn::scan_lock`].
    ///
    /// # Errors
    /// The store failed, or a lock error.
    pub fn scan(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        mode: ReadMode,
    ) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let _engine = sprig_common::telemetry::engine::call();
        if LockRequest::for_mode(mode).is_none() {
            return self.own_restart(|t| t.scan_once(range, dir, limit, mode));
        }
        self.scan_once(range, dir, limit, mode)
    }

    fn scan_once(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        mode: ReadMode,
    ) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let rows = match LockRequest::for_mode(mode) {
            None => {
                // A range of a unit read on its leader elsewhere needs no
                // catching up here.
                if !(self.remote_on && self.remote_of(&range.start).is_some()) {
                    self.follow(&range.start)?;
                }
                let rts = self.read_ts_checked()?;
                self.scan_at(range, dir, limit, rts)?
            }
            Some(req) => self.scan_lock_blocking(range, dir, limit, req)?,
        };
        Ok(rows.into_iter().map(|(k, v)| (k.to_vec(), v)).collect())
    }

    /// [`Txn::scan`] with [`ReadMode::Snapshot`], whose pages read on a
    /// unit's leader elsewhere carry `filter` (SE2240): bytes of the SQL
    /// layer the serving node may apply to leave out rows the caller's own
    /// filter refuses. The caller filters every row it gets again (a node
    /// that can't apply the filter answers every row), so the rows it keeps
    /// are those of [`Txn::scan`]. Rows of this node's state, and this
    /// transaction's own writes, are never filtered here. Besides the rows:
    /// how many the leaders read and left out (the caller's rows examined).
    /// A sharded range's batch may hold more than `limit` rows (every row
    /// up to where it was cut, [`Txn::scan_placed_filtered`]); a batch with
    /// fewer than `limit` is the range's last. An empty `filter` sends none:
    /// the batches of a sharded range are only cut, so a scan without one
    /// doesn't read each shard's `limit` rows for a batch that keeps about
    /// one shard's share of them (SE2242).
    ///
    /// # Errors
    /// As for [`Txn::scan`].
    #[allow(clippy::type_complexity)] // the rows of `scan`, and a count
    pub fn scan_filtered(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        filter: &Bytes,
    ) -> Result<(Vec<(Vec<u8>, Bytes)>, u64)> {
        /// Clears the thread's filter however the scan ends.
        struct Scope;
        impl Drop for Scope {
            fn drop(&mut self) {
                SCAN_FILTER.with(|f| *f.borrow_mut() = None);
            }
        }
        SCAN_FILTER.with(|f| *f.borrow_mut() = Some((filter.clone(), 0)));
        let _scope = Scope;
        let rows = self.scan(range, dir, limit, ReadMode::Snapshot)?;
        let left = SCAN_FILTER.with(|f| f.borrow().as_ref().map_or(0, |(_, n)| *n));
        Ok((rows, left))
    }

    /// Whether a snapshot scan of `range` reads some of it on a unit's
    /// leader elsewhere (a filter for [`Txn::scan_filtered`] is worth
    /// making). False whenever remote reads are off: one call, no lookup.
    pub fn reads_remotely(&mut self, range: &KeyRange) -> bool {
        if !self.remote_on {
            return false;
        }
        match self.place_range(range) {
            Some(parts) => parts
                .iter()
                .any(|p| p.end.is_some() && self.remote_of(&p.start).is_some()),
            None => range.end.is_some() && self.remote_of(&range.start).is_some(),
        }
    }

    /// How many parts a scan of `range` reads (its shards' pieces; 1 for
    /// a range of one unit): a batch of [`Txn::scan_filtered`] over a
    /// placed range holds about this many times its `limit` (SE2242).
    #[must_use]
    pub fn placed_parts(&self, range: &KeyRange) -> usize {
        self.place_range(range).map_or(1, |p| p.len().max(1))
    }

    /// Snapshot reads of several ranges, each up to `limit` live keys in
    /// ascending order, as [`Txn::scan`] with [`ReadMode::Snapshot`] gives
    /// them one by one, through one store cursor over `outer`, which must
    /// hold every range: many short ranges (a hop's adjacency prefixes)
    /// without making a store cursor for each.
    ///
    /// # Errors
    /// The transaction is not active, or the store failed.
    pub fn scan_many(
        &mut self,
        ranges: &[KeyRange],
        outer: &KeyRange,
        limit: usize,
    ) -> Result<Vec<Vec<(Bytes, Bytes)>>> {
        let _engine = sprig_common::telemetry::engine::call();
        self.own_restart(|t| t.scan_many_once(ranges, outer, limit))
    }

    fn scan_many_once(
        &mut self,
        ranges: &[KeyRange],
        outer: &KeyRange,
        limit: usize,
    ) -> Result<Vec<Vec<(Bytes, Bytes)>>> {
        self.ensure_active()?;
        if self.place_range(outer).is_some() {
            let rts = self.read_ts_checked()?;
            let mut out = Vec::with_capacity(ranges.len());
            for r in ranges {
                out.push(self.scan_at(r, Dir::Forward, limit, rts)?);
            }
            return Ok(out);
        }
        for r in ranges {
            self.follow(&r.start)?;
        }
        let rts = self.read_ts_checked()?;
        let path = Arc::clone(&self.path);
        let mut vs = VersionScan::new_multi(path.store(), outer, rts);
        let mut out = Vec::with_capacity(ranges.len());
        for r in ranges {
            vs.retarget(r);
            let (rows, _) = self.scan_rows_on(r, Dir::Forward, limit, rts, false, Some(&mut vs))?;
            out.push(
                rows.into_iter()
                    .filter_map(|x| x.value.map(|v| (x.key, v)))
                    .collect(),
            );
        }
        Ok(out)
    }

    /// A current read of a range without locking: up to `limit` live keys
    /// of `range` in `dir` order, each this transaction's own write, else
    /// the latest committed version (pending included). It opens no read
    /// view and takes no lock; nothing stops the rows from changing
    /// afterwards. Locking reads use [`Txn::scan_lock`].
    ///
    /// # Errors
    /// The transaction is not active, or the store failed.
    pub fn scan_current(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let _engine = sprig_common::telemetry::engine::call();
        let rows = self.scan_at(range, dir, limit, Ts::MAX)?;
        self.check_maps()?;
        Ok(rows)
    }

    /// Live keys in `range` at `at`, merged with this transaction's writes.
    fn scan_at(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        at: Ts,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if at != Ts::MAX {
            self.check_since(&range.start, Some(at))?;
        }
        if let Some(parts) = self.place_range(range) {
            self.prepare_copies(&parts, at);
            if SCAN_FILTER.with(|f| f.borrow().is_some()) {
                return self.scan_placed_filtered(parts, range, dir, limit, at);
            }
            let mut all = Vec::new();
            for r in &parts {
                let (rows, _) = self.scan_rows(r, dir, limit, at, false)?;
                all.extend(rows.into_iter().filter_map(|r| r.value.map(|v| (r.key, v))));
            }
            return Ok(merge_placed(all, dir, limit, &range.start));
        }
        let (rows, _) = self.scan_rows(range, dir, limit, at, false)?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.value.map(|v| (r.key, v)))
            .collect())
    }

    /// [`Txn::scan_at`] of a placed range whose remote pages carry a filter
    /// ([`Txn::scan_filtered`], SE2240). The parts read here go first: their
    /// rows aren't filtered, so they set the pace. A part that reached
    /// `limit` cuts the batch at its last key (the earliest such key, in
    /// scan order, of all the parts), and the parts read after it read no
    /// further than the cut, so a leader's filter doesn't read the rest of
    /// its shard for each batch only for the rows past the cut to be
    /// dropped. The rows are those up to the cut, in order, so the batch
    /// may hold more than `limit` rows; without a cut the range is done.
    fn scan_placed_filtered(
        &mut self,
        parts: Vec<KeyRange>,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        at: Ts,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let shard_at = |k: &[u8]| {
            k.get(8..12)
                .and_then(|b| b.try_into().ok())
                .map_or(0, u32::from_be_bytes)
        };
        let logical = shard_at(&range.start);
        let past = |cut: &[u8], k: &[u8]| match dir {
            Dir::Forward => k > cut,
            Dir::Reverse => k < cut,
        };
        let mut order: Vec<(bool, KeyRange)> = parts
            .into_iter()
            .map(|p| (p.end.is_some() && self.remote_of(&p.start).is_some(), p))
            .collect();
        order.sort_by_key(|(remote, _)| *remote);
        let mut cut: Option<Vec<u8>> = None;
        let mut all = Vec::new();
        for (_, mut r) in order {
            if let Some(c) = &cut {
                let c = crate::shards::with_shard(c, shard_at(&r.start));
                match dir {
                    Dir::Forward => {
                        let mut end = c;
                        end.push(0);
                        if r.end.as_ref().is_none_or(|e| end < *e) {
                            r.end = Some(end);
                        }
                    }
                    Dir::Reverse => {
                        if c > r.start {
                            r.start = c;
                        }
                    }
                }
                if r.end.as_ref().is_some_and(|e| *e <= r.start) {
                    continue;
                }
            }
            let (rows, exhausted) = self.scan_rows(&r, dir, limit, at, false)?;
            if !exhausted && let Some(last) = rows.last() {
                let last = crate::shards::with_shard(&last.key, logical);
                // The earliest cut holds: past it, a part cut there may
                // have rows not read yet.
                if cut
                    .as_ref()
                    .is_none_or(|c| past(last.as_slice(), c.as_slice()))
                {
                    cut = Some(last);
                }
            }
            all.extend(rows.into_iter().filter_map(|r| r.value.map(|v| (r.key, v))));
        }
        let mut rows = merge_placed(all, dir, usize::MAX, &range.start);
        if let Some(c) = cut {
            rows.retain(|(k, _)| !past(c.as_slice(), k.as_ref()));
        }
        Ok(rows)
    }

    /// With remote reads on, before a snapshot scan of `parts` (a placed
    /// range's pieces) at `at`: the readers of the pieces' units read
    /// elsewhere run the waits their reads need side by side
    /// (`super::remote::prepare_all`, SE2230: copies of several shards
    /// catch up at once, not one after another). Their errors are left to
    /// the reads.
    fn prepare_copies(&mut self, parts: &[KeyRange], at: Ts) {
        if !self.remote_on || at == Ts::MAX || parts.len() < 2 {
            return;
        }
        let mut items = Vec::new();
        for p in parts {
            if p.end.is_none() {
                continue;
            }
            if let Some(i) = self.remote_of(&p.start) {
                items.push((Arc::clone(&self.remote[i].reader), self.read_at_of(i, at)));
            }
        }
        super::remote::prepare_all(&items);
    }

    /// The keys of `range` as of `at`, merged with this transaction's
    /// writes, until `limit` live ones are found. With `want_dead`, keys
    /// whose newest version is another transaction's delete are reported
    /// too (they don't count towards `limit`). The flag is true when the
    /// range ran out before the limit.
    fn scan_rows(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        at: Ts,
        want_dead: bool,
    ) -> Result<(Vec<Seen>, bool)> {
        self.scan_rows_on(range, dir, limit, at, want_dead, None)
    }

    /// [`Txn::scan_rows`], through `ext`'s store cursor when given (a multi
    /// scan retargeted to `range`, [`Txn::scan_many`]).
    ///
    /// A scan with its own cursor reads the memtables and the block cache
    /// first; when it meets a block on disk it reads the range again, off
    /// the runtime's worker, so the worker's other sessions move to another
    /// thread for the disk's time, as point reads do (SE1547, SE1550). A
    /// scan that keeps blocks out of the cache (statistics) reads the disk
    /// at once.
    fn scan_rows_on(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        at: Ts,
        want_dead: bool,
        ext: Option<&mut VersionScan<'_>>,
    ) -> Result<(Vec<Seen>, bool)> {
        let got = match ext {
            Some(ext) => self.scan_rows_with(range, dir, limit, at, want_dead, Src::Ext(ext)),
            None if self.fill_cache => {
                match self.scan_rows_with(range, dir, limit, at, want_dead, Src::Cached) {
                    Ok(None) => mvcc::off_worker(|| {
                        self.scan_rows_with(range, dir, limit, at, want_dead, Src::Disk)
                    }),
                    r => r,
                }
            }
            None => self.scan_rows_with(range, dir, limit, at, want_dead, Src::Disk),
        };
        match got {
            // Only a cache-only pass comes back empty-handed.
            Ok(got) => Ok(got.unwrap_or_default()),
            // An uncertainty conflict a remote scan raised (SE1613).
            Err(e) => Err(self.read_error(e)),
        }
    }

    /// [`Txn::scan_rows_on`] from one source; `None` when a cache-only
    /// cursor met a block on disk (nothing was taken from the scan then).
    #[allow(clippy::too_many_lines)]
    fn scan_rows_with(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        at: Ts,
        want_dead: bool,
        src: Src<'_, '_>,
    ) -> Result<Option<(Vec<Seen>, bool)>> {
        self.ensure_active()?;
        if range.end.as_ref().is_some_and(|e| *e <= range.start) {
            return Ok(Some((Vec::new(), true)));
        }
        // A snapshot scan of a shard led elsewhere reads on its leader
        // (`super::remote`); current and locking reads stay here (SE142).
        let routable = self.remote_on
            && !matches!(src, Src::Ext(_))
            && !want_dead
            && at != Ts::MAX
            && range.end.is_some();
        let remote = if routable {
            self.remote_of(&range.start)
        } else {
            None
        };
        let mut remote_scan = remote.map(|i| {
            RemoteScan::new(
                Arc::clone(&self.remote[i].reader),
                self.read_at_of(i, at),
                range.clone(),
                dir,
                limit,
            )
            .with_filter(SCAN_FILTER.with(|f| {
                f.borrow()
                    .as_ref()
                    .map(|(b, _)| b.clone())
                    .filter(|b| !b.is_empty())
            }))
        });
        let mut pending = if remote_scan.is_some() {
            Vec::new()
        } else {
            self.follow(&range.start)?;
            self.shared().overlay.range_at(range, at)
        };
        if dir == Dir::Reverse {
            pending.reverse();
        }
        let order = |a: &[u8], b: &[u8]| match dir {
            Dir::Forward => a.cmp(b),
            Dir::Reverse => b.cmp(a),
        };
        let mut pending = pending.into_iter().peekable();
        let mut out = Vec::new();
        let mut live = 0;
        let mut exhausted = false;
        let mut dep = DurableTicket::Ready;
        {
            // This transaction's own writes in the range, read as the merge
            // reaches them: a batch takes `limit` rows, and copying every
            // buffered write past them made a scan over a range the
            // transaction already rewrote quadratic in the rows written.
            let clone = |(k, v): (&Bytes, &Option<Bytes>)| (k.clone(), v.clone());
            let own: Box<dyn Iterator<Item = (Bytes, Option<Bytes>)> + '_> = match dir {
                Dir::Forward => Box::new(self.writes.range(range).map(clone)),
                Dir::Reverse => Box::new(self.writes.range(range).rev().map(clone)),
            };
            let mut own = own.peekable();
            let mut local;
            let cached = matches!(src, Src::Cached);
            let store: &mut dyn Visible = if let Src::Ext(v) = src {
                v
            } else if let Some(r) = remote_scan.as_mut() {
                r
            } else if cached {
                local = VersionScan::new_cached(self.path.store(), range, dir, at);
                &mut local
            } else {
                local =
                    VersionScan::new_filling(self.path.store(), range, dir, at, self.fill_cache);
                &mut local
            };
            // The store's next row is read when the merge needs it, not
            // after the batch's last: a page read on a leader elsewhere
            // isn't fetched only to look at its first row (SE2242).
            let mut store_head = None;
            let mut store_next = true;
            while live < limit {
                if store_next {
                    store_head = store.next_visible()?;
                    if cached && store.missed() {
                        return Ok(None);
                    }
                    store_next = false;
                }
                // The first key (in scan order) among the three heads.
                let mut key: Option<Bytes> = None;
                for k in [
                    store_head.as_ref().map(|(k, _)| k),
                    pending.peek().map(|(k, _)| k),
                    own.peek().map(|(k, _)| k),
                ]
                .into_iter()
                .flatten()
                {
                    if key
                        .as_ref()
                        .is_none_or(|cur| order(k, cur) == CmpOrdering::Less)
                    {
                        key = Some(k.clone());
                    }
                }
                let Some(key) = key else {
                    exhausted = true;
                    break;
                };
                let mut best: Option<(Ts, Option<Bytes>)> = None;
                if store_head.as_ref().is_some_and(|(k, _)| *k == key) {
                    if let Some((_, v)) = store_head.take() {
                        best = Some((v.ts, v.value));
                    }
                    store_next = true;
                }
                if pending.peek().is_some_and(|(k, _)| *k == key)
                    && let Some((_, p)) = pending.next()
                    && best.as_ref().is_none_or(|(ts, _)| p.ts > *ts)
                {
                    dep = dep.max(p.ticket);
                    best = Some((p.ts, p.value));
                }
                let (ts, value, mine) = if own.peek().is_some_and(|(k, _)| *k == key) {
                    (None, own.next().and_then(|(_, v)| v), true)
                } else {
                    match best {
                        Some((ts, v)) => (Some(ts), v, false),
                        None => (None, None, false),
                    }
                };
                if value.is_some() {
                    live += 1;
                    out.push(Seen { key, ts, value });
                } else if want_dead && !mine && ts.is_some() {
                    out.push(Seen { key, ts, value });
                }
            }
        }
        if dep.index() > 0 {
            self.note_pending(&dep);
        }
        if let (Some(i), Some(r)) = (remote, remote_scan) {
            if r.filtered > 0 {
                SCAN_FILTER.with(|f| {
                    if let Some((_, n)) = f.borrow_mut().as_mut() {
                        *n = n.saturating_add(r.filtered);
                    }
                });
            }
            let u = &mut self.remote[i];
            u.observed = u.observed.max(r.observed);
        } else {
            self.check_led()?;
        }
        Ok(Some((out, exhausted)))
    }

    // ----- reads at a timestamp for another node (`super::remote`) -------

    /// A read-only transaction whose view is registered at `at` until it
    /// ends and that reads only this node's state (no follower reads, no
    /// remote reads); writes and locks are refused (1792). One view for
    /// the whole transaction (READ COMMITTED is read as REPEATABLE READ).
    /// `Engine::begin_at`, and the serving side of `Engine::read_at_keys` /
    /// `read_at_scan`.
    pub(crate) fn begin_read_at(path: Arc<dyn CommitPath>, mut opts: TxnOptions, at: Ts) -> Txn {
        opts.read_only = true;
        if opts.isolation == Isolation::ReadCommitted {
            opts.isolation = Isolation::RepeatableRead;
        }
        let mut t = Self::begin_on(path, opts);
        t.follows = false;
        t.remote_on = false;
        t.pinned = true;
        if let Some(v) = t.view.take() {
            t.shared().close_view(t.id, v);
        }
        t.view = Some(t.shared().open_view_at(t.id, at));
        t
    }

    /// The newest version at the view of each of `keys` (pending ones
    /// first), with its timestamp, in the order given.
    pub(crate) fn versions_at(&mut self, keys: &[&[u8]]) -> Result<Vec<VersionAt>> {
        self.ensure_active()?;
        let rts = self.read_ts_checked()?;
        let mut out: Vec<VersionAt> = vec![None; keys.len()];
        let mut pending: Vec<VersionAt> = vec![None; keys.len()];
        if !self.shared().overlay.is_empty() {
            self.shared().prune(&*self.path);
            for (i, k) in keys.iter().enumerate() {
                if let Some(p) = self.shared().overlay.read_at(k, rts) {
                    self.note_pending(&p.ticket);
                    pending[i] = Some((p.ts, p.value));
                }
            }
        }
        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_by(|a, b| keys[*a].cmp(keys[*b]));
        let sorted: Vec<&[u8]> = order.iter().map(|&i| keys[i]).collect();
        let got = mvcc::read_many_at(self.store(), &sorted, rts)?;
        for (i, v) in order.into_iter().zip(got) {
            out[i] = v.map(|v| (v.ts, v.value));
        }
        for (o, p) in out.iter_mut().zip(pending) {
            if let Some((pts, pv)) = p
                && o.as_ref().is_none_or(|(ts, _)| pts > *ts)
            {
                *o = Some((pts, pv));
            }
        }
        Ok(out)
    }

    /// Up to `limit` live keys of `range` at the view, in `dir` order, with
    /// each key's newest version's timestamp; with `dead`, keys whose
    /// newest version is a delete too (not counted). The flag: the range
    /// ran out.
    #[allow(clippy::type_complexity)]
    pub(crate) fn scan_versions(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        dead: bool,
    ) -> Result<(Vec<(Bytes, Option<Ts>, Option<Bytes>)>, bool)> {
        let at = self.read_ts_checked()?;
        let (rows, exhausted) = self.scan_rows(range, dir, limit, at, dead)?;
        Ok((
            rows.into_iter().map(|r| (r.key, r.ts, r.value)).collect(),
            exhausted,
        ))
    }

    /// The pending versions this transaction read (see `note_pending`),
    /// handed to the caller.
    pub(crate) fn take_dep(&mut self) -> DurableTicket {
        std::mem::take(&mut self.dep)
    }

    /// The newest version of `key` for a current read: this transaction's
    /// own write (no timestamp), else the latest committed one.
    fn current_version(&mut self, key: &[u8]) -> Result<(Option<Ts>, Option<Bytes>)> {
        if let Some(v) = self.writes.get(key) {
            return Ok((None, v.clone()));
        }
        Ok(match self.latest(key)? {
            Some((ts, v)) => (Some(ts), v),
            None => (None, None),
        })
    }

    // ----- locks ----------------------------------------------------------

    fn timeout_for(&self, wait: Wait) -> Option<Duration> {
        match wait {
            Wait::Seconds(n) => Some(Duration::from_secs(u64::from(n))),
            Wait::NoWait | Wait::SkipLocked => Some(Duration::ZERO),
            Wait::Block => self.opts.lock_wait_timeout,
        }
    }

    /// How long a queued request on `key` may wait: [`Txn::timeout_for`],
    /// with `innodb_lock_wait_timeout` capped at [`MULTI_UNIT_WAIT_CAP`] for
    /// a transaction with participants on several units (chapter 18's rule,
    /// the backstop of the deadlock detector across nodes, SE43). A
    /// session's smaller value wins; `WAIT n` is the statement's own.
    /// Also says whether the cap cut the limit.
    fn wait_limit(&self, wait: Wait, key: &[u8]) -> (Option<Duration>, bool) {
        let limit = self.timeout_for(wait);
        if wait != Wait::Block || limit.is_some_and(|d| d <= MULTI_UNIT_WAIT_CAP) {
            return (limit, false);
        }
        let path = &self.path;
        if self
            .shared()
            .locks
            .spans_units(self.id, key, |k| path.unit_of(k))
        {
            return (Some(MULTI_UNIT_WAIT_CAP), true);
        }
        (limit, false)
    }

    /// Whether a request with this wait policy may queue. One that would
    /// give up at once (`NOWAIT`, `SKIP LOCKED`, a zero timeout) never
    /// does, so it can't be picked, or pick anyone, as a deadlock victim.
    fn may_queue(&self, wait: Wait) -> bool {
        matches!(wait, Wait::Block | Wait::Seconds(_))
            && self.timeout_for(wait) != Some(Duration::ZERO)
    }

    fn si_applies(&self, req: &LockRequest) -> bool {
        req.check_snapshot
            && self.opts.snapshot_isolation
            && self.opts.persona == Persona::MariaDb
            && matches!(
                self.opts.isolation,
                Isolation::RepeatableRead | Isolation::Serializable
            )
            && self.view.is_some()
    }

    /// Whether locking reads take gap locks: every level but READ COMMITTED.
    fn gap_locks(&self) -> bool {
        self.opts.isolation != Isolation::ReadCommitted
    }

    /// MariaDB's snapshot-isolation check: the row's last writer must be
    /// visible to the read view.
    fn check_snapshot(&mut self, key: &[u8], req: &LockRequest) -> Result<()> {
        if !self.si_applies(req) || self.writes.get(key).is_some() {
            return Ok(());
        }
        let Some(rts) = self.view else {
            return Ok(());
        };
        if let Some((ts, _)) = self.latest(key)?
            && ts > rts
        {
            return Err(self.abort(AbortReason::CheckRead, errors::check_read("")));
        }
        Ok(())
    }

    /// 1020 if a version stamped `ts` is newer than the read view.
    fn check_version(&mut self, si: bool, ts: Option<Ts>) -> Result<()> {
        if si
            && let (Some(ts), Some(rts)) = (ts, self.view)
            && ts > rts
        {
            return Err(self.abort(AbortReason::CheckRead, errors::check_read("")));
        }
        Ok(())
    }

    fn nowait_error(&mut self) -> SprigError {
        let e = match self.opts.persona {
            Persona::MariaDb => errors::lock_wait_timeout(),
            Persona::MySql => errors::lock_nowait(),
        };
        self.statement_error(e)
    }

    /// A statement-level lock error: the statement's writes go, its locks
    /// stay; with `rollback_on_timeout` the whole transaction goes.
    fn statement_error(&mut self, e: SprigError) -> SprigError {
        if self.opts.rollback_on_timeout {
            return self.abort(
                AbortReason::Timeout {
                    rollback_on_timeout: true,
                },
                e,
            );
        }
        self.rollback_statement();
        e
    }

    /// A handle another thread can use to end this transaction's lock wait
    /// (`KILL QUERY`, a statement time limit).
    #[must_use]
    pub fn interrupt_handle(&self) -> InterruptHandle {
        InterruptHandle {
            flag: self.interrupt.clone(),
            locks: self.shared().locks.clone(),
            txn: self.id,
        }
    }

    /// The interrupt's error. Only the statement is rolled back; its locks
    /// stay.
    fn interrupted_error(&mut self, why: Interrupt) -> SprigError {
        self.rollback_statement();
        match (why, self.opts.persona) {
            (Interrupt::Kill, _) => errors::query_interrupted(),
            (Interrupt::StatementTimeout, Persona::MariaDb) => errors::statement_timeout_mariadb(),
            (Interrupt::StatementTimeout, Persona::MySql) => errors::statement_timeout_mysql(),
        }
    }

    fn interrupted(&self) -> Option<Interrupt> {
        match self.interrupt.load(Ordering::Acquire) {
            0 => None,
            1 => Some(Interrupt::Kill),
            _ => Some(Interrupt::StatementTimeout),
        }
    }

    /// 1213 if the leadership of a unit whose locks the transaction holds
    /// or waited for left this node, or if the deadlock detector across
    /// nodes chose it (SE43): the transaction is rolled back.
    pub(super) fn check_doomed(&mut self) -> Result<()> {
        match self.shared().locks.doom_of(self.id) {
            None => Ok(()),
            Some(crate::locks::Doom::LeaderChange) => {
                Err(self.abort(AbortReason::LeaderChange, errors::leader_lost()))
            }
            // The deadlock detector across nodes chose it (SE43).
            Some(crate::locks::Doom::Deadlock) => {
                Err(self.abort(AbortReason::Deadlock, errors::deadlock()))
            }
        }
    }

    fn check_interrupt(&mut self) -> Result<()> {
        self.check_doomed()?;
        match self.interrupted() {
            None => Ok(()),
            Some(why) => Err(self.interrupted_error(why)),
        }
    }

    /// Turns the lock table's answer into a grant, waiting if it must.
    /// `None`: `SKIP LOCKED` skipped the row.
    async fn settle(&mut self, got: Acquire, wait: Wait, how: How) -> Result<Option<Grant>> {
        if let Err(e) = self.check_doomed() {
            if let Acquire::Wait(w) = got {
                drop(w);
            }
            return Err(e);
        }
        match got {
            Acquire::Granted { fresh, upgrade } => Ok(Some(Grant {
                new: fresh && !upgrade,
                waited: false,
            })),
            Acquire::Wait(w) => {
                // An interrupt that arrived before the request was queued
                // found no wait to end.
                if let Some(why) = self.interrupted() {
                    drop(w);
                    return Err(self.interrupted_error(why));
                }
                let new = !w.is_upgrade() && !w.is_insert_intention();
                let (limit, capped) = self.wait_limit(wait, w.key());
                let out = match how {
                    How::Async => w.wait(limit).await,
                    How::Blocking => w.wait_blocking(limit),
                };
                match out {
                    WaitOutcome::Granted => Ok(Some(Grant { new, waited: true })),
                    WaitOutcome::TimedOut => {
                        if capped {
                            self.shared()
                                .locks
                                .stats
                                .capped_timeouts
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        Err(self.statement_error(errors::lock_wait_timeout()))
                    }
                    WaitOutcome::Deadlock => {
                        Err(self.abort(AbortReason::Deadlock, errors::deadlock()))
                    }
                    WaitOutcome::Interrupted(why) => {
                        self.check_doomed()?;
                        Err(self.interrupted_error(why))
                    }
                }
            }
            Acquire::WouldWait if wait == Wait::SkipLocked => Ok(None),
            Acquire::WouldWait if wait == Wait::NoWait => Err(self.nowait_error()),
            // A zero timeout: the wait is over before it starts.
            Acquire::WouldWait => Err(self.statement_error(errors::lock_wait_timeout())),
            Acquire::Deadlock => Err(self.abort(AbortReason::Deadlock, errors::deadlock())),
            Acquire::TableFull => {
                Err(self.abort(AbortReason::LockTableFull, errors::lock_table_full()))
            }
            Acquire::Closed => Err(self.abort(AbortReason::LeaderChange, errors::leader_lost())),
        }
    }

    /// Takes a record lock, waiting per `wait`. No snapshot check.
    async fn acquire(
        &mut self,
        key: &Bytes,
        mode: LockMode,
        wait: Wait,
        how: How,
    ) -> Result<Option<Grant>> {
        self.ensure_writable()?;
        self.sync_weight();
        let got = self.shared().locks.acquire(
            self.id,
            &self.weight,
            key,
            mode,
            self.may_queue(wait),
            self.opts.deadlock_detect,
        );
        let grant = self.settle(got, wait, how).await?;
        if let Some(g) = grant {
            self.note_grant(key, mode, g);
        }
        Ok(grant)
    }

    /// Takes `mode` on the live rows of `rows`, in order, under one latch,
    /// as far as nothing is in the way ([`LockTable::acquire_run`]); `new`
    /// gets, per row locked, whether this request created the lock. The
    /// rest are locked one by one, waiting as they must.
    fn acquire_rows(&mut self, rows: &[Seen], mode: LockMode, new: &mut Vec<bool>) {
        new.clear();
        self.sync_weight();
        let live = || rows.iter().filter(|r| r.value.is_some()).map(|r| &r.key);
        self.shared()
            .locks
            .acquire_run(self.id, &self.weight, live(), mode, new);
        for (key, &fresh) in live().zip(new.iter()) {
            self.note_grant(
                key,
                mode,
                Grant {
                    new: fresh,
                    waited: false,
                },
            );
        }
    }

    /// Takes a record lock only if nobody is in the way. `None`: it would
    /// have to wait.
    fn try_acquire(&mut self, key: &Bytes, mode: LockMode) -> Result<Option<Grant>> {
        self.ensure_writable()?;
        self.sync_weight();
        let got = self
            .shared()
            .locks
            .acquire(self.id, &self.weight, key, mode, false, false);
        match got {
            Acquire::Granted { fresh, upgrade } => {
                let g = Grant {
                    new: fresh && !upgrade,
                    waited: false,
                };
                self.note_grant(key, mode, g);
                Ok(Some(g))
            }
            Acquire::TableFull => {
                Err(self.abort(AbortReason::LockTableFull, errors::lock_table_full()))
            }
            Acquire::Closed => Err(self.abort(AbortReason::LeaderChange, errors::leader_lost())),
            Acquire::Wait(_) | Acquire::WouldWait | Acquire::Deadlock => Ok(None),
        }
    }

    fn note_grant(&mut self, key: &Bytes, mode: LockMode, g: Grant) {
        if g.new {
            self.locks_made += 1;
        }
        if mode == LockMode::Exclusive && !self.xlocked.contains_key(key) {
            self.xlocked.insert(key.clone(), 0);
        }
        if g.new && self.opts.isolation == Isolation::ReadCommitted {
            self.stmt_fresh.push(key.clone());
        }
    }

    /// Gives back a record lock this request was the first to take.
    fn release_new(&mut self, key: &Bytes, g: Grant) {
        if !g.new {
            return;
        }
        self.locks_made = self.locks_made.saturating_sub(1);
        self.xlocked.remove(key);
        if let Some(pos) = self.stmt_fresh.iter().rposition(|k| k == key) {
            self.stmt_fresh.swap_remove(pos);
        }
        self.shared().locks.unlock(self.id, key);
    }

    /// Takes a gap lock over `[lo, hi)`; see [`LockTable::gap_acquire`].
    fn gap(&mut self, lo: &Pos, hi: &Pos, reverse: bool, stop: bool) -> Result<Option<Bytes>> {
        self.ensure_writable()?;
        match self
            .shared()
            .locks
            .gap_acquire(self.id, &self.weight, lo, hi, reverse, stop)
        {
            GapAcquire::Granted => Ok(None),
            GapAcquire::StoppedAt(k) => Ok(Some(k)),
            GapAcquire::TableFull => {
                Err(self.abort(AbortReason::LockTableFull, errors::lock_table_full()))
            }
        }
    }

    async fn lock_core(
        &mut self,
        key: &Bytes,
        req: &LockRequest,
        how: How,
    ) -> Result<Option<Grant>> {
        self.hold_map(key)?;
        let placed = self.phys_bytes(key);
        let key = &placed;
        if let Some(i) = self.part_of(key) {
            let r = self
                .part_call(
                    i,
                    LockOp::Lock {
                        key: key.clone(),
                        req: *req,
                    },
                    how,
                )
                .await?;
            let granted = r == LockReply::Granted(true);
            if granted && req.mode == LockMode::Exclusive {
                self.xlocked.entry(key.clone()).or_insert(0);
            }
            self.check_maps()?;
            return Ok(granted.then_some(Grant {
                new: false,
                waited: false,
            }));
        }
        self.ensure_active()?;
        self.ensure_writable()?;
        self.check_interrupt()?;
        // A writer that already committed past the view fails at once,
        // without waiting.
        self.check_snapshot(key, req)?;
        let grant = self.acquire(key, req.mode, req.wait, how).await?;
        if grant.is_some() {
            // An active writer we waited for may have committed meanwhile.
            self.check_snapshot(key, req)?;
            self.charge_locks()?;
            self.check_maps()?;
        }
        Ok(grant)
    }

    /// Takes a record lock on `key`, and nothing else: no gap lock at any
    /// isolation level. Returns false when `SKIP LOCKED` skipped it.
    ///
    /// # Errors
    /// 1205 (timeout, MariaDB `NOWAIT`), 3572 (MySQL `NOWAIT`) or 1317/1969
    /// (interrupted) with the statement rolled back; 1213, 1020 or 1206 with
    /// the whole transaction rolled back.
    pub async fn lock(&mut self, key: &Bytes, req: LockRequest) -> Result<bool> {
        let _engine = sprig_common::telemetry::engine::call();
        Ok(self.lock_core(key, &req, How::Async).await?.is_some())
    }

    /// Blocking form of [`Txn::lock`], for threads outside a runtime.
    ///
    /// # Errors
    /// As for [`Txn::lock`].
    pub fn lock_blocking(&mut self, key: &Bytes, req: LockRequest) -> Result<bool> {
        let _engine = sprig_common::telemetry::engine::call();
        Ok(run_now(self.lock_core(key, &req, How::Blocking))?.is_some())
    }

    async fn lock_get_core(&mut self, key: &Bytes, req: &LockRequest, how: How) -> Result<Locked> {
        self.hold_map(key)?;
        let placed = self.phys_bytes(key);
        let key = &placed;
        if let Some(i) = self.part_of(key) {
            let r = self
                .part_call(
                    i,
                    LockOp::Get {
                        key: key.clone(),
                        req: *req,
                    },
                    how,
                )
                .await?;
            let LockReply::Row(locked) = r else {
                return Err(SprigError::internal(
                    "a remote locking read answered no row",
                ));
            };
            if req.mode == LockMode::Exclusive && matches!(locked, Locked::Row(Some(_))) {
                self.xlocked.entry(key.clone()).or_insert(PART_EXISTS);
            }
            self.check_maps()?;
            // This transaction's own write wins.
            return Ok(match (locked, self.writes.get(key)) {
                (Locked::Row(_), Some(own)) => Locked::Row(own.clone()),
                (l, _) => l,
            });
        }
        let Some(grant) = self.lock_core(key, req, how).await? else {
            return Ok(Locked::Skipped);
        };
        let v = self.read_current(key)?;
        if v.is_none() {
            self.missed(key, grant)?;
        }
        Ok(Locked::Row(v))
    }

    /// A locking read found no row at `key`. Under READ COMMITTED nothing
    /// stays locked. Otherwise the place where the row would be is closed
    /// to other transactions' inserts with a gap lock, and the record lock
    /// is given back: two transactions may both hold the gap, as two
    /// `SELECT … FOR UPDATE` on a missing row both succeed.
    fn missed(&mut self, key: &Bytes, grant: Grant) -> Result<()> {
        if self.writes.get(key).is_some() {
            // Deleted by this transaction: the lock guards its own write.
            return Ok(());
        }
        if self.gap_locks() {
            self.gap(
                &Pos::at(key.clone()),
                &Pos::after(key.clone()),
                false,
                false,
            )?;
        }
        self.release_new(key, grant);
        Ok(())
    }

    /// A locking read of one key (`FOR UPDATE`, `FOR SHARE`, DML's read
    /// phase on a unique equality): lock, then read the latest committed
    /// version. A row that is found stays record-locked. For a missing row,
    /// REPEATABLE READ and SERIALIZABLE keep a gap lock on the place it
    /// would be (other transactions can't insert it), and READ COMMITTED
    /// keeps nothing.
    ///
    /// # Errors
    /// As for [`Txn::lock`].
    pub async fn lock_get(&mut self, key: &Bytes, req: LockRequest) -> Result<Locked> {
        let _engine = sprig_common::telemetry::engine::call();
        self.lock_get_core(key, &req, How::Async).await
    }

    /// Blocking form of [`Txn::lock_get`].
    ///
    /// # Errors
    /// As for [`Txn::lock`].
    pub fn lock_get_blocking(&mut self, key: &Bytes, req: LockRequest) -> Result<Locked> {
        let _engine = sprig_common::telemetry::engine::call();
        run_now(self.lock_get_core(key, &req, How::Blocking))
    }

    /// READ COMMITTED's early unlock of a row that failed the `WHERE`: gives
    /// back the record lock if the current statement was the first to take
    /// it and the transaction hasn't written the row. At other isolation
    /// levels, and for locks from earlier statements, it does nothing.
    pub fn unlock(&mut self, key: &Bytes) {
        let _engine = sprig_common::telemetry::engine::call();
        let placed = self.phys_bytes(key);
        let key = &placed;
        if self.opts.isolation != Isolation::ReadCommitted || self.writes.get(key).is_some() {
            return;
        }
        if let Some(i) = self.part_of(key) {
            if let Ok(LockReply::Granted(true)) =
                run_now(self.part_call(i, LockOp::Unlock { key: key.clone() }, How::Blocking))
            {
                self.xlocked.remove(key);
            }
            return;
        }
        if let Some(pos) = self.stmt_fresh.iter().rposition(|k| k == key) {
            self.stmt_fresh.swap_remove(pos);
            self.xlocked.remove(key);
            self.locks_made = self.locks_made.saturating_sub(1);
            self.shared().locks.unlock(self.id, key);
        }
    }

    /// Takes a gap lock on every place in `range` and no record lock: other
    /// transactions can't insert into the range until this one ends. It is
    /// granted at once (gap locks never wait). A foreign-key check that
    /// finds no parent row uses it. READ COMMITTED takes no gap locks, so
    /// there it does nothing.
    ///
    /// # Errors
    /// 1206 with the whole transaction rolled back.
    pub fn lock_gap(&mut self, range: &KeyRange) -> Result<()> {
        let _engine = sprig_common::telemetry::engine::call();
        self.ensure_active()?;
        self.ensure_writable()?;
        if !self.gap_locks() {
            return Ok(());
        }
        self.hold_map(&range.start)?;
        if let Some(parts) = self.place_range(range) {
            for r in &parts {
                self.lock_gap(r)?;
            }
            return Ok(());
        }
        if let Some(i) = self.part_of(&range.start) {
            run_now(self.part_call(
                i,
                LockOp::Gap {
                    range: range.clone(),
                },
                How::Blocking,
            ))?;
            return Ok(());
        }
        let lo = Pos::at(Bytes::copy_from_slice(&range.start));
        let hi = range
            .end
            .as_ref()
            .map_or(Pos::End, |e| Pos::at(Bytes::copy_from_slice(e)));
        self.gap(&lo, &hi, false, false).map(|_| ())
    }

    // ----- locking scans ------------------------------------------------------

    /// A locking range read (`SELECT … FOR UPDATE` / `FOR SHARE`, the read
    /// phase of `UPDATE` and `DELETE`): up to `limit` live rows of `range`
    /// in `dir` order, each the latest committed version (or this
    /// transaction's own write), each record-locked in `req.mode`.
    ///
    /// Under REPEATABLE READ and SERIALIZABLE the scanned stretch is also
    /// gap-locked: from the range's first bound to its end bound, or to the
    /// last row returned when `limit` stops the scan early. Until this
    /// transaction ends no other transaction can insert into that stretch,
    /// so repeating the read returns the same rows. A row another
    /// transaction has inserted but not committed is waited for. Under READ
    /// COMMITTED only the returned rows are locked.
    ///
    /// `SKIP LOCKED` leaves out rows another transaction has locked;
    /// `NOWAIT` and `WAIT n` apply to each lock. With snapshot isolation
    /// (MariaDB), `req.check_snapshot` raises 1020 for a row changed or
    /// deleted since the read view.
    ///
    /// # Errors
    /// As for [`Txn::lock`], or the store failed.
    pub async fn scan_lock(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        req: LockRequest,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let _engine = sprig_common::telemetry::engine::call();
        self.scan_lock_placed(range, dir, limit, req, None, false, How::Async)
            .await
    }

    /// Blocking form of [`Txn::scan_lock`].
    ///
    /// # Errors
    /// As for [`Txn::scan_lock`].
    pub fn scan_lock_blocking(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        req: LockRequest,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let _engine = sprig_common::telemetry::engine::call();
        run_now(self.scan_lock_placed(range, dir, limit, req, None, false, How::Blocking))
    }

    /// [`Txn::scan_lock`] with the statement's `WHERE` as `keep(key,
    /// value)`: only rows it accepts are returned and counted against
    /// `limit`.
    ///
    /// Under REPEATABLE READ and SERIALIZABLE every scanned row stays
    /// locked, accepted or not, as `InnoDB` keeps them. Under READ COMMITTED
    /// a rejected row is unlocked again (if this statement locked it).
    ///
    /// `semi_consistent` asks for READ COMMITTED's semi-consistent read,
    /// which `UPDATE` and `DELETE` use when they scan the primary key: a row
    /// another transaction has locked is first judged on its latest
    /// committed version, and skipped without waiting if `keep` rejects it;
    /// if `keep` accepts it, the scan waits for the lock and judges the row
    /// again. It applies only under READ COMMITTED, and not to a MariaDB
    /// session with snapshot isolation on (MariaDB waits there); elsewhere
    /// the flag is ignored. `keep` may therefore be called twice for a row.
    ///
    /// # Errors
    /// As for [`Txn::scan_lock`].
    pub async fn scan_lock_where<F>(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        req: LockRequest,
        semi_consistent: bool,
        mut keep: F,
    ) -> Result<Vec<(Bytes, Bytes)>>
    where
        F: FnMut(&[u8], &[u8]) -> bool + Send,
    {
        let _engine = sprig_common::telemetry::engine::call();
        let keep: RowPred<'_> = &mut keep;
        self.scan_lock_placed(
            range,
            dir,
            limit,
            req,
            Some(keep),
            semi_consistent,
            How::Async,
        )
        .await
    }

    /// Blocking form of [`Txn::scan_lock_where`].
    ///
    /// # Errors
    /// As for [`Txn::scan_lock`].
    pub fn scan_lock_where_blocking<F>(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        req: LockRequest,
        semi_consistent: bool,
        mut keep: F,
    ) -> Result<Vec<(Bytes, Bytes)>>
    where
        F: FnMut(&[u8], &[u8]) -> bool + Send,
    {
        let _engine = sprig_common::telemetry::engine::call();
        let keep: RowPred<'_> = &mut keep;
        run_now(self.scan_lock_placed(
            range,
            dir,
            limit,
            req,
            Some(keep),
            semi_consistent,
            How::Blocking,
        ))
    }

    /// Whether READ COMMITTED scans of this session may judge a locked row
    /// on its committed version instead of waiting.
    fn semi_consistent_allowed(&self) -> bool {
        self.opts.isolation == Isolation::ReadCommitted
            && !(self.opts.persona == Persona::MariaDb && self.opts.snapshot_isolation)
    }

    /// [`Txn::scan_lock_core`] over each shard of a sharded object's range,
    /// merged; over the range itself otherwise.
    #[allow(clippy::too_many_arguments)]
    async fn scan_lock_placed(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        req: LockRequest,
        mut keep: Option<RowPred<'_>>,
        semi_consistent: bool,
        how: How,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.hold_map(&range.start)?;
        let Some(parts) = self.place_range(range) else {
            if let Some(i) = self.part_of(&range.start) {
                let rows = self.part_scan(i, range, dir, limit, req, keep, how).await?;
                self.check_maps()?;
                return Ok(rows);
            }
            return self
                .scan_lock_core(range, dir, limit, req, keep, semi_consistent, how)
                .await;
        };
        let mut all = Vec::new();
        for r in &parts {
            let k: Option<RowPred<'_>> = match keep.as_mut() {
                Some(f) => Some(&mut **f),
                None => None,
            };
            if let Some(i) = self.part_of(&r.start) {
                all.extend(self.part_scan(i, r, dir, limit, req, k, how).await?);
                continue;
            }
            all.extend(
                self.scan_lock_core(r, dir, limit, req, k, semi_consistent, how)
                    .await?,
            );
        }
        self.check_maps()?;
        Ok(merge_placed(all, dir, limit, &range.start))
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn scan_lock_core(
        &mut self,
        range: &KeyRange,
        dir: Dir,
        limit: usize,
        req: LockRequest,
        mut keep: Option<RowPred<'_>>,
        semi_consistent: bool,
        how: How,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.ensure_active()?;
        self.ensure_writable()?;
        self.check_interrupt()?;
        let gaps = self.gap_locks();
        let semi = semi_consistent && keep.is_some() && self.semi_consistent_allowed();
        let si = self.si_applies(&req);
        // A reader that skips locked rows doesn't wait for rows being
        // inserted either.
        let stop = req.wait != Wait::SkipLocked;
        let fwd = dir == Dir::Forward;
        let first = Pos::at(Bytes::copy_from_slice(&range.start));
        let last = range
            .end
            .as_ref()
            .map_or(Pos::End, |e| Pos::at(Bytes::copy_from_slice(e)));
        // The scan moves from `pos` towards `goal`.
        let (mut pos, goal) = if fwd { (first, last) } else { (last, first) };
        let edge = |key: &Bytes| {
            if fwd {
                Pos::after(key.clone())
            } else {
                Pos::at(key.clone())
            }
        };
        let between = |a: &Pos, b: &Pos| {
            if fwd {
                range_between(a, b)
            } else {
                range_between(b, a)
            }
        };
        let mut out: Vec<(Bytes, Bytes)> = Vec::new();
        while out.len() < limit {
            self.check_interrupt()?;
            let n = (limit - out.len()).min(SCAN_CHUNK);
            let Some(sub) = between(&pos, &goal) else {
                break;
            };
            let mut seq = self.shared().commit_seq();
            let (mut rows, mut exhausted) = self.scan_rows(&sub, dir, n, Ts::MAX, si)?;
            // How far this round looks: to the last row read, or to the
            // range's end when the rows ran out.
            let last_live = |rows: &[Seen]| {
                rows.iter()
                    .rev()
                    .find(|r| r.value.is_some())
                    .map(|r| edge(&r.key))
            };
            let mut reach = if exhausted {
                goal.clone()
            } else {
                last_live(&rows).unwrap_or_else(|| goal.clone())
            };
            let mut stopped: Option<Bytes> = None;
            if gaps {
                // Close the stretch to inserts before trusting what was
                // read from it.
                let (lo, hi) = if fwd { (&pos, &reach) } else { (&reach, &pos) };
                if let Some(k) = self.gap(lo, hi, !fwd, stop)? {
                    reach = if fwd {
                        Pos::at(k.clone())
                    } else {
                        Pos::after(k.clone())
                    };
                    stopped = Some(k);
                }
                let now = self.shared().commit_seq();
                if now == seq {
                    if let Some(p) = &stopped {
                        rows.retain(|r| if fwd { r.key < *p } else { r.key > *p });
                    }
                } else if let Some(held) = between(&pos, &reach) {
                    // A commit was queued between the read and the gap
                    // lock, and it may have inserted into the stretch. Read
                    // it again now that nothing more can be inserted.
                    seq = now;
                    let (again, done) = self.scan_rows(&held, dir, n, Ts::MAX, si)?;
                    rows = again;
                    if !done {
                        // More rows in the stretch than this round takes.
                        if let Some(r) = last_live(&rows) {
                            reach = r;
                        }
                        stopped = None;
                        exhausted = false;
                    }
                } else {
                    rows.clear();
                }
            }
            // The rows read are locked in one go as far as nobody is in the
            // way (`rows` holds at most what this round may return, so
            // every live row is visited below).
            let mut run = Vec::new();
            if !semi {
                self.check_doomed()?;
                self.acquire_rows(&rows, req.mode, &mut run);
            }
            let mut run = run.into_iter();
            for Seen { key, ts, value } in rows {
                if out.len() >= limit {
                    break;
                }
                self.check_version(si, ts)?;
                let Some(mut val) = value else {
                    continue;
                };
                let mut grant = run.next().map(|new| Grant { new, waited: false });
                if grant.is_none() && semi {
                    grant = self.try_acquire(&key, req.mode)?;
                    if grant.is_none()
                        && let Some(k) = keep.as_mut()
                        && !(*k)(&key, &val)
                    {
                        // Locked by another transaction, and its committed
                        // version doesn't match: skip it without waiting.
                        continue;
                    }
                }
                let grant = match grant {
                    Some(g) => g,
                    None => match self.acquire(&key, req.mode, req.wait, how).await? {
                        Some(g) => g,
                        None => continue,
                    },
                };
                if grant.waited || self.shared().commit_seq() != seq {
                    // The row may have changed since it was read.
                    let (ts, now) = self.current_version(&key)?;
                    self.check_version(si, ts)?;
                    let Some(v) = now else {
                        // Gone meanwhile: nothing to keep a lock on (the
                        // gap lock, where there is one, covers its place).
                        self.release_new(&key, grant);
                        continue;
                    };
                    val = v;
                }
                if let Some(k) = keep.as_mut()
                    && !(*k)(&key, &val)
                {
                    if !gaps {
                        // READ COMMITTED gives back the lock on a row that
                        // fails the `WHERE`, if this visit took it.
                        self.release_new(&key, grant);
                    }
                    continue;
                }
                out.push((key, val));
            }
            if out.len() >= limit {
                break;
            }
            if let Some(p) = stopped {
                // Another transaction holds this key exclusively and may be
                // inserting it: wait for the key like for any locked row,
                // then see whether a row is there.
                if let Some(grant) = self.acquire(&p, req.mode, req.wait, how).await? {
                    self.gap(&Pos::at(p.clone()), &Pos::after(p.clone()), false, false)?;
                    let (ts, now) = self.current_version(&p)?;
                    self.check_version(si, ts)?;
                    if now.is_none() && self.writes.get(&p).is_none() {
                        // No row came of it (its inserter rolled back, or
                        // the key was only locked): the gap lock on its
                        // place is enough.
                        self.release_new(&p, grant);
                    }
                    if let Some(v) = now {
                        let kept = match keep.as_mut() {
                            Some(k) => (*k)(&p, &v),
                            None => true,
                        };
                        if kept {
                            out.push((p.clone(), v));
                        }
                    }
                }
                pos = edge(&p);
                continue;
            }
            if exhausted {
                break;
            }
            pos = reach;
        }
        self.charge_locks()?;
        self.check_maps()?;
        Ok(out)
    }

    // ----- inserts --------------------------------------------------------------

    /// Whether no other transaction's gap lock covers `key` right now. With
    /// the key's X lock held this settles it: a range read that comes later
    /// stops at the lock.
    fn gap_free(&mut self, key: &Bytes) -> bool {
        let got = self
            .shared()
            .locks
            .insert_intent(self.id, &self.weight, key, false, false);
        matches!(got, Acquire::Granted { .. })
    }

    /// Marks `key` as having passed the insert's gap check in the current
    /// statement, so the `put` that follows doesn't repeat it.
    fn insert_passed(&mut self, key: &Bytes) {
        let seq = self.stmt_seq;
        if let Some(passed) = self.xlocked.get_mut(key) {
            *passed = seq;
        }
    }

    /// An insert's wait for the gap locks other transactions hold over
    /// `key` (its insert intention). Returns once those are gone; a new one
    /// may have appeared, so the caller checks again with the X lock held.
    async fn insert_wait(&mut self, key: &Bytes, wait: Wait, how: How) -> Result<()> {
        if let Some(passed) = self.xlocked.get_mut(key) {
            *passed = 0;
        }
        self.sync_weight();
        let got = self.shared().locks.insert_intent(
            self.id,
            &self.weight,
            key,
            self.may_queue(wait),
            self.opts.deadlock_detect,
        );
        self.settle(got, wait, how).await.map(|_| ())
    }

    /// Gives back every lock this transaction holds on `key`.
    fn drop_record(&mut self, key: &Bytes) {
        self.release_new(
            key,
            Grant {
                new: true,
                waited: false,
            },
        );
    }

    async fn lock_insert_core(
        &mut self,
        key: &Bytes,
        il: InsertLock,
        how: How,
    ) -> Result<InsertProbe> {
        self.hold_map(key)?;
        let placed = self.phys_bytes(key);
        let key = &placed;
        if let Some(i) = self.part_of(key) {
            let r = self
                .part_call(
                    i,
                    LockOp::Insert {
                        key: key.clone(),
                        how: il,
                    },
                    how,
                )
                .await?;
            let LockReply::Probe(probe) = r else {
                return Err(SprigError::internal(
                    "a remote insert lock answered no probe",
                ));
            };
            match &probe {
                InsertProbe::Free => {
                    self.xlocked.insert(key.clone(), self.stmt_seq);
                }
                InsertProbe::Exists(_) if il.dup == LockMode::Exclusive => {
                    self.xlocked.entry(key.clone()).or_insert(PART_EXISTS);
                }
                InsertProbe::Exists(_) => {}
            }
            self.check_maps()?;
            // This transaction's own writes decide what the key holds.
            return Ok(match self.writes.get(key) {
                Some(Some(v)) => InsertProbe::Exists(v.clone()),
                Some(None) => InsertProbe::Free,
                None => probe,
            });
        }
        self.ensure_active()?;
        self.ensure_writable()?;
        let wait = if il.wait == Wait::SkipLocked {
            Wait::NoWait
        } else {
            il.wait
        };
        loop {
            self.check_interrupt()?;
            let held_x = self.xlocked.contains_key(key);
            let mut mode = LockMode::Exclusive;
            // Whether this round put the transaction's first lock on the
            // key (so it may be given back while waiting).
            let mut created = false;
            if !held_x {
                self.sync_weight();
                let (got, asked) = self.shared().locks.acquire_insert_probe(
                    self.id,
                    &self.weight,
                    key,
                    il.dup,
                    self.may_queue(wait),
                    self.opts.deadlock_detect,
                );
                mode = asked;
                if let Some(g) = self.settle(got, wait, how).await? {
                    self.note_grant(key, mode, g);
                    created = g.new;
                }
            }
            if il.check_snapshot {
                let req = LockRequest {
                    mode,
                    wait,
                    check_snapshot: true,
                };
                self.check_snapshot(key, &req)?;
            }
            if let Some(v) = self.read_current(key)? {
                // The key is taken. A plain insert keeps a shared lock on
                // the row it collided with, unless this transaction already
                // held it exclusively.
                if !held_x && mode == LockMode::Exclusive && il.dup == LockMode::Shared {
                    self.xlocked.remove(key);
                    self.shared().locks.downgrade(self.id, key);
                }
                return Ok(InsertProbe::Exists(v));
            }
            if mode != LockMode::Exclusive {
                // Absent, and others are waiting on the key too: the insert
                // needs it exclusively. Two transactions doing this at once
                // deadlock, as they do in `InnoDB`.
                self.acquire(key, LockMode::Exclusive, wait, how).await?;
            }
            if self.writes.get(key).is_some() {
                // A key this transaction deleted and now writes again is
                // not a new row to anyone else: its lock never left.
                return Ok(InsertProbe::Free);
            }
            if self.gap_free(key) {
                self.insert_passed(key);
                if created {
                    self.inserted.push((self.writes.mark(), key.clone()));
                }
                return Ok(InsertProbe::Free);
            }
            // Another transaction's gap lock covers the key. Nobody waits
            // for a waiting insert, so the key's lock is given back for the
            // wait (unless the transaction held it before this call); when
            // the gap is gone the insert starts over, duplicate check
            // included.
            if created {
                self.drop_record(key);
            }
            self.insert_wait(key, wait, how).await?;
        }
    }

    /// The locking an `INSERT` does before it writes `key` (a primary-key
    /// or unique-index entry):
    ///
    /// 1. **The duplicate check.** If the key is present the answer is
    ///    [`InsertProbe::Exists`], and the lock the check took is kept until
    ///    the transaction ends, even though the statement fails with 1062:
    ///    shared for [`InsertLock::insert`], exclusive for
    ///    [`InsertLock::replace`].
    /// 2. **The insert intention.** If the key is absent, the transaction
    ///    takes its exclusive lock and waits while another transaction's gap
    ///    lock covers the key. Then the answer is [`InsertProbe::Free`] and
    ///    the caller writes the row with [`Txn::put`].
    ///
    /// A transaction that only wants to write, and doesn't care whether the
    /// key existed, can skip this and call `put`: `put` makes the same wait
    /// itself, on the calling thread.
    ///
    /// # Errors
    /// As for [`Txn::lock`].
    pub async fn lock_insert(&mut self, key: &Bytes, how: InsertLock) -> Result<InsertProbe> {
        let _engine = sprig_common::telemetry::engine::call();
        self.lock_insert_core(key, how, How::Async).await
    }

    /// Blocking form of [`Txn::lock_insert`].
    ///
    /// # Errors
    /// As for [`Txn::lock`].
    pub fn lock_insert_blocking(&mut self, key: &Bytes, how: InsertLock) -> Result<InsertProbe> {
        let _engine = sprig_common::telemetry::engine::call();
        run_now(self.lock_insert_core(key, how, How::Blocking))
    }

    /// `put`'s own insert check, for callers that didn't use
    /// [`Txn::lock_insert`]: if another transaction's gap lock covers `key`
    /// and the key is absent, wait on this thread. `took`: `put` itself
    /// took the key's lock just now, so it can be given back for the wait.
    fn insert_check(&mut self, key: &Bytes, took: bool) -> Result<()> {
        if self.writes.get(key).is_some() {
            // Already written by this transaction: not a new row.
            return Ok(());
        }
        loop {
            if self.gap_free(key) {
                return Ok(());
            }
            // Covered by a gap lock. Only a new row waits for it; changing
            // a row that exists doesn't.
            if self.latest(key)?.is_some_and(|(_, v)| v.is_some()) {
                return Ok(());
            }
            if took {
                self.drop_record(key);
            }
            run_now(self.insert_wait(key, Wait::Block, How::Blocking))?;
            if took {
                self.lock_blocking(key, LockRequest::write())?;
            }
        }
    }

    // ----- writes ---------------------------------------------------------

    fn write_entry(&mut self, key: Bytes, value: Option<Bytes>) -> Result<()> {
        self.hold_map(&key)?;
        let key = self.place_key(&key).map_or(key, Bytes::from);
        self.ensure_active()?;
        self.ensure_writable()?;
        if self.admitted_seq != self.stmt_seq {
            self.admit_write()?;
            self.admitted_seq = self.stmt_seq;
        }
        let remote = self.part_of(&key);
        let (passed, took) = if let Some(i) = remote {
            // S2: the lock (and a new row's insert check) on the unit's
            // leader, unless an earlier request already settled them.
            let settled = self
                .xlocked
                .get(&key)
                .is_some_and(|p| value.is_none() || *p == self.stmt_seq || *p == PART_EXISTS);
            if !settled {
                let written = self.writes.get(&key).is_some();
                run_now(self.part_call(
                    i,
                    LockOp::Write {
                        key: key.clone(),
                        put: value.is_some(),
                        written,
                    },
                    How::Blocking,
                ))?;
                self.xlocked.entry(key.clone()).or_insert(0);
            }
            (true, false)
        } else if let Some(passed) = self.xlocked.get(&key) {
            (*passed == self.stmt_seq, false)
        } else {
            // A blind write: take the lock here. Async callers lock first.
            self.lock_blocking(&key, LockRequest::write())?;
            (false, true)
        };
        if !passed && value.is_some() && self.shared().locks.has_gaps() {
            self.insert_check(&key, took)?;
        }
        let max = self.shared().max_txn_bytes.load(Ordering::Relaxed);
        let after = self.writes.bytes() + key.len() + value.as_ref().map_or(0, Bytes::len);
        if after > max {
            return Err(self.statement_error(SprigError::standard(
                1197,
                *b"HY000",
                "Multi-statement transaction required more than 'max_binlog_cache_size' bytes of storage",
            )));
        }
        // The node's transaction pool (SE446): grown before the entry is
        // buffered; full after the governor shrank every cache it could,
        // the statement is refused, retryably.
        if !self.charge_for(after, self.writes.undo_len() + 1) {
            let writes = self.writes.undo_len() + 1;
            let hint = split_hint(
                write_set_cost(after, writes).saturating_add(lock_cost(self.locks_made)),
                true,
                writes,
                self.pool_room(),
                "writes",
                SPLIT_WRITES,
            );
            let msg = if hint.is_empty() {
                "the node's transaction memory is full: the statement was rolled back; retry it, or commit smaller transactions".to_owned()
            } else {
                format!(
                    "the node's transaction memory is full: the statement was rolled back after {} writes ({} MiB){hint}",
                    group(writes as u64),
                    after.div_ceil(1 << 20)
                )
            };
            return Err(
                self.statement_error(SprigError::new(sprig_common::SprigCode::MemoryLimit, msg))
            );
        }
        self.writes.put(key, value);
        self.sync_weight();
        Ok(())
    }

    /// Buffers a put. Takes the key's X lock first if this transaction
    /// doesn't hold it (waiting on this thread).
    ///
    /// # Errors
    /// Not active, a lock error, or the transaction is too big.
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Bytes>) -> Result<()> {
        let _engine = sprig_common::telemetry::engine::call();
        self.write_entry(Bytes::from(key.into()), Some(value.into()))
    }

    /// Buffers a delete, locking as [`Txn::put`] does.
    ///
    /// # Errors
    /// As for [`Txn::put`].
    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> Result<()> {
        let _engine = sprig_common::telemetry::engine::call();
        self.write_entry(Bytes::from(key.into()), None)
    }

    // ----- end ------------------------------------------------------------

    /// Adds an opaque note to the commit's log entry (the apply step's
    /// observers read it, the store doesn't; a stream append in a SQL
    /// transaction). It goes with the transaction's writes or not at all,
    /// and a statement or savepoint rollback removes it. Notes don't
    /// survive `XA PREPARE`.
    ///
    /// # Errors
    /// The transaction is not active.
    pub fn add_note(&mut self, note: Vec<u8>) -> Result<()> {
        self.ensure_active()?;
        self.ensure_writable()?;
        self.notes.push(Extra::Note(None, note));
        Ok(())
    }

    /// Adds a note to the log entry of the unit holding `tenant`'s keys
    /// (a stream append of that tenant), as [`Txn::add_note`] adds one to
    /// the notes unit's entry.
    ///
    /// # Errors
    /// The transaction is not active.
    pub fn add_note_for_tenant(&mut self, tenant: u64, note: Vec<u8>) -> Result<()> {
        self.ensure_active()?;
        self.ensure_writable()?;
        self.notes.push(Extra::Note(Some(tenant), note));
        Ok(())
    }

    /// The unit whose entry carries note `e`.
    fn note_unit(&self, e: &Extra) -> Option<u64> {
        match e {
            Extra::Note(None, _) => Some(self.path.notes_unit()),
            Extra::Note(Some(t), _) => Some(self.path.unit_of(&t.to_be_bytes())),
            _ => None,
        }
    }

    /// The notes added so far for `tenant`'s unit: the next such note's
    /// slot among that unit's entry's notes.
    #[must_use]
    pub fn notes_for_tenant(&self, tenant: u64) -> usize {
        let u = Some(self.path.unit_of(&tenant.to_be_bytes()));
        self.notes.iter().filter(|e| self.note_unit(e) == u).count()
    }

    /// Adds a plain (unversioned) put of `key` in `cf` to the commit's log
    /// entry: applied with the transaction's writes or not at all, never
    /// visible before the commit applies, not locked and not versioned
    /// (keys outside MVCC that one owner writes, such as queue messages: a
    /// queue publish or acknowledgement inside a SQL transaction). A
    /// statement or savepoint rollback removes it, as it removes notes.
    ///
    /// # Errors
    /// The transaction is not active.
    pub fn add_plain_put(&mut self, cf: Cf, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.ensure_active()?;
        self.ensure_writable()?;
        self.notes.push(Extra::Put(cf, key, value));
        Ok(())
    }

    /// Adds a plain (unversioned) delete of `key` in `cf` to the commit's
    /// log entry, as [`Txn::add_plain_put`] adds a put.
    ///
    /// # Errors
    /// The transaction is not active.
    pub fn add_plain_delete(&mut self, cf: Cf, key: Vec<u8>) -> Result<()> {
        self.ensure_active()?;
        self.ensure_writable()?;
        self.notes.push(Extra::Delete(cf, key));
        Ok(())
    }

    /// Whether the commit carries plain store writes (they can't be kept
    /// across `XA PREPARE`).
    #[must_use]
    pub fn has_plain_writes(&self) -> bool {
        self.notes.iter().any(|e| !matches!(e, Extra::Note(..)))
    }

    /// The notes added so far (plain writes not counted: a note's slot
    /// among the entry's notes is what observers see).
    #[must_use]
    pub fn notes(&self) -> usize {
        let u = Some(self.path.notes_unit());
        self.notes.iter().filter(|e| self.note_unit(e) == u).count()
    }

    /// A ticket for replying to the current statement: ready once every
    /// pending version it read is durable.
    #[must_use]
    pub fn reply_gate(&self) -> DurableTicket {
        self.dep.clone()
    }

    /// Commits. The writes are queued in the log and the locks released
    /// (early lock release). Answer the client once the ticket is durable.
    ///
    /// # Errors
    /// The transaction is not active, or the log refused the entry (the
    /// transaction is then rolled back).
    pub fn commit(mut self) -> Result<CommitTicket> {
        let _engine = sprig_common::telemetry::engine::call();
        self.ensure_active()?;
        self.check_doomed()?;
        self.check_uncertain()?;
        let token = self.view.unwrap_or_else(|| self.shared().visible_ts());
        self.close_view();
        if self.writes.is_empty() && self.notes.is_empty() {
            self.shared().locks.release_all(self.id);
            self.release_parts(&[]);
            self.finish(Phase::Done);
            return Ok(CommitTicket::new(
                None,
                token,
                std::mem::take(&mut self.dep),
            ));
        }
        // Locks taken under a shard map a cutover replaced no longer keep
        // writers of those rows out (SE2140).
        if !self.maps_held() {
            return Err(self.abort(AbortReason::MapChanged, errors::map_changed()));
        }
        // A large commit takes its copies at once: wait for the room
        // (a refusal rolls back: the transaction drops).
        self.room_for_commit()?;
        let writes = std::mem::take(&mut self.writes).into_writes();
        // No cutover of a source whose rows it locked may land between the
        // check of its maps and its commit timestamp (SE2190): a writer
        // that then locks such a row in its new shard commits above it.
        let _cutovers_held = match self.maps.as_deref() {
            None => None,
            Some(maps) => {
                let held = self
                    .path
                    .hold_cutovers(&maps.places, &mut writes.iter().map(|(k, _)| k.as_ref()));
                if held.is_none() || !self.maps_held() {
                    return Err(self.abort(AbortReason::MapChanged, errors::map_changed()));
                }
                held
            }
        };
        let notes = std::mem::take(&mut self.notes);
        let path = self.path.clone();
        // S2: the units it locked through participants elsewhere.
        let mut remote = super::shared::Remotes::new();
        let mut written: Vec<u64> = Vec::new();
        if !self.parts.is_empty() {
            for (u, h, at) in self.part_refs() {
                remote.insert(u, (h, at));
            }
            for (k, _) in &writes {
                let u = path.unit_of(k);
                if remote.contains_key(&u) && !written.contains(&u) {
                    written.push(u);
                }
            }
            // Units it only locked that join as empty shares, prepared
            // there like the written ones (`commit_full`, SE2196).
            for u in remote.keys() {
                if !written.contains(u) && path.split_building(*u) {
                    written.push(*u);
                }
            }
        }
        let done = path.shared().commit_full(
            &*path,
            self.id,
            writes,
            self.opts.durability,
            None,
            &notes,
            &self.dep,
            &remote,
            true,
        );
        // Proxies that only locked are rolled back now; those with writes
        // were prepared or committed (and a failed commit rolls them back).
        let keep: &[u64] = if done.is_ok() { &written } else { &[] };
        self.release_parts(keep);
        self.parts.clear();
        match done {
            Ok(done) => {
                self.finish(Phase::Done);
                Ok(CommitTicket {
                    cts: Some(done.cts),
                    token: done.cts,
                    ticket: done.ticket.max(std::mem::take(&mut self.dep)),
                    later: done.later,
                })
            }
            // A commit across units whose coordinator stopped part way: its
            // locks stay until a resolver or recovery finishes it.
            Err(e) if path.shared().cross_holds_locks(self.id) => {
                self.detach();
                self.finish(Phase::Aborted(AbortReason::LeaderChange));
                Err(e)
            }
            Err(e) => Err(self.abort(AbortReason::LeaderChange, e)),
        }
    }

    /// Rolls back: drops the writes and releases every lock.
    pub fn rollback(mut self) {
        let _engine = sprig_common::telemetry::engine::call();
        if self.phase == Phase::Active {
            self.rollback_inner();
            self.finish(Phase::Done);
        }
    }

    fn rollback_inner(&mut self) {
        if self.restart_at.take().is_some() {
            // An uncertainty conflict its caller didn't restart from: the
            // transaction ends as after 1213 (SE1613).
            self.shared()
                .stats
                .uncertain_aborts
                .fetch_add(1, Ordering::Relaxed);
        }
        self.writes = WriteSet::default();
        self.notes.clear();
        self.xlocked.clear();
        self.stmt_fresh.clear();
        self.inserted.clear();
        self.close_view();
        self.shared().locks.release_all(self.id);
        self.release_parts(&[]);
        self.parts.clear();
        self.shared()
            .stats
            .rollbacks
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Forgets the session's side of a transaction that lives on without
    /// it (prepared): its writes, its read view and what it knew of its
    /// locks. The locks themselves stay in the lock table.
    pub(super) fn detach(&mut self) {
        self.writes = WriteSet::default();
        self.xlocked.clear();
        self.stmt_fresh.clear();
        self.inserted.clear();
        self.close_view();
    }

    /// Ends the transaction for a transaction-level error.
    pub(super) fn abort(&mut self, reason: AbortReason, e: SprigError) -> SprigError {
        if self.phase == Phase::Active {
            self.rollback_inner();
            self.finish(Phase::Aborted(reason));
        }
        e
    }

    pub(super) fn finish(&mut self, phase: Phase) {
        if self.phase == Phase::Active {
            self.shared().txn_closed();
        }
        self.phase = phase;
    }
}

/// A store scan's next visible version ([`VersionScan`]), as a trait so a
/// scan made for one range and a multi scan lent by the caller
/// ([`Txn::scan_many`]) are used alike.
pub(super) trait Visible {
    fn next_visible(&mut self) -> Result<Option<(Bytes, super::mvcc::Version)>>;
    /// A cache-only cursor stopped at a block on disk (SE1550): only a
    /// [`VersionScan::new_cached`] cursor does.
    fn missed(&self) -> bool {
        false
    }
}

thread_local! {
    /// During [`Txn::scan_filtered`] on this thread: the filter its remote
    /// pages carry and the rows their leaders left out so far (SE2240). The
    /// scan is one synchronous call on this thread; a field would grow every
    /// transaction, and every future that holds one.
    static SCAN_FILTER: std::cell::RefCell<Option<(Bytes, u64)>> =
        const { std::cell::RefCell::new(None) };
}

/// Rows of a sharded object read shard by shard, as one scan would give
/// them: keys back under the logical shard of `logical` (the range's
/// start: shard 0, or 1 for a graph's data, SE1651), in `dir` order, the
/// first `limit`.
fn merge_placed(
    mut rows: Vec<(Bytes, Bytes)>,
    dir: Dir,
    limit: usize,
    logical: &[u8],
) -> Vec<(Bytes, Bytes)> {
    let shard = logical
        .get(8..12)
        .and_then(|b| b.try_into().ok())
        .map_or(0, u32::from_be_bytes);
    for (k, _) in &mut rows {
        if k.len() >= 12 {
            *k = Bytes::from(crate::shards::with_shard(k, shard));
        }
    }
    match dir {
        Dir::Forward => rows.sort_by(|a, b| a.0.cmp(&b.0)),
        Dir::Reverse => rows.sort_by(|a, b| b.0.cmp(&a.0)),
    }
    rows.truncate(limit);
    rows
}

impl Visible for VersionScan<'_> {
    fn next_visible(&mut self) -> Result<Option<(Bytes, super::mvcc::Version)>> {
        VersionScan::next_visible(self)
    }
    fn missed(&self) -> bool {
        VersionScan::missed(self)
    }
}

/// Where [`Txn::scan_rows_with`] reads the store from.
enum Src<'a, 'b> {
    /// A multi scan's cursor, retargeted to the range.
    Ext(&'b mut VersionScan<'a>),
    /// Its own cursor over the memtables and the block cache only.
    Cached,
    /// Its own cursor, disk included.
    Disk,
}

impl Drop for Txn {
    fn drop(&mut self) {
        if self.phase == Phase::Active {
            self.rollback_inner();
            self.finish(Phase::Done);
        }
    }
}

#[cfg(test)]
mod split_tests {
    use super::{SPLIT_LOCKS, SPLIT_WRITES, group, split_hint};

    /// A refused large transaction is told its memory and a part size that
    /// takes half the room, in two significant figures (SE1755).
    #[test]
    fn a_large_refusal_says_how_to_split() {
        assert_eq!(group(1_234_567), "1,234,567");
        assert_eq!(group(999), "999");
        // 400,000 writes needing 600 MiB, 450 MiB of room: 1,572 B a write,
        // half the room is 150,000 writes.
        let h = split_hint(600 << 20, false, 400_000, 450 << 20, "writes", SPLIT_WRITES);
        assert!(h.contains("needs about 600 MiB"), "{h}");
        assert!(h.contains("about 450 MiB"), "{h}");
        assert!(h.contains("parts of about 150,000 writes each"), "{h}");
        assert!(h.contains("LIMIT 150000"), "{h}");
        // Never more than half the transaction, never under 1,000.
        let h = split_hint(10 << 20, true, 4_000, 1 << 30, "writes", SPLIT_WRITES);
        assert!(h.contains("about 2,000 writes"), "{h}");
        assert!(h.contains("needs more than 10 MiB"), "{h}");
        let h = split_hint(
            900 << 20,
            true,
            1_000_000,
            1 << 20,
            "row locks",
            SPLIT_LOCKS,
        );
        assert!(h.contains("about 1,000 row locks"), "{h}");
        assert!(h.contains("FOR UPDATE"), "{h}");
        // Small transactions get no hint.
        assert!(split_hint(1 << 20, false, 100, 1 << 20, "writes", SPLIT_WRITES).is_empty());
    }
}
