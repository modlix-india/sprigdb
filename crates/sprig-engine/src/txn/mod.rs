//! Transactions: HLC timestamps, MVCC versions in keys, read views, write
//! sets, record locks with `InnoDB`'s errors, and early lock release.
//!
//! **Reads.** A plain read sees the transaction's own writes, else the
//! newest version at or below its read view `rts`. Under REPEATABLE READ the
//! view opens at the first plain read (or at `BEGIN` with a consistent
//! snapshot, or for SERIALIZABLE with snapshot isolation); under READ
//! COMMITTED each statement gets a fresh one. A view's timestamp is the
//! commit timestamp of the last commit queued on the unit, so every version
//! it may see is already in the pending overlay or the store.
//!
//! **Locking reads and DML** lock the row, then read the latest committed
//! version (`InnoDB`'s current read). With MariaDB's snapshot isolation a
//! locking read of a row whose latest version is newer than the open view
//! fails with 1020 and rolls the transaction back.
//!
//! **What a locking read keeps locked** (as clients of `InnoDB` observe it):
//! - One key ([`Txn::lock_get`]): a row that is found is record-locked. A
//!   row that is missing leaves a gap lock on the place it would be, at
//!   REPEATABLE READ and SERIALIZABLE; nothing at READ COMMITTED.
//! - A range ([`Txn::scan_lock`]): every row read is record-locked. At
//!   REPEATABLE READ and SERIALIZABLE the scanned stretch is gap-locked too,
//!   so no other transaction can insert into it and a repeated read sees no
//!   phantom. Gaps are bounded by the range's own bounds and the rows read,
//!   not by the neighbouring rows outside the range. At READ COMMITTED only
//!   rows are locked, rows that fail the `WHERE` are unlocked again, and
//!   `UPDATE`/`DELETE` scans may read semi-consistently
//!   ([`Txn::scan_lock_where`]).
//! - An insert ([`Txn::lock_insert`]): the duplicate check keeps its lock
//!   on a row it collides with; a new row waits while another transaction's
//!   gap lock covers its key.
//!
//! **Commit.** The write set becomes one log entry with one commit
//! timestamp. Under the unit's commit latch the entry is proposed (which
//! gives it its log index) and its versions enter the pending overlay; then
//! the locks are released (early lock release). The commit returns a
//! [`CommitTicket`]; the client is answered only once it is durable.
//!
//! **Commit dependency and the reply gate.** A read that returns a pending
//! version keeps that version's log ticket. A writer's own entry comes later
//! in the same log, so its ticket covers the dependency; a reader's ticket
//! (and [`Txn::reply_gate`]) waits for it. So no client sees data a crash
//! could lose, and no isolation level or answer changes: only lock hold
//! times shrink.
//!
//! **GC.** Versions below the oldest read view are dropped by
//! [`gc::GcFilter`] (the compaction filter's rule) or [`gc::gc_scan`].

pub mod durable;
pub mod errors;
pub mod gc;
pub mod hlc;
pub mod mvcc;
pub mod overlay;
pub mod participant;
pub mod remote;
mod shared;
pub mod testing;
mod transaction;
pub mod write_set;
pub mod xa;

use std::time::Duration;

use sprig_common::Result;

pub use durable::DurableTicket;
pub use hlc::Ts;
pub use participant::{
    LockOp, LockReply, OutcomeReq, PartError, PartRef, PartResult, PrepareReq, RemoteOutcome,
    ResolveReq, UnitParticipant,
};
pub use remote::{ReadAt, ReadOutcome, RemoteRead, ScanPage, ScanReq, Uncertain, UnitReader};
pub(crate) use shared::cross::PREPARE as CROSS_PREPARE;
pub(crate) use shared::cross::prepared_write_keys;
pub use shared::cross::{
    CrossEntry, CrossFault, CrossFaults, CrossStage, cross_entry, delete_dropped_records,
    finish_prepared, has_prepare_records, is_cross_part, renumber_cross, transaction_records,
};
pub use shared::{
    COMMIT_BATCHING_DEFAULT, TxnShared, TxnStats, commit_batching_override,
    count_restore_conflict_for_test, restore_conflicts_total,
};
pub use transaction::{
    AbortReason, CommitTicket, InsertLock, InsertProbe, InterruptHandle, LockRequest, Locked,
    Savepoint, Txn, TxnState,
};

use crate::Engine;
pub use crate::locks::{Interrupt, LockMode, Wait};
use crate::log::{Durability, UnitId};
use crate::store::SortedStore;

/// Isolation levels (READ UNCOMMITTED runs as READ COMMITTED).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Isolation {
    /// A fresh view per statement; record locks only.
    ReadCommitted,
    /// One view per transaction, opened at the first plain read.
    #[default]
    RepeatableRead,
    /// REPEATABLE READ; the SQL layer turns plain reads inside transactions
    /// into shared locking reads.
    Serializable,
}

/// How a read locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadMode {
    /// A plain read at the read view.
    #[default]
    Snapshot,
    /// `LOCK IN SHARE MODE` / `FOR SHARE`: a current read with a shared lock.
    ForShare,
    /// `FOR UPDATE`: a current read with an exclusive lock.
    ForUpdate,
    /// `FOR UPDATE NOWAIT`.
    NoWait,
}

/// Scan direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dir {
    /// Ascending keys.
    #[default]
    Forward,
    /// Descending keys.
    Reverse,
}

/// Which server's behaviour the session follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Persona {
    /// MariaDB 11.8: 1020 with snapshot isolation; `NOWAIT` gives 1205.
    #[default]
    MariaDb,
    /// MySQL 8.4: no 1020; `NOWAIT` gives 3572.
    MySql,
}

/// Options for [`Engine::begin`], from the session.
// One flag per session variable it mirrors.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnOptions {
    /// The isolation level.
    pub isolation: Isolation,
    /// `START TRANSACTION READ ONLY` (enforced by the SQL layer).
    pub read_only: bool,
    /// The commit's durability class (`None`: the engine's default).
    pub durability: Option<Durability>,
    /// The persona.
    pub persona: Persona,
    /// `innodb_snapshot_isolation` (MariaDB only).
    pub snapshot_isolation: bool,
    /// `innodb_lock_wait_timeout`; `None` waits forever.
    pub lock_wait_timeout: Option<Duration>,
    /// `innodb_rollback_on_timeout`.
    pub rollback_on_timeout: bool,
    /// `innodb_deadlock_detect`.
    pub deadlock_detect: bool,
    /// `START TRANSACTION WITH CONSISTENT SNAPSHOT`.
    pub consistent_snapshot: bool,
}

impl TxnOptions {
    /// MariaDB 11.8's defaults: REPEATABLE READ, snapshot isolation on, a
    /// 50 s lock wait.
    #[must_use]
    pub fn mariadb() -> Self {
        Self {
            isolation: Isolation::RepeatableRead,
            read_only: false,
            durability: None,
            persona: Persona::MariaDb,
            snapshot_isolation: true,
            lock_wait_timeout: Some(Duration::from_secs(50)),
            rollback_on_timeout: false,
            deadlock_detect: true,
            consistent_snapshot: false,
        }
    }

    /// MySQL 8.4's defaults.
    #[must_use]
    pub fn mysql() -> Self {
        Self {
            persona: Persona::MySql,
            snapshot_isolation: false,
            ..Self::mariadb()
        }
    }

    /// The same options at another level.
    #[must_use]
    pub fn with_isolation(mut self, isolation: Isolation) -> Self {
        self.isolation = isolation;
        self
    }

    /// Sets the wait from `innodb_lock_wait_timeout` seconds (100,000,000 or
    /// more waits forever).
    #[must_use]
    pub fn with_lock_wait_seconds(mut self, secs: u64) -> Self {
        self.lock_wait_timeout = (secs < 100_000_000).then(|| Duration::from_secs(secs));
        self
    }
}

impl Default for TxnOptions {
    fn default() -> Self {
        Self::mariadb()
    }
}

/// Per-unit settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitConfig {
    /// Release locks when the commit is queued (true), or when it is
    /// durable (false: `InnoDB`'s hold-through-sync; benchmarks compare).
    pub early_lock_release: bool,
    /// Versions younger than this are never collected
    /// (`engine.mvcc.min_retention_s`).
    pub min_retention_ms: u64,
    /// Lock memory per transaction before 1206 (`engine.txn.lock_mem_mb`).
    pub max_lock_bytes_per_txn: usize,
    /// Write-set bytes per transaction (`engine.txn.max_bytes`).
    pub max_txn_bytes: usize,
}

impl Default for UnitConfig {
    fn default() -> Self {
        Self {
            early_lock_release: true,
            min_retention_ms: 60_000,
            // 512 MiB: about 5.5 million locks on short keys (a lock costs
            // its key plus 64 bytes). A written row takes one for itself
            // and one per index entry it writes, so a transaction of a
            // million rows fits on a table with up to four secondary
            // indexes.
            max_lock_bytes_per_txn: 512 << 20,
            max_txn_bytes: 2 << 30,
        }
    }
}

/// Where a transaction's commits go: the engine's log and store, or the
/// in-memory test path.
pub trait CommitPath: Send + Sync {
    /// The store reads come from.
    fn store(&self) -> &dyn SortedStore;
    /// The unit's transaction state.
    fn shared(&self) -> &TxnShared;
    /// Queues a log payload; the ticket carries its index, assigned now.
    ///
    /// # Errors
    /// The log is closed.
    fn propose(&self, payload: Vec<u8>, durability: Option<Durability>) -> Result<DurableTicket>;
    /// The highest index applied to the store.
    fn applied_index(&self) -> u64;
    /// The path's own unit: it carries writes no other unit claims.
    fn unit_id(&self) -> u64 {
        0
    }
    /// The unit `key` belongs to. A path with one unit returns it for
    /// every key.
    fn unit_of(&self, key: &[u8]) -> u64 {
        let _ = key;
        self.unit_id()
    }
    /// The unit whose log entries carry a commit's notes.
    fn notes_unit(&self) -> u64 {
        self.unit_id()
    }
    /// Queues one payload per unit as one atomic write; tickets in the
    /// order of `parts`. A path with one unit accepts only one part.
    ///
    /// # Errors
    /// The log is closed, or it can't write several units atomically.
    fn propose_many(
        &self,
        parts: Vec<(u64, Vec<u8>)>,
        durability: Option<Durability>,
    ) -> Result<Vec<DurableTicket>> {
        if parts.len() != 1 {
            return Err(sprig_common::SprigError::internal(
                "this commit path has one unit",
            ));
        }
        parts
            .into_iter()
            .map(|(_, p)| self.propose(p, durability))
            .collect()
    }
    /// Queues `payload` for `unit` alone, only if this node still leads
    /// the unit under `epoch` (what [`CommitPath::leader_epoch_of`]
    /// answered before the caller read what the payload was decided on).
    /// A unit's leader has everything its earlier leaders committed in its
    /// store, and only it proposes while its epoch lasts: a decision read
    /// from the store under an epoch and proposed under the same one can't
    /// have missed another leader's entry. A log without leaders takes the
    /// payload as [`CommitPath::propose_many`] does.
    ///
    /// # Errors
    /// The unit's leadership changed (retryable), or the log is closed.
    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<Durability>,
    ) -> Result<DurableTicket> {
        let _ = epoch;
        self.propose_many(vec![(unit, payload)], durability)?
            .pop()
            .ok_or_else(|| sprig_common::SprigError::internal("the log returned no ticket"))
    }
    /// Whether `unit` has a leader that can change (a replicated unit):
    /// only its leader proposes to it, and another node's copy of it may
    /// lag. `false` for a unit this node alone holds.
    fn unit_has_leader(&self, unit: u64) -> bool {
        let _ = unit;
        false
    }
    /// The highest index of `unit` applied to the store.
    fn applied_index_of(&self, unit: u64) -> u64 {
        let _ = unit;
        self.applied_index()
    }
    /// The epoch under which this node leads `unit` (0: it doesn't): it
    /// changes each time the node takes the unit's leadership, so a cache
    /// of the unit's state built under another epoch is rebuilt. A path
    /// with one unit always leads it, under one epoch.
    fn leader_epoch_of(&self, unit: u64) -> u64 {
        let _ = unit;
        1
    }
    /// Whether the log makes entries durable in the order they were
    /// proposed, across units (see `Consensus::durable_in_order`): a commit
    /// across units then queues all its steps at once.
    fn durable_in_order(&self) -> bool {
        false
    }
    /// Blocks until `ticket` is durable. A path whose log its caller steps
    /// (the simulator's) writes and syncs it meanwhile.
    ///
    /// # Errors
    /// The log failed first.
    fn settle(&self, ticket: &DurableTicket) -> Result<()> {
        ticket.wait()
    }
    /// Whether a read may land on a replica that doesn't lead the data's
    /// unit (a replicated engine): reads then ask
    /// [`CommitPath::follower_read`] once per unit.
    fn follows(&self) -> bool {
        false
    }
    /// Before a read of `unit`: `Some(ts)` on a replica that doesn't lead
    /// it, once the replica holds everything the leader had committed, with
    /// the timestamp a read view must take to see it; `None` where reads
    /// use the node's own view.
    ///
    /// # Errors
    /// The replica could not catch up with the leader (retryable).
    fn follower_read(&self, unit: u64) -> Result<Option<Ts>> {
        let _ = unit;
        Ok(None)
    }
    /// [`CommitPath::follower_read`], with the leader epoch of `unit` it
    /// went by ([`CommitPath::leader_epoch_of`]; 0 where reads of the unit
    /// don't depend on this node leading it). A read view records it and
    /// ends when it changes (SE1611).
    ///
    /// # Errors
    /// As [`CommitPath::follower_read`].
    fn follower_read_epoch(&self, unit: u64) -> Result<(Option<Ts>, u64)> {
        let epoch = self.leader_epoch_of(unit);
        Ok((self.follower_read(unit)?, epoch))
    }
    /// A read view at `ts` is about to read `unit` here, after
    /// [`CommitPath::follower_read`] gave a timestamp below it: returns once
    /// this replica holds the unit whole at `ts` (staleseq, SE2643). The
    /// view can't move down to the copy's timestamp: it may have read other
    /// units at `ts` already. Nothing by default.
    ///
    /// # Errors
    /// The replica didn't reach `ts` in time (retryable).
    fn hold_copy_at(&self, unit: u64, ts: Ts) -> Result<()> {
        let _ = (unit, ts);
        Ok(())
    }
    /// Asks for `unit`'s leadership to move to this node (a commit across
    /// units found it led elsewhere). Nothing by default.
    fn request_lead(&self, unit: u64) {
        let _ = unit;
    }
    /// The units this node holds a copy of (on a replicated engine, those
    /// of its Raft groups): where a model finds the tenants it may have to
    /// look after (the document store's TTL sweeper) without a registry
    /// key outside each tenant's own range. A path with one unit holds
    /// only it.
    fn held_units(&self) -> Vec<u64> {
        vec![self.unit_id()]
    }
    /// Tells the store side the oldest timestamp readers may still need.
    fn set_gc_watermark(&self, _ts: Ts) {}
    /// Before a commit takes its latches: waits while a shard split's
    /// cutover is on its way for a span one of `keys` is in.
    fn wait_split_fences(&self, _keys: &mut dyn Iterator<Item = &[u8]>) {}
    /// The physical key of a sharded object's logical key (see
    /// `crate::shards`); `None` for any other key.
    fn place_key(&self, _key: &[u8]) -> Option<Vec<u8>> {
        None
    }
    /// The physical ranges, one per shard, of a logical range inside one
    /// sharded object; `None` otherwise.
    fn place_range(&self, _range: &crate::keys::KeyRange) -> Option<Vec<crate::keys::KeyRange>> {
        None
    }
    /// The epoch of the shard map `(tenant, object)`'s keys are placed by
    /// here; 0 while the object isn't sharded (SE2140).
    fn map_epoch(&self, _tenant: u64, _object: u32) -> u64 {
        0
    }
    /// The timestamp a read view must be at or above to read logical key
    /// `key`'s object here: the cut of the reference job that placed it
    /// last (SE2561), which copied only its newest rows; 0 for any other
    /// key.
    fn placement_since(&self, _key: &[u8]) -> u64 {
        0
    }
    /// A count that moves whenever any shard map here may have changed: a
    /// transaction that found its maps held at one count needn't look again
    /// until it moves (SE2190). Constant where `map_epoch` is.
    fn map_gen(&self) -> u64 {
        0
    }
    /// Holds back, until the returned value drops, the cutover of every
    /// split or merge building here that may move rows of `held`'s
    /// `(tenant, object, shard)` (shard 0: wherever the object's map
    /// places them) and whose span none of `writes` is in; `None` while
    /// such a cutover is on its way (SE2190).
    fn hold_cutovers(
        &self,
        _held: &[(u64, u32, u32)],
        _writes: &mut dyn Iterator<Item = &[u8]>,
    ) -> Option<Box<dyn Send>> {
        Some(Box::new(()))
    }
    /// Holds back, until the returned value drops, the cutover of every
    /// split or merge building here whose span one of `keys` (physical) is
    /// in: an `XA PREPARE` holds them until its branch is listed as
    /// prepared (SE2195).
    ///
    /// # Errors
    /// Retryable: such a cutover is on its way, a key's span was retired
    /// (39424), or a cutover of its span waits for prepared XA branches
    /// to finish (39470, SE2293).
    fn hold_spans(&self, _keys: &mut dyn Iterator<Item = &[u8]>) -> Result<Box<dyn Send>> {
        Ok(Box::new(()))
    }
    /// Whether `unit` is the source of a split or merge building, as this
    /// node's copy of its log has it: a commit then prepares a share of it
    /// that only locked rows through a participant elsewhere, so that
    /// node's cutover waits for the commit (SE2196).
    fn split_building(&self, _unit: u64) -> bool {
        false
    }
    /// The highest commit timestamp recovered from the log, if this path
    /// leaves raising the clock to the transaction layer.
    fn recovered_max_ts(&self) -> Option<Ts> {
        None
    }
    /// Whether snapshot reads of units led elsewhere may go to their
    /// leaders ([`remote`], `replication.global_snapshot`): asked once when
    /// a transaction begins.
    fn remote_reads(&self) -> bool {
        false
    }
    /// The reader for a snapshot read of `unit` on its leader elsewhere;
    /// `None` reads here ([`remote`]). Asked once per unit and read view.
    fn remote_reader(&self, unit: u64) -> Option<std::sync::Arc<dyn UnitReader>> {
        let _ = unit;
        None
    }
    /// The bound on any two nodes' clocks (`replication.max_offset_ms`): a
    /// read view with remote reads takes `now + this` as its uncertainty
    /// limit when it opens (SE1612).
    fn max_offset_ms(&self) -> u64 {
        remote::DEFAULT_MAX_OFFSET_MS
    }
    /// Whether locks and writes of units led elsewhere may go to their
    /// leaders' participants (S2, `replication.remote_participant`):
    /// asked once when a transaction begins.
    fn remote_participants(&self) -> bool {
        false
    }
    /// The participant on `unit`'s leader elsewhere (S2); `None` keeps the
    /// one-node rule (SE142). Asked once per unit and transaction.
    fn unit_participant(&self, unit: u64) -> Option<std::sync::Arc<dyn UnitParticipant>> {
        let _ = unit;
        None
    }
    /// Whether sessions run on any node (SE1628): locks and writes of the
    /// tenant's own unit led elsewhere go to its participant too. Asked
    /// once per transaction and unit.
    fn sessions_anywhere(&self) -> bool {
        false
    }
}

impl CommitPath for Engine {
    fn store(&self) -> &dyn SortedStore {
        Engine::store(self).as_ref()
    }

    fn wait_split_fences(&self, keys: &mut dyn Iterator<Item = &[u8]>) {
        self.shards().wait_unfenced(keys);
    }

    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.shards().place(key)
    }

    fn place_range(&self, range: &crate::keys::KeyRange) -> Option<Vec<crate::keys::KeyRange>> {
        self.shards().place_range(range)
    }

    fn map_epoch(&self, tenant: u64, object: u32) -> u64 {
        self.shards()
            .placement(tenant, object)
            .map_or(0, |m| m.epoch)
    }

    fn placement_since(&self, key: &[u8]) -> u64 {
        self.shards().placement_since(key)
    }

    fn map_gen(&self) -> u64 {
        self.shards().map_gen()
    }

    fn hold_cutovers(
        &self,
        held: &[(u64, u32, u32)],
        writes: &mut dyn Iterator<Item = &[u8]>,
    ) -> Option<Box<dyn Send>> {
        self.shards()
            .hold_cutovers(held, writes)
            // Nothing held (no job building, the common case): a box of
            // `()` allocates nothing.
            .map(|h| {
                if h.is_empty() {
                    Box::new(()) as Box<dyn Send>
                } else {
                    Box::new(h) as Box<dyn Send>
                }
            })
    }

    fn split_building(&self, unit: u64) -> bool {
        self.shards().building(UnitId(unit)).is_some()
    }

    fn hold_spans(&self, keys: &mut dyn Iterator<Item = &[u8]>) -> Result<Box<dyn Send>> {
        self.shards().hold_spans(keys).map(|h| {
            if h.is_empty() {
                Box::new(()) as Box<dyn Send>
            } else {
                Box::new(h) as Box<dyn Send>
            }
        })
    }

    fn shared(&self) -> &TxnShared {
        self.txn_shared()
    }

    fn propose(&self, payload: Vec<u8>, durability: Option<Durability>) -> Result<DurableTicket> {
        let d = durability.unwrap_or(self.config().default_durability);
        self.consensus()
            .propose(self.unit(), payload, d)
            .map(DurableTicket::Log)
    }

    fn applied_index(&self) -> u64 {
        self.consensus().applied_index(self.unit())
    }

    fn unit_id(&self) -> u64 {
        self.unit().0
    }

    fn unit_of(&self, key: &[u8]) -> u64 {
        self.unit_of_key(key).0
    }

    fn notes_unit(&self) -> u64 {
        Engine::notes_unit(self).0
    }

    fn propose_many(
        &self,
        parts: Vec<(u64, Vec<u8>)>,
        durability: Option<Durability>,
    ) -> Result<Vec<DurableTicket>> {
        let d = durability.unwrap_or(self.config().default_durability);
        let tickets = if let [(u, _)] = parts.as_slice() {
            let u = UnitId(*u);
            let p = parts.into_iter().next().map(|x| x.1).unwrap_or_default();
            vec![self.consensus().propose(u, p, d)?]
        } else {
            self.consensus()
                .propose_many(parts.into_iter().map(|(u, p)| (UnitId(u), p)).collect(), d)?
        };
        Ok(tickets.into_iter().map(DurableTicket::Log).collect())
    }

    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<Durability>,
    ) -> Result<DurableTicket> {
        let d = durability.unwrap_or(self.config().default_durability);
        self.propose_under(UnitId(unit), epoch, payload, d)
            .map(DurableTicket::Log)
    }

    fn unit_has_leader(&self, unit: u64) -> bool {
        self.is_replicated_unit(UnitId(unit))
    }

    fn applied_index_of(&self, unit: u64) -> u64 {
        self.consensus().applied_index(UnitId(unit))
    }

    fn leader_epoch_of(&self, unit: u64) -> u64 {
        self.leader_epoch(UnitId(unit))
    }

    fn durable_in_order(&self) -> bool {
        self.consensus().durable_in_order()
    }

    fn settle(&self, ticket: &DurableTicket) -> Result<()> {
        if !self.config().log.manual {
            // A wait for other units' entries (a read of their pending
            // versions, a commit across units) lasts until they apply: on a
            // runtime's worker it leaves the worker first, so a store write
            // stall doesn't hold the worker's other sessions (SE2123).
            if ticket.is_durable() {
                return Ok(());
            }
            return mvcc::off_worker(|| ticket.wait());
        }
        // A stepped log: write, then sync, until the ticket is durable.
        while !ticket.is_durable() {
            if !self.log().step() {
                self.log().sync_now();
                if !ticket.is_durable() {
                    return Err(errors::outcome_lost());
                }
            }
        }
        Ok(())
    }

    fn follows(&self) -> bool {
        self.is_replicated()
    }

    fn follower_read(&self, unit: u64) -> Result<Option<Ts>> {
        Engine::follower_read(self, UnitId(unit))
    }

    fn follower_read_epoch(&self, unit: u64) -> Result<(Option<Ts>, u64)> {
        Engine::follower_read_epoch(self, UnitId(unit))
    }

    fn hold_copy_at(&self, unit: u64, ts: Ts) -> Result<()> {
        Engine::hold_copy_at(self, UnitId(unit), ts, remote::READ_AT_WAIT)
    }

    fn remote_reads(&self) -> bool {
        self.global_snapshot()
    }

    fn remote_reader(&self, unit: u64) -> Option<std::sync::Arc<dyn UnitReader>> {
        self.remote_reader_for(unit)
    }

    fn remote_participants(&self) -> bool {
        self.remote_participant()
    }

    fn unit_participant(&self, unit: u64) -> Option<std::sync::Arc<dyn UnitParticipant>> {
        self.unit_participant_for(unit)
    }

    fn sessions_anywhere(&self) -> bool {
        Engine::sessions_anywhere(self)
    }

    fn max_offset_ms(&self) -> u64 {
        Engine::max_offset_ms(self)
    }

    fn request_lead(&self, unit: u64) {
        if let Some(r) = self.replicated_log() {
            r.request_lead(UnitId(unit));
        }
    }

    fn held_units(&self) -> Vec<u64> {
        self.units().into_iter().map(|(u, _)| u.0).collect()
    }

    fn set_gc_watermark(&self, ts: Ts) {
        Engine::set_gc_watermark(self, ts);
    }
}
