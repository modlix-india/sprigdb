//! The remote participant (N2 M13, seam S2; SE1621 to SE1626): a
//! transaction coordinated on one node locks, prepares and resolves its part
//! of a unit that another node leads, so a commit across units no longer
//! moves leaderships to one node (SE142).
//!
//! ```text
//! coordinator C (the session's node)              participant P (leads unit U)
//!   Txn: a lock of a key of U, U led elsewhere,
//!   the switch on (CommitPath::unit_participant)
//!     -> UnitParticipant::lock(PartRef, LockOp)  -> Engine::part_lock: the proxy
//!                                                   for (GlobalTxn, U), a Txn of P's
//!                                                   with C's options and read view,
//!                                                   marked distributed; it takes the
//!                                                   lock in P's lock table (waits there)
//!   writes stay in C's write set
//!   commit, two or more units:
//!     PENDING at the anchor (a unit C leads)
//!     -> prepare(share)                          -> Engine::part_prepare: PREPARE in
//!                                                   U's log under the proxy's leader
//!                                                   epoch, durable; the proxy's locks
//!                                                   go to a participant entry; reply
//!                                                   P's clock (the prepare timestamp)
//!     observe every prepare timestamp; the commit point at the anchor takes
//!     cts above them (SE1608)
//!     -> resolve(cts), pushed after the reply    -> Engine::part_resolve: observe cts,
//!                                                   RESOLVE in U's log, `finished`
//!                                                   once applied
//!   commit, one unit led elsewhere:
//!     -> prepare(one_phase)                      -> the proxy commits; reply cts
//!   rollback -> release                          -> the proxy rolls back
//! P, prepared with no outcome for a while        -> UnitParticipant::outcome on the
//!   (no copy of the anchor here)                    anchor's leader: Engine::anchor_outcome
//!                                                   (a transaction no coordinator there
//!                                                   runs any more is aborted, SE402)
//! ```
//!
//! The engine holds no gRPC: the gateway installs one [`UnitParticipant`]
//! with [`crate::Engine::set_unit_participant`] (its `UnitPeer` client) and
//! turns the routing on with [`crate::Engine::set_remote_participant`].

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};

use super::transaction::{InsertLock, InsertProbe, InterruptHandle, LockRequest, Locked};
use super::{CommitPath, Dir, Ts, Txn, TxnOptions};
use crate::keys::KeyRange;
use crate::locks::{GlobalTxn, TxnId};
use crate::log::{Durability, UnitId};

/// Rows a remote locking scan returns per call when the caller filters
/// rows itself (its `WHERE`): the page is locked, the coordinator keeps
/// the rows it accepts and asks for the next page while it needs more.
pub const SCAN_PAGE_ROWS: usize = 256;

/// How long a participant entry waits for its coordinator's resolution
/// before it asks the anchor's leader for the outcome.
pub const ASK_OUTCOME_MS: u64 = 500;

/// How often a coordinator pushes a resolution that wasn't confirmed.
pub const REPUSH_MS: u64 = 200;

/// A transaction's part on one unit led by another node: who it is, and
/// the state its proxy there must follow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartRef {
    /// The unit (a shard unit of `tenant`).
    pub unit: u64,
    /// The tenant the session is bound to.
    pub tenant: u64,
    /// The transaction across the cluster (coordinator node, its id there,
    /// its start).
    pub gtxn: GlobalTxn,
    /// The coordinator process's start epoch (set by the transport; the
    /// engine leaves 0).
    pub coord_epoch: u64,
    /// The session's options (isolation, persona, lock wait, ...).
    pub opts: TxnOptions,
    /// The coordinator's open read view (`None`: none open): MariaDB's
    /// snapshot-isolation check compares against it.
    pub view: Option<Ts>,
    /// The coordinator's statement number: the proxy starts statements to
    /// match it (statement rollbacks, READ COMMITTED's per-statement state).
    pub stmt: u32,
    /// An earlier request reached the proxy: if it is gone now, its locks
    /// went with it, and the transaction ends rather than a new proxy
    /// being made (SE1624).
    pub opened: bool,
}

/// One locking request a coordinator sends to a unit's leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockOp {
    /// [`Txn::lock`]: a record lock, nothing else. Answer: `Granted`.
    Lock {
        /// The physical key.
        key: Bytes,
        /// Mode, wait and the snapshot check.
        req: LockRequest,
    },
    /// [`Txn::lock_get`]: lock, then read the latest version. Answer: `Row`.
    Get {
        /// The physical key.
        key: Bytes,
        /// Mode, wait and the snapshot check.
        req: LockRequest,
    },
    /// [`Txn::lock_insert`]. Answer: `Probe`.
    Insert {
        /// The physical key.
        key: Bytes,
        /// The duplicate check's lock and wait.
        how: InsertLock,
    },
    /// A write's lock ([`Txn::put`] / [`Txn::delete`] without an earlier
    /// lock): the X lock, and for a put of a new row the wait while
    /// another transaction's gap lock covers it. Answer: `Done`.
    Write {
        /// The physical key.
        key: Bytes,
        /// A put (else a delete).
        put: bool,
        /// The coordinator's write set already holds the key (not a new
        /// row to anyone else).
        written: bool,
    },
    /// [`Txn::lock_gap`]. Answer: `Done`.
    Gap {
        /// A physical range inside the unit.
        range: KeyRange,
    },
    /// One page of [`Txn::scan_lock`] (no row filter). Answer: `Rows`.
    Scan {
        /// A physical range inside the unit.
        range: KeyRange,
        /// Key order.
        dir: Dir,
        /// Rows at most.
        limit: usize,
        /// Mode, wait and the snapshot check.
        req: LockRequest,
    },
    /// [`Txn::unlock`] (READ COMMITTED). Answer: `Granted(true)` when the
    /// lock was given back.
    Unlock {
        /// The physical key.
        key: Bytes,
    },
    /// [`Txn::read_current`]: the latest version, no lock. Answer: `Value`.
    Current {
        /// The physical key.
        key: Bytes,
    },
    /// The coordinator's statement was rolled back: the proxy's statement
    /// is too (its insert locks go as the persona's server lets them).
    /// Answer: `Done`.
    RollbackStatement,
}

impl LockOp {
    /// The keys the request names (the tenant wall checks them).
    fn keys(&self) -> (Vec<&[u8]>, Option<&KeyRange>) {
        match self {
            LockOp::Lock { key, .. }
            | LockOp::Get { key, .. }
            | LockOp::Insert { key, .. }
            | LockOp::Write { key, .. }
            | LockOp::Unlock { key }
            | LockOp::Current { key } => (vec![key.as_ref()], None),
            LockOp::Gap { range } | LockOp::Scan { range, .. } => (Vec::new(), Some(range)),
            LockOp::RollbackStatement => (Vec::new(), None),
        }
    }
}

/// What a [`LockOp`] answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockReply {
    /// `Lock`: granted (false: `SKIP LOCKED` skipped it). `Unlock`: given
    /// back.
    Granted(bool),
    /// `Get`.
    Row(Locked),
    /// `Insert`.
    Probe(InsertProbe),
    /// `Scan`: the page's rows, each locked.
    Rows(Vec<(Bytes, Bytes)>),
    /// `Current`.
    Value(Option<Bytes>),
    /// `Write`, `Gap`, `RollbackStatement`.
    Done,
}

/// A participant's refusal: the error, and whether the transaction has
/// ended there (its proxy rolled back: 1213, 1020, a timeout with
/// `innodb_rollback_on_timeout`, a leader change), so the coordinator ends
/// it too. Otherwise only the statement failed (1205, `NOWAIT`, an
/// interrupt).
#[derive(Debug)]
pub struct PartError {
    /// The error the session sees.
    pub error: SprigError,
    /// The whole transaction ended on the participant.
    pub ends_txn: bool,
}

impl PartError {
    /// The transaction ended on the participant.
    #[must_use]
    pub fn ends(error: SprigError) -> Self {
        Self {
            error,
            ends_txn: true,
        }
    }

    /// Only the statement failed (or nothing changed there yet).
    #[must_use]
    pub fn statement(error: SprigError) -> Self {
        Self {
            error,
            ends_txn: false,
        }
    }
}

impl From<SprigError> for PartError {
    fn from(e: SprigError) -> Self {
        Self::statement(e)
    }
}

/// A participant's answer.
pub type PartResult<T> = std::result::Result<T, PartError>;

/// A future a participant's async calls give.
pub type PartFuture<'a, T> = Pin<Box<dyn Future<Output = PartResult<T>> + Send + 'a>>;

/// Prepares one unit's share of a commit (or commits it alone).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareReq {
    /// The anchor unit and the transaction record's id there.
    pub anchor: u64,
    /// The record's id.
    pub txid: u64,
    /// Every unit of the commit (the anchor's record lists them).
    pub units: Vec<u64>,
    /// The unit's writes, physical keys in key order (`None`: a delete).
    pub writes: Vec<(Bytes, Option<Bytes>)>,
    /// Commit the share alone, at the participant's own commit timestamp
    /// (the transaction wrote only this unit): no prepare record, no anchor.
    pub one_phase: bool,
    /// The commit's durability class.
    pub durability: Option<Durability>,
}

/// Another unit's share in a commit that a participant's leader
/// coordinates for a coordinator leading none of the commit's units
/// ([`UnitParticipant::commit`], SE1628): the unit's proxy, which holds its
/// locks, and its writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtherShare {
    /// The unit's part (its proxy, `opened`).
    pub part: PartRef,
    /// The unit's writes, physical keys in key order (`None`: a delete).
    pub writes: Vec<(Bytes, Option<Bytes>)>,
}

/// The outcome of a commit across units as the anchor's log says it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteOutcome {
    /// Not decided yet (its coordinator still runs it).
    Pending,
    /// Committed at the timestamp.
    Committed(Ts),
    /// Aborted.
    Aborted,
}

/// Finishes one participant: its share applied at `cts`, or its prepare
/// record dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveReq {
    /// The participant unit.
    pub unit: u64,
    /// The tenant (the tenant wall).
    pub tenant: u64,
    /// The anchor and the record's id.
    pub anchor: u64,
    /// The record's id.
    pub txid: u64,
    /// `Committed(cts)` or `Aborted` (never `Pending`).
    pub outcome: RemoteOutcome,
}

/// Asks the anchor's leader what became of a commit across units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutcomeReq {
    /// The tenant (the tenant wall).
    pub tenant: u64,
    /// The anchor unit.
    pub anchor: u64,
    /// The record's id.
    pub txid: u64,
}

/// A callback a participant's background call reports to.
pub type Done<T> = Box<dyn FnOnce(T) + Send>;

/// The coordinator's side of `UnitPeer`'s participant calls. The engine
/// calls it; the gateway implements it over gRPC (routing each call to the
/// node that leads the unit, the proxy's node for `lock` and `prepare`),
/// the simulator in process.
pub trait UnitParticipant: Send + Sync {
    /// A locking request on `at.unit`'s leader, blocking the calling
    /// thread. `interrupted` says when the session's statement was killed
    /// (the participant ends the wait there).
    ///
    /// # Errors
    /// The participant's refusal ([`PartError`]).
    fn lock(
        &self,
        at: &PartRef,
        op: LockOp,
        interrupted: &(dyn Fn() -> bool + Sync),
    ) -> PartResult<LockReply>;

    /// [`UnitParticipant::lock`] for async callers.
    fn lock_async<'a>(
        &'a self,
        at: &'a PartRef,
        op: LockOp,
        interrupted: &'a (dyn Fn() -> bool + Sync),
    ) -> PartFuture<'a, LockReply> {
        Box::pin(async move { self.lock(at, op, interrupted) })
    }

    /// Prepares (or with `one_phase` commits) the unit's share; answers
    /// the participant's prepare timestamp (its commit timestamp for
    /// `one_phase`) once the entry is durable.
    ///
    /// # Errors
    /// The participant's refusal; the transaction ends.
    fn prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<Ts>;

    /// Commits the whole transaction from `at.unit`'s leader, which
    /// coordinates it there (SE1628): the coordinator leads none of the
    /// commit's units, so the commit point goes to the unit with most
    /// writes. `req` carries that unit's share (`one_phase`); `others` the
    /// other units' shares, which the leader prepares on their proxies and
    /// resolves itself. Answers the commit timestamp once the commit point
    /// is durable.
    ///
    /// # Errors
    /// The participant's refusal; the transaction ends. An error after the
    /// call reached the leader leaves the outcome unknown (as a lost
    /// one-phase commit does).
    fn commit(&self, at: &PartRef, req: &PrepareReq, others: &[OtherShare]) -> PartResult<Ts> {
        let _ = (at, req, others);
        Err(PartError::ends(SprigError::internal(
            "this participant can't coordinate a commit",
        )))
    }

    /// Rolls the proxy back (best effort: a participant that doesn't
    /// answer rolls it back itself once the coordinator is silent).
    /// `interrupt_only`: end its lock wait, keep the proxy.
    fn release(&self, at: &PartRef, interrupt_only: bool);

    /// Finishes a participant in the background; `done(true)` once the
    /// unit's leader has no prepare record of it any more.
    fn resolve(&self, req: ResolveReq, done: Done<bool>);

    /// Asks the anchor's leader for the outcome in the background
    /// (`done(None)`: no answer).
    fn outcome(&self, req: OutcomeReq, done: Done<Option<RemoteOutcome>>);

    /// Whether `unit` is served by this participant from this node:
    /// `None` leaves it to the engine's rule (a replicated unit of a tenant
    /// that this node doesn't lead). A simulation whose units aren't
    /// replicated says which units another node owns.
    fn serves(&self, unit: u64) -> Option<bool> {
        let _ = unit;
        None
    }
}

impl std::fmt::Debug for dyn UnitParticipant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnitParticipant")
    }
}

// ----- the participant's side: proxies -------------------------------------

/// A proxy: the participant's transaction standing for a remote one on one
/// unit.
struct Proxy {
    /// `None` while a request uses it.
    txn: Option<Txn>,
    /// The unit's leader epoch the proxy was opened under: its locks mean
    /// something only while it lasts.
    epoch: u64,
    /// When a request last ended (the hybrid clock's physical ms).
    last_ms: u64,
    /// Ends its lock wait from another request.
    interrupt: InterruptHandle,
    /// A release came while a request used it: rolled back when it ends.
    released: bool,
}

/// The engine's participant switch, the installed participant, and the
/// proxies standing here for transactions of other nodes.
#[derive(Default)]
pub(crate) struct PartSlot {
    on: AtomicBool,
    /// Sessions of a sharded tenant run on any node (SE1628): the tenant's
    /// own unit is served by a participant (and read on its leader) too.
    anywhere: AtomicBool,
    handle: RwLock<Option<Arc<dyn UnitParticipant>>>,
    proxies: Mutex<HashMap<(GlobalTxn, u64), Proxy>>,
    count: AtomicUsize,
    /// When the sweep last looked (physical ms).
    swept_ms: AtomicU64,
}

impl std::fmt::Debug for PartSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartSlot")
            .field("on", &self.on.load(Ordering::Relaxed))
            .field("proxies", &self.count.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// How often the proxy sweep looks.
const SWEEP_EVERY_MS: u64 = 1_000;

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// 1213: the proxy's unit changed leaders (its locks are gone).
fn proxy_lost(unit: u64) -> SprigError {
    SprigError::standard(
        1213,
        *b"40001",
        format!(
            "Deadlock found when trying to get lock; try restarting transaction (unit {unit}'s leader changed while the transaction held locks there)"
        ),
    )
}

/// Whether `unit` is one `tenant` may reach through a participant, and
/// every key and range of the request lies inside its keys (LLD 57's wall).
///
/// # Errors
/// The reason, as 39302-class refusal text.
pub fn check_part_scope(
    unit: u64,
    tenant: u64,
    keys: &[&[u8]],
    range: Option<&KeyRange>,
) -> std::result::Result<(), String> {
    let at = super::remote::ReadAt {
        unit,
        tenant,
        txn: 0,
        isolation: super::Isolation::RepeatableRead,
        rts: Ts(0),
        uncertainty_limit: Ts(0),
        observed: Ts(0),
    };
    super::remote::check_scope(&at, keys, range)
}

fn scope_error(why: &str) -> PartError {
    PartError::ends(SprigError::new(
        SprigCode::RemoteAccessDenied,
        format!("a remote participant's request was refused: {why}"),
    ))
}

impl crate::Engine {
    /// Installs (or with `None` removes) the participant for units led by
    /// other nodes. Routing also needs
    /// [`crate::Engine::set_remote_participant`].
    pub fn set_unit_participant(&self, p: Option<Arc<dyn UnitParticipant>>) {
        *self
            .part_slot()
            .handle
            .write()
            .unwrap_or_else(PoisonError::into_inner) = p;
    }

    /// Turns S2's routing on or off (`replication.remote_participant`, off
    /// by default): locks and writes of shard units led elsewhere go to
    /// their leaders, and commits across them no longer move leaderships.
    /// Transactions take it when they begin.
    pub fn set_remote_participant(&self, on: bool) {
        self.part_slot().on.store(on, Ordering::Release);
    }

    /// Whether S2's routing is on.
    #[must_use]
    pub fn remote_participant(&self) -> bool {
        self.part_slot().on.load(Ordering::Acquire)
    }

    /// Lets sessions of a sharded tenant run on a node that doesn't lead
    /// the tenant's own unit (`replication.sessions_anywhere`, N2P-10,
    /// SE1628; off by default): with S2 on, the tenant's unit is then
    /// locked and written through its leader's participant like a shard,
    /// and snapshot reads of it go to its leader (except a reader
    /// session's, which keep reading the copy here).
    pub fn set_sessions_anywhere(&self, on: bool) {
        self.part_slot().anywhere.store(on, Ordering::Release);
    }

    /// Whether sessions may run on any node: [`crate::Engine::set_sessions_anywhere`]
    /// and S2 both on.
    #[must_use]
    pub fn sessions_anywhere(&self) -> bool {
        let slot = self.part_slot();
        slot.on.load(Ordering::Acquire) && slot.anywhere.load(Ordering::Acquire)
    }

    /// Proxies standing here for transactions of other nodes.
    #[must_use]
    pub fn proxies_open(&self) -> usize {
        self.part_slot().count.load(Ordering::Acquire)
    }

    /// The participant for `unit` when calls about it go to its leader
    /// elsewhere: the switch is on, a participant is installed, and `unit`
    /// is a replicated unit of a tenant (its own or a shard's) that this
    /// node doesn't lead (or the participant says it serves it:
    /// [`UnitParticipant::serves`]). Locks and writes of the tenant's own
    /// unit go to it only with sessions on any node
    /// ([`crate::Engine::set_sessions_anywhere`]); resolutions and outcomes
    /// of commits anchored there always may.
    #[must_use]
    pub fn unit_participant_for(&self, unit: u64) -> Option<Arc<dyn UnitParticipant>> {
        let slot = self.part_slot();
        if !slot.on.load(Ordering::Acquire) {
            return None;
        }
        let h = slot
            .handle
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()?;
        if let Some(serves) = h.serves(unit) {
            return serves.then_some(h);
        }
        let u = UnitId(unit);
        let tenantish = crate::shards::shard_of_unit(u).is_some() || (unit >> 61 == 0 && unit != 0);
        if !tenantish || !self.is_replicated_unit(u) || self.leader_epoch(u) > 0 {
            return None;
        }
        Some(h)
    }

    /// The epoch under which this node may serve `unit` as its leader (1
    /// for a unit nobody else holds); `None` when it doesn't lead it.
    fn part_epoch(&self, unit: u64) -> Option<u64> {
        let u = UnitId(unit);
        if !self.is_replicated_unit(u) {
            return Some(1);
        }
        match self.leader_epoch(u) {
            0 => None,
            e => Some(e),
        }
    }

    /// Serves one locking request for a transaction coordinated elsewhere
    /// (`UnitPeer.Lock`), on its proxy for `at.unit`, made by the first
    /// request. Blocks while the proxy waits for a lock.
    ///
    /// # Errors
    /// Outside the tenant's scope (the transaction ends); this node doesn't
    /// lead the unit (39110; the transaction ends if a proxy held locks
    /// here); the proxy's unit changed leaders (1213); the request's own
    /// errors, with the proxy's scope.
    pub fn part_lock(&self, at: &PartRef, op: LockOp) -> PartResult<LockReply> {
        let (keys, range) = op.keys();
        check_part_scope(at.unit, at.tenant, &keys, range).map_err(|w| scope_error(&w))?;
        let mut t = self.take_proxy(at, true)?;
        let out = run_op(&mut t, op);
        // Pending versions it read are durable before the coordinator
        // acts on them (it can't wait on this node's log).
        let out = out.and_then(|r| {
            let dep = t.take_dep();
            if dep.index() > 0 {
                CommitPath::settle(self, &dep).map(|()| r)
            } else {
                Ok(r)
            }
        });
        let ended = !t.state().is_open;
        self.put_proxy(at, t);
        match out {
            Ok(r) => Ok(r),
            Err(e) => Err(PartError {
                error: e,
                ends_txn: ended,
            }),
        }
    }

    /// Prepares (or with `one_phase` commits) a transaction's share of
    /// `at.unit` (`UnitPeer.Prepare`): the prepare record in the unit's log
    /// under the proxy's leader epoch, durable before the answer; the
    /// proxy's locks then belong to a participant entry, which the
    /// coordinator's resolution (or the anchor's outcome) finishes. Answers
    /// this node's clock after the record (the prepare timestamp, SE1608),
    /// or the commit timestamp of a one-phase commit.
    ///
    /// # Errors
    /// The proxy is gone or its unit changed leaders (1213); the log
    /// refused or lost the entry (the transaction ends either way).
    pub fn part_prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<Ts> {
        let keys: Vec<&[u8]> = req.writes.iter().map(|(k, _)| k.as_ref()).collect();
        check_part_scope(at.unit, at.tenant, &keys, None).map_err(|w| scope_error(&w))?;
        let mut t = self.take_proxy(at, false)?;
        let shared = self.txn_shared();
        if req.one_phase {
            for (k, v) in &req.writes {
                let r = match v {
                    Some(v) => t.put(k.to_vec(), v.clone()),
                    None => t.delete(k.to_vec()),
                };
                if let Err(e) = r {
                    t.rollback();
                    self.drop_proxy(at);
                    return Err(PartError::ends(e));
                }
            }
            self.drop_proxy(at);
            let ticket = t.commit().map_err(PartError::ends)?;
            let cts = ticket.cts();
            CommitPath::settle(self, ticket.durable_ticket()).map_err(PartError::ends)?;
            return Ok(cts);
        }
        // No cutover here of rows the proxy locked may land between the
        // check of its maps and its prepare record, which the cutover then
        // waits for (SE2196): held until the record is queued.
        let held = t.hold_own_cutovers(&mut req.writes.iter().map(|(k, _)| k.as_ref()));
        // A cutover here moved rows the proxy locked: its locks no longer
        // keep writers of those rows out (SE2140).
        if held.is_none() || !t.maps_held() {
            t.rollback();
            self.drop_proxy(at);
            return Err(PartError::ends(super::errors::map_changed()));
        }
        let epoch = self.part_epoch(at.unit).unwrap_or(0);
        let dep = t.take_dep();
        if dep.index() > 0
            && let Err(e) = CommitPath::settle(self, &dep)
        {
            t.rollback();
            self.drop_proxy(at);
            return Err(PartError::ends(e));
        }
        let owner = t.id;
        let prepared = shared.part_prepare(
            self,
            (req.anchor, req.txid),
            owner,
            at.unit,
            epoch,
            req.writes.clone(),
            req.units.clone(),
            req.durability,
        );
        match prepared {
            Ok(ts) => {
                // The locks stay with the participant entry.
                t.detach();
                t.finish(super::transaction::Phase::Done);
                // A release that came while the prepare ran: the
                // coordinator gave up, so the share is dropped at once.
                if self.drop_proxy(at) {
                    shared.part_outcome((req.anchor, req.txid), RemoteOutcome::Aborted);
                    self.resolve_cross_unit();
                    return Err(PartError::ends(super::errors::deadlock()));
                }
                Ok(ts)
            }
            Err(e) => {
                t.rollback();
                self.drop_proxy(at);
                Err(PartError::ends(e))
            }
        }
    }

    /// Commits a whole transaction whose coordinator leads none of its
    /// units, from `at.unit`'s proxy here (`UnitPeer.Prepare` with
    /// `others`; SE1628). This node coordinates the commit across units as
    /// if the transaction had run here: `at.unit` (led here) anchors with
    /// `req.writes`; each of `others` is prepared through its own proxy
    /// (on its leader, this node included) and resolved from here. Answers
    /// the commit timestamp once the commit point is durable.
    ///
    /// # Errors
    /// Outside the tenant's scope; the proxy is gone or its unit changed
    /// leaders (1213); no participant is installed; the commit's own
    /// errors. The transaction ends in every case.
    pub fn part_commit(
        &self,
        at: &PartRef,
        req: &PrepareReq,
        others: &[OtherShare],
    ) -> PartResult<Ts> {
        let keys: Vec<&[u8]> = req.writes.iter().map(|(k, _)| k.as_ref()).collect();
        check_part_scope(at.unit, at.tenant, &keys, None).map_err(|w| scope_error(&w))?;
        for o in others {
            if o.part.tenant != at.tenant || o.part.gtxn != at.gtxn || o.part.unit == at.unit {
                return Err(scope_error("a share of another transaction or tenant"));
            }
            let keys: Vec<&[u8]> = o.writes.iter().map(|(k, _)| k.as_ref()).collect();
            check_part_scope(o.part.unit, at.tenant, &keys, None).map_err(|w| scope_error(&w))?;
        }
        let handle = self
            .part_slot()
            .handle
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(handle) = handle else {
            return Err(PartError::ends(SprigError::internal(
                "no remote participant is installed on this node",
            )));
        };
        let mut t = self.take_proxy(at, false)?;
        // Other units whose proxies stand here too: their shares join this
        // commit as units led here (a participant entry of this node for a
        // commit this node coordinates would clash with its own record);
        // their proxies keep the locks until the commit is done.
        let mut here: Vec<(PartRef, Txn)> = Vec::new();
        let mut far = Vec::new();
        let mut failed = None;
        for o in others {
            if !self.has_proxy(&o.part) {
                far.push((o.part.unit, Arc::clone(&handle), o.writes.clone()));
                continue;
            }
            match self.take_proxy(&o.part, false) {
                Ok(p) => {
                    t.adopt_writes(o.writes.clone());
                    here.push((o.part.clone(), p));
                }
                Err(e) => {
                    failed = Some(e);
                    break;
                }
            }
        }
        let finish_here = |here: Vec<(PartRef, Txn)>| {
            for (part, p) in here {
                self.drop_proxy(&part);
                p.rollback();
            }
        };
        if failed.is_none() {
            for (k, v) in &req.writes {
                let r = match v {
                    Some(v) => t.put(k.to_vec(), v.clone()),
                    None => t.delete(k.to_vec()),
                };
                if let Err(e) = r {
                    failed = Some(PartError::ends(e));
                    break;
                }
            }
        }
        if let Some(e) = failed {
            t.rollback();
            self.drop_proxy(at);
            finish_here(here);
            return Err(PartError::ends(e.error));
        }
        t.adopt_parts(at.gtxn, far);
        // A release that came meanwhile: the coordinator gave up.
        if self.drop_proxy(at) {
            t.rollback();
            finish_here(here);
            return Err(PartError::ends(super::errors::deadlock()));
        }
        let done = t.commit();
        finish_here(here);
        let ticket = done.map_err(PartError::ends)?;
        let cts = ticket.cts();
        CommitPath::settle(self, ticket.durable_ticket()).map_err(PartError::ends)?;
        Ok(cts)
    }

    /// Whether a proxy of `at` stands here.
    fn has_proxy(&self, at: &PartRef) -> bool {
        lock(&self.part_slot().proxies).contains_key(&(at.gtxn, at.unit))
    }

    /// Rolls back the proxy of `at` (`UnitPeer.Release`), or with
    /// `interrupt_only` ends its lock wait (`KILL QUERY` on the
    /// coordinator). Unknown proxies are ignored.
    pub fn part_release(&self, at: &PartRef, interrupt_only: bool) {
        let slot = self.part_slot();
        let mut m = lock(&slot.proxies);
        let k = (at.gtxn, at.unit);
        let Some(p) = m.get_mut(&k) else {
            return;
        };
        if interrupt_only {
            p.interrupt.interrupt(crate::locks::Interrupt::Kill);
            return;
        }
        if let Some(t) = p.txn.take() {
            m.remove(&k);
            slot.count.fetch_sub(1, Ordering::AcqRel);
            drop(m);
            t.rollback();
        } else {
            p.released = true;
            p.interrupt.interrupt(crate::locks::Interrupt::Kill);
        }
    }

    /// Finishes this node's part of a commit across units
    /// (`UnitPeer.Resolve`): the outcome comes from the coordinator or the
    /// anchor's leader. Answers whether the unit holds no prepare record of
    /// it any more (it is finished here), waiting up to a few seconds for
    /// the finishing entry.
    ///
    /// # Errors
    /// This node doesn't lead the unit (39110); the store failed.
    pub fn part_resolve(&self, req: &ResolveReq) -> Result<bool> {
        check_part_scope(req.unit, req.tenant, &[], None)
            .map_err(|w| SprigError::new(SprigCode::RemoteAccessDenied, w))?;
        if self.part_epoch(req.unit).is_none() {
            return Err(super::remote::not_led(req.unit));
        }
        let key = (req.anchor, req.txid);
        let shared = self.txn_shared();
        if !shared.part_known(key) {
            if !shared.part_has_prepare(self, req.unit, key)? {
                return Ok(true);
            }
            // Prepared here, not loaded yet (a leadership taken a moment
            // ago): read the unit's records back.
            shared.load_cross_led(self, req.unit);
        }
        shared.part_outcome(key, req.outcome);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            self.resolve_cross_unit();
            if let Some(t) = shared.part_finishing(key, req.unit) {
                let _ = CommitPath::settle(self, &t);
                self.resolve_cross_unit();
            }
            if !shared.part_has_prepare(self, req.unit, key)? {
                return Ok(true);
            }
            if std::time::Instant::now() >= deadline {
                return Ok(false);
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// What the anchor's log says of a commit across units
    /// (`UnitPeer.Outcome`), on the anchor's leader. A transaction nobody
    /// here still coordinates and that has no final record is aborted
    /// through the anchor's log first (SE402): `Pending` until that is
    /// durable.
    ///
    /// # Errors
    /// This node doesn't lead the anchor (39110); the store failed.
    pub fn anchor_outcome(&self, req: &OutcomeReq) -> Result<RemoteOutcome> {
        check_part_scope(req.anchor, req.tenant, &[], None)
            .map_err(|w| SprigError::new(SprigCode::RemoteAccessDenied, w))?;
        if self.part_epoch(req.anchor).is_none() {
            return Err(super::remote::not_led(req.anchor));
        }
        let out = self
            .txn_shared()
            .anchor_outcome(self, (req.anchor, req.txid))?;
        if out == RemoteOutcome::Pending {
            self.resolve_cross_unit();
        }
        Ok(out)
    }

    /// Rolls back proxies whose coordinator has been silent for the stale
    /// time (`set_cross_unit_stale_ms`, 30 s) and proxies whose unit
    /// changed leaders (their locks mean nothing now). Prepared parts
    /// aren't proxies any more: they follow the anchor. Called by the
    /// cross-unit resolver; looks once a second.
    pub fn sweep_proxies(&self) {
        let slot = self.part_slot();
        if slot.count.load(Ordering::Acquire) == 0 {
            return;
        }
        let now = self.txn_shared().hlc.physical_ms();
        let last = slot.swept_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < SWEEP_EVERY_MS {
            return;
        }
        slot.swept_ms.store(now, Ordering::Relaxed);
        let stale = self.txn_shared().cross_stale_ms();
        let mut gone = Vec::new();
        {
            let mut m = lock(&slot.proxies);
            m.retain(|(_, unit), p| {
                let moved = self.part_epoch(*unit) != Some(p.epoch);
                let silent = now.saturating_sub(p.last_ms) >= stale;
                if p.txn.is_some() && (moved || silent) {
                    if let Some(t) = p.txn.take() {
                        gone.push(t);
                    }
                    return false;
                }
                true
            });
            slot.count.store(m.len(), Ordering::Release);
        }
        for t in gone {
            tracing::info!(
                txn = t.id,
                "a remote transaction's proxy was rolled back: its coordinator went silent or the unit's leader changed"
            );
            t.rollback();
        }
    }

    /// Rolls back every proxy here at once (the engine is going away: a
    /// proxy's transaction holds the engine, so one left behind would keep
    /// it open).
    pub fn drop_proxies(&self) {
        let slot = self.part_slot();
        let gone: Vec<Txn> = {
            let mut m = lock(&slot.proxies);
            let all = m.drain().filter_map(|(_, mut p)| p.txn.take()).collect();
            slot.count.store(0, Ordering::Release);
            all
        };
        for t in gone {
            t.rollback();
        }
    }

    /// The proxy of `at`, taken out for one request; made by the first
    /// locking request (`create`).
    fn take_proxy(&self, at: &PartRef, create: bool) -> PartResult<Txn> {
        let slot = self.part_slot();
        let epoch = self.part_epoch(at.unit);
        let k = (at.gtxn, at.unit);
        let mut m = lock(&slot.proxies);
        if let Some(p) = m.get_mut(&k) {
            let Some(mut t) = p.txn.take() else {
                return Err(PartError::statement(SprigError::internal(
                    "a remote transaction's proxy is busy with another request",
                )));
            };
            if epoch != Some(p.epoch) {
                m.remove(&k);
                slot.count.fetch_sub(1, Ordering::AcqRel);
                drop(m);
                t.rollback();
                return Err(PartError::ends(proxy_lost(at.unit)));
            }
            t.proxy_sync(at.stmt, at.view);
            return Ok(t);
        }
        let Some(epoch) = epoch else {
            return Err(PartError::statement(super::remote::not_led(at.unit)));
        };
        if !create || at.opened {
            // The proxy is gone (swept, or a leader change): its locks
            // went with it.
            return Err(PartError::ends(proxy_lost(at.unit)));
        }
        let path: Arc<dyn CommitPath> = Arc::new(self.clone());
        let mut t = Txn::begin_proxy(path, at.opts, at.view);
        t.proxy_sync(at.stmt, at.view);
        self.txn_shared()
            .locks
            .mark_distributed(t.id, Some(at.gtxn));
        // Every later commit here is above the coordinator's view.
        if let Some(v) = at.view {
            self.txn_shared().observe(v);
        }
        m.insert(
            k,
            Proxy {
                txn: None,
                epoch,
                last_ms: self.txn_shared().hlc.physical_ms(),
                interrupt: t.interrupt_handle(),
                released: false,
            },
        );
        slot.count.store(m.len(), Ordering::Release);
        Ok(t)
    }

    /// Puts the proxy back after a request (or drops it: it ended, or a
    /// release came meanwhile).
    fn put_proxy(&self, at: &PartRef, t: Txn) {
        let slot = self.part_slot();
        let k = (at.gtxn, at.unit);
        let mut m = lock(&slot.proxies);
        let keep = t.state().is_open && m.get(&k).is_some_and(|p| !p.released);
        if keep {
            if let Some(p) = m.get_mut(&k) {
                p.txn = Some(t);
                p.last_ms = self.txn_shared().hlc.physical_ms();
            }
            return;
        }
        m.remove(&k);
        slot.count.store(m.len(), Ordering::Release);
        drop(m);
        t.rollback();
    }

    /// Forgets the proxy of `at`; true if a release came for it while a
    /// request used it.
    fn drop_proxy(&self, at: &PartRef) -> bool {
        let slot = self.part_slot();
        let mut m = lock(&slot.proxies);
        let released = m.remove(&(at.gtxn, at.unit)).is_some_and(|p| p.released);
        slot.count.store(m.len(), Ordering::Release);
        released
    }
}

/// Runs one request on a proxy (its blocking forms: a request has its own
/// thread on the participant).
fn run_op(t: &mut Txn, op: LockOp) -> Result<LockReply> {
    match op {
        LockOp::Lock { key, req } => t.lock_blocking(&key, req).map(LockReply::Granted),
        LockOp::Get { key, req } => t.lock_get_blocking(&key, req).map(LockReply::Row),
        LockOp::Insert { key, how } => t.lock_insert_blocking(&key, how).map(LockReply::Probe),
        LockOp::Write { key, put, written } => t
            .lock_for_write(&key, put, written)
            .map(|()| LockReply::Done),
        LockOp::Gap { range } => t.lock_gap(&range).map(|()| LockReply::Done),
        LockOp::Scan {
            range,
            dir,
            limit,
            req,
        } => t
            .scan_lock_blocking(&range, dir, limit, req)
            .map(LockReply::Rows),
        LockOp::Unlock { key } => Ok(LockReply::Granted(t.unlock_reporting(&key))),
        LockOp::Current { key } => t.read_current(&key).map(LockReply::Value),
        LockOp::RollbackStatement => {
            t.rollback_statement();
            Ok(LockReply::Done)
        }
    }
}

/// The participant id a coordinator's transaction has across the cluster.
#[must_use]
pub fn global_of(shared: &super::TxnShared, txn: TxnId) -> GlobalTxn {
    shared.locks.mark_distributed(txn, None);
    shared.locks.global(txn)
}

#[cfg(test)]
mod tests;
