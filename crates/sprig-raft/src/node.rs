//! A node: every group it hosts, and the loop that drives them.
//!
//! # One turn of the loop
//!
//! 1. Step every frame that arrived (each frame is one peer node's messages
//!    for all groups), then tick the groups that aren't quiesced and check
//!    store liveness.
//! 2. For every group with work, take raft-rs's `Ready`: new entries, hard
//!    state and snapshots go into one [`WriteBatch`]; messages are queued
//!    per destination node; committed entries are kept for step 4.
//! 3. Write the batch, sync once if any group needs it, then send one frame
//!    per destination node.
//! 4. Tell raft-rs the batch is durable, apply committed entries to the
//!    state machines, resolve proposals and reads, take snapshots.
//!
//! Callers (proposals, reads, membership changes) act on a group under its
//! lock from any thread and leave the rest to the loop.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

use protobuf::Message as _;
use raft::prelude::{
    ConfChange, ConfChangeV2, ConfState, Entry, EntryType, HardState, Message, MessageType,
    Snapshot, SnapshotMetadata,
};
use raft::{ProgressState, RawNode, ReadOnlyOption, SnapshotStatus, StateRole};
use sprig_common::time::Clock;
use sprig_engine::log::Durability;

use crate::config::RaftConfig;
use crate::error::RaftError;
use crate::lease::Lease;
use crate::logstore::{GroupWrite, LogStore, RecoveredGroup, SnapshotWrite, WriteBatch};
use crate::slot::Slot;
use crate::sm::{SnapshotExporter, SnapshotImporter, StateMachine, StateMachineFactory};
use crate::storage::GroupStorage;
use crate::transport::Transport;
use crate::turnwatch::Step;
use crate::wire::{Frame, Item};
use crate::{GroupId, INIT_INDEX, INIT_TERM, NodeId};

/// Events a test harness can watch (all no-ops by default).
pub trait Observer: Send + Sync {
    /// The replica's role changed: `leader` at `term`, or not leader.
    fn on_role(&self, group: GroupId, term: u64, leader: bool) {
        let _ = (group, term, leader);
    }
    /// A read was answered under the lease that started at `start` (node
    /// clock), at `now`.
    fn on_lease_read(&self, group: GroupId, term: u64, start: Instant, now: Instant) {
        let _ = (group, term, start, now);
    }
    /// The replica stopped using its lease of `term` at `at` (node clock):
    /// it started a leader transfer or stopped leading. After a transfer
    /// that didn't move the leadership, a lease of the same term may come
    /// back, started after `at` (SE1990).
    fn on_lease_end(&self, group: GroupId, term: u64, at: Instant) {
        let _ = (group, term, at);
    }
    /// Leases were dropped before their end for `cause` (a
    /// `sprig_node_lease_drops_total` label): `group`'s, or every one of
    /// the node's (`group` 0) when its clock was found to have stood still
    /// (SE1821–SE1823).
    fn on_lease_drop(&self, group: GroupId, cause: &'static str) {
        let _ = (group, cause);
    }
    /// An entry was applied.
    fn on_apply(&self, group: GroupId, index: u64, term: u64) {
        let _ = (group, index, term);
    }
    /// The replica, created again after its removal at `removed_at`,
    /// refused a snapshot at `index` (at or below it: from before the
    /// removal) (SE1104).
    fn on_stale_snapshot_refused(&self, group: GroupId, index: u64, removed_at: u64) {
        let _ = (group, index, removed_at);
    }
    /// A snapshot transfer of `group` to `to` went on from the `offset`
    /// bytes `to` already held of its file (`total` bytes), instead of
    /// starting over (SE1308).
    fn on_snapshot_resumed(&self, group: GroupId, to: NodeId, offset: u64, total: u64) {
        let _ = (group, to, offset, total);
    }
    /// A replica of `group` asked this node, which it takes for the
    /// group's leader, to close the group's timestamp at or above `ts`
    /// (SE2006). Called on the driver, with no group locked.
    fn on_close_want(&self, group: GroupId, ts: u64) {
        let _ = (group, ts);
    }
}

struct NoObserver;
impl Observer for NoObserver {}

/// Learns a proposal's outcome. The driver calls exactly one method once.
pub trait Waiter: Send {
    /// The entry committed and was applied at `index`.
    fn applied(&mut self, index: u64);
    /// The entry at `index` failed.
    fn failed(&mut self, index: u64, err: RaftError);
}

struct SlotWaiter(Slot<Result<u64, RaftError>>);

impl Waiter for SlotWaiter {
    fn applied(&mut self, index: u64) {
        self.0.set(Ok(index));
    }
    fn failed(&mut self, _index: u64, err: RaftError) {
        self.0.set(Err(err));
    }
}

/// What a node is built from.
pub struct NodeOptions {
    /// This node.
    pub id: NodeId,
    /// Settings.
    pub config: RaftConfig,
    /// The node's log.
    pub store: Arc<dyn LogStore>,
    /// Frames to other nodes.
    pub transport: Arc<dyn Transport>,
    /// Monotonic time for ticks, leases and liveness.
    pub clock: Arc<dyn Clock>,
    /// Each group's state machine.
    pub machines: Arc<dyn StateMachineFactory>,
    /// Events for test harnesses.
    pub observer: Option<Arc<dyn Observer>>,
    /// Seeds election timeouts and the node's incarnation id (simulations
    /// pass the run's seed; production any random number).
    pub seed: u64,
}

/// One group as seen from this node.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupStatus {
    /// The group.
    pub group: GroupId,
    /// The current term.
    pub term: u64,
    /// The leader this replica knows of.
    pub leader: Option<NodeId>,
    /// Whether this replica leads.
    pub is_leader: bool,
    /// The commit index.
    pub committed: u64,
    /// The applied index.
    pub applied: u64,
    /// The last index in the log.
    pub last_index: u64,
    /// Whether the group is quiesced here.
    pub quiesced: bool,
    /// Voters (the incoming half in a joint configuration).
    pub voters: Vec<NodeId>,
    /// The outgoing voters of a joint configuration.
    pub voters_outgoing: Vec<NodeId>,
    /// Learners.
    pub learners: Vec<NodeId>,
}

/// What a group's log holds here ([`Node::log_held`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogHeld {
    /// The index the log is trimmed to: entries above it are held.
    pub trimmed_to: u64,
    /// The last index in the log.
    pub last: u64,
    /// Payload bytes of the entries held (in memory or on disk).
    pub bytes: u64,
}

/// Counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NodeStats {
    /// Loop turns.
    pub turns: u64,
    /// Log store writes.
    pub writes: u64,
    /// Log store syncs.
    pub syncs: u64,
    /// Time the log writer spent in synced writes and syncs, in
    /// microseconds (the log writer thread only).
    pub sync_micros: u64,
    /// Frames sent.
    pub frames_sent: u64,
    /// Frames received.
    pub frames_received: u64,
    /// Raft messages sent.
    pub messages_sent: u64,
    /// Group ticks.
    pub group_ticks: u64,
    /// Reads answered under a lease.
    pub lease_reads: u64,
    /// Reads that went through `ReadIndex`.
    pub index_reads: u64,
    /// Groups hosted.
    pub groups: u64,
    /// Groups not quiesced.
    pub active: u64,
    /// Snapshots this node received but could not restore: each was
    /// refused (nothing of it kept), and its group waits for the leader to
    /// send one again.
    pub snapshot_restore_failures: u64,
    /// Leadership requests this node (as leader) declined because the
    /// asking replica lagged or wasn't replicated to in step (SE826).
    pub leadership_requests_declined: u64,
    /// Snapshots built into files off the driver thread.
    pub snapshots_built: u64,
    /// Snapshot bytes sent in chunks.
    pub snapshot_bytes_sent: u64,
    /// Snapshot bytes received in chunks.
    pub snapshot_bytes_received: u64,
    /// Ticks not counted because the driver was held up longer than
    /// [`RaftConfig::max_turn_ticks`] ticks (a long turn, a starved host).
    pub late_ticks: u64,
    /// Role changes of this node's replicas (to or from leader, candidate,
    /// pre-candidate or follower).
    pub role_changes: u64,
    /// Snapshots let go of because the log above them outgrew
    /// [`RaftConfig::snapshot_pin_bytes`] before the replica got them.
    pub snapshots_abandoned: u64,
    /// The longest turn of the driver loop since the node opened, in
    /// microseconds (a turn that runs long delays every group's ticks).
    pub max_turn_micros: u64,
    /// Heartbeats and heartbeat responses dropped because a later one of
    /// the same turn superseded them (a replica that was held up).
    pub heartbeats_coalesced: u64,
    /// Appends not sent because the same turn sent the same entries to the
    /// same peer again (a probing leader's resends).
    pub appends_deduplicated: u64,
    /// Turns that left committed entries for the next turn to apply (their
    /// apply budget ran out).
    pub applies_deferred: u64,
    /// Times a group held back its persisted mark because its apply thread
    /// had more than [`RaftConfig::apply_queue_bytes`] to apply (SE1092).
    pub persist_holds: u64,
    /// How much longer than the election timeout this node's replicas that
    /// aren't leading wait for their leader now, per mille (1000: no
    /// longer): stretched while log syncs are slow (SE2321).
    pub election_stretch_per_mille: u64,
    /// Ticks the stretch left uncounted, over this node's replicas that
    /// aren't leading (SE2321).
    pub stretched_ticks: u64,
    /// Membership changes, snapshot installs and snapshot builds that waited
    /// for a group's apply thread to finish what it had (SE1091).
    pub apply_barrier_waits: u64,
    /// Snapshots refused by a replica created again after its removal,
    /// because they were taken at or below the removal: their membership
    /// predates it (SE1104). The leader sends a newer one.
    pub stale_snapshots_refused: u64,
    /// Snapshot transfers this node sent that went on from bytes the
    /// follower already held, instead of starting over: after a broken
    /// connection, lost chunks, or a transfer sent again (SE1308). Each
    /// time a transfer goes on that way counts.
    pub snapshot_transfers_resumed: u64,
    /// The bytes those transfers didn't send again (what the follower held
    /// each time).
    pub snapshot_bytes_resumed: u64,
    /// Snapshot offers no follower answered in time: the whole file went
    /// (a follower of an older build, or one too busy to answer).
    pub snapshot_offers_unanswered: u64,
    /// Unfinished snapshot files this node received and dropped after
    /// [`RaftConfig::snapshot_partial_ttl`] unused.
    pub snapshot_partials_expired: u64,
    /// Snapshot files this node received in full whose bytes didn't hash to
    /// what their sender offered: dropped, and sent again.
    pub snapshot_files_damaged: u64,
    /// Times this node's snapshot sender waited for room in its window
    /// (SE1528): its follower hadn't confirmed enough of what was sent, or
    /// the transport hadn't sent what was queued (a slow follower or link).
    pub snapshot_window_waits: u64,
    /// The most snapshot bytes one of this node's transfers had on their
    /// way at once (sent and not confirmed, or queued unsent; SE1528).
    pub snapshot_on_the_way_peak: u64,
    /// The most received snapshot chunk bytes that waited at once for this
    /// node's receive thread to write them.
    pub snapshot_chunks_queued_peak: u64,
    /// Leases dropped before their end, by cause: `[peer_offset,
    /// higher_term, tsc, boottime, realtime]`. All but `higher_term` count
    /// times this node found its monotonic clock had stood still (a VM its
    /// host stopped and resumed) and dropped every lease at once, once per
    /// lease and cause (SE1821, SE1822); `higher_term` counts group leases
    /// dropped because a message of a newer term arrived for a group this
    /// node led (SE1823). A healthy cluster shows none.
    pub lease_drops: [u64; 5],
    /// Leases published for the lock-free check ([`Node::leader_barrier`]):
    /// how often a leader found its lease holding again (renewals).
    pub lease_publishes: u64,
}

#[derive(Default)]
struct Counters {
    turns: AtomicU64,
    writes: AtomicU64,
    syncs: AtomicU64,
    sync_micros: AtomicU64,
    frames_sent: AtomicU64,
    frames_received: AtomicU64,
    messages_sent: AtomicU64,
    group_ticks: AtomicU64,
    lease_reads: AtomicU64,
    index_reads: AtomicU64,
    snapshot_restore_failures: AtomicU64,
    leadership_requests_declined: AtomicU64,
    snapshots_built: AtomicU64,
    snapshot_bytes_sent: AtomicU64,
    snapshot_bytes_received: AtomicU64,
    /// Payload bytes of entries appended to groups' logs.
    appended_bytes: AtomicU64,
    late_ticks: AtomicU64,
    role_changes: AtomicU64,
    snapshots_abandoned: AtomicU64,
    max_turn_micros: AtomicU64,
    heartbeats_coalesced: AtomicU64,
    appends_deduplicated: AtomicU64,
    applies_deferred: AtomicU64,
    persist_holds: AtomicU64,
    election_stretch_per_mille: AtomicU64,
    stretched_ticks: AtomicU64,
    apply_barrier_waits: AtomicU64,
    stale_snapshots_refused: AtomicU64,
    snapshot_transfers_resumed: AtomicU64,
    snapshot_bytes_resumed: AtomicU64,
    snapshot_offers_unanswered: AtomicU64,
    snapshot_window_waits: AtomicU64,
    snapshot_on_the_way_peak: AtomicU64,
    lease_drops: [AtomicU64; 5],
    lease_publishes: AtomicU64,
}

fn bump(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

/// Microseconds since `t`.
fn micros(t: Instant) -> u64 {
    u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX)
}

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A group's commit and apply progress, readable without its lock.
#[derive(Default)]
pub(crate) struct Progress {
    committed: AtomicU64,
    applied: AtomicU64,
    closed: AtomicBool,
    mu: Mutex<()>,
    cv: Condvar,
    notify: tokio::sync::Notify,
}

impl Progress {
    fn set(&self, committed: u64, applied: u64) {
        self.committed.fetch_max(committed, Ordering::AcqRel);
        self.applied.fetch_max(applied, Ordering::AcqRel);
        drop(lock(&self.mu));
        self.cv.notify_all();
        self.notify.notify_waiters();
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.set(0, 0);
    }

    fn wait_applied(&self, index: u64) -> Result<(), RaftError> {
        let mut g = lock(&self.mu);
        loop {
            if self.applied.load(Ordering::Acquire) >= index {
                return Ok(());
            }
            if self.closed.load(Ordering::Acquire) {
                return Err(RaftError::Closed);
            }
            g = self.cv.wait(g).unwrap_or_else(PoisonError::into_inner);
        }
    }

    async fn wait_applied_async(&self, index: u64) -> Result<(), RaftError> {
        loop {
            let n = self.notify.notified();
            let mut n = std::pin::pin!(n);
            n.as_mut().enable();
            if self.applied.load(Ordering::Acquire) >= index {
                return Ok(());
            }
            if self.closed.load(Ordering::Acquire) {
                return Err(RaftError::Closed);
            }
            n.await;
        }
    }
}

struct Pending {
    term: u64,
    index: u64,
    conf: bool,
    waiter: Box<dyn Waiter>,
}

/// Which peers' snapshots go at a pace of their own, in bytes a second
/// (`None`: the node's own pace, on its sender thread):
/// [`Node::set_snapshot_peer_rate`].
pub type PeerRate = Arc<dyn Fn(NodeId) -> Option<u64> + Send + Sync>;

/// Where a read's answer arrives ([`Node::read`], [`Node::read_barrier`],
/// [`Node::leader_barrier`]).
pub type ReadSlot = Slot<Result<Vec<u8>, RaftError>>;

struct ReadReq {
    slot: ReadSlot,
    query: Vec<u8>,
    /// When it was asked: its `ReadIndex` answer gives the group's read
    /// round trip ([`Node::read_rtt`]).
    sent: Instant,
}

#[allow(clippy::struct_excessive_bools)] // independent flags of one group's state
struct Group {
    id: GroupId,
    raw: RawNode<GroupStorage>,
    /// The state machine is durable ([`StateMachine::durable`]), and how it
    /// writes and restores snapshots off the driver: asked once, when the
    /// group starts, so the driver never waits for the machine's lock to
    /// learn them.
    durable: bool,
    exporter: Option<Arc<dyn SnapshotExporter>>,
    importer: Option<Arc<dyn SnapshotImporter>>,
    /// The last entry applied, as published to the group's readers,
    /// proposers and raft-rs: the machine may already hold more
    /// ([`Machine::applied`]) while its apply thread publishes.
    applied: u64,
    applied_term: u64,
    /// The last entry handed to the apply thread (SE1090); at least
    /// `applied`.
    queued_to: u64,
    /// [`Group::deferred`] starts with a membership change (or the group
    /// waits for a snapshot install) that waits for the apply thread to
    /// finish what it was handed: its last batch marks the group dirty.
    barrier_wait: bool,
    /// A ready persisted whose number raft-rs isn't told yet: the apply
    /// thread has more than [`RaftConfig::apply_queue_bytes`] to apply, and
    /// raft-rs hands out no newer committed entries until it is (SE1092).
    held_persist: Option<u64>,
    /// The replica was removed here: a read that waits on it gets no answer.
    gone: bool,
    applied_conf: ConfState,
    /// The index `applied_conf` holds from: the last membership change
    /// applied, or the snapshot point. The log may be trimmed at any
    /// applied index from here on with `applied_conf` as its membership.
    conf_index: u64,
    pending: VecDeque<Pending>,
    /// `ReadIndex` requests waiting for the leader to confirm, by context.
    reads: BTreeMap<u64, ReadReq>,
    /// The latest round trip of a `ReadIndex` here, from asking to the
    /// leader's answer (SE2232): how long a read barrier's try waits.
    read_rtt: Option<Duration>,
    /// Reads with a confirmed index, waiting for it to be applied.
    waiting: Vec<(u64, ReadReq)>,
    lease: Lease,
    /// The cell's [`Cell::lease_until`].
    lease_until: Arc<AtomicU64>,
    quiesced: bool,
    idle: u32,
    role: (u64, StateRole),
    /// Ticks each follower has waited for a snapshot.
    snap_wait: BTreeMap<NodeId, u32>,
    /// A snapshot (file id, index) is being restored off the driver: the
    /// group's Raft state stays as it was until its message is stepped
    /// (no messages, ticks or elections meanwhile).
    restoring: Option<(u64, u64)>,
    /// The snapshot (file id, index) already restored off the driver, whose
    /// message was just stepped: its ready installs it without restoring.
    prerestored: Option<(u64, u64)>,
    /// The index of a snapshot being built off the driver (fixed when the
    /// build took its point): trims keep the log above it, as they do for
    /// the snapshot held to send ([`Node::compact_durable`]).
    building_at: Option<u64>,
    /// The size of the newest snapshot this replica built (0: none yet). A
    /// leader keeps up to this much log for a lagging replica, not only
    /// `retain_log_bytes`: a replica that just installed that snapshot
    /// catches up from the log written while it was sent and restored
    /// (SE1520), and a replica that is down a while costs no more log than
    /// a new snapshot would.
    snap_bytes: u64,
    /// Committed entries a turn handed out but didn't apply: its apply
    /// budget ([`APPLY_BUDGET`]) ran out. The next turn applies them first.
    deferred: Vec<Entry>,
    /// A planned transfer waits for the writes already proposed: new
    /// proposals are refused meanwhile ([`Node::transfer_leader_drained`]).
    draining: bool,
    /// This replica was created again after this node had removed it at
    /// this index (its tombstone; 0: it wasn't). A snapshot at or below
    /// it was taken before the removal: its membership is one this node
    /// has left, and installing it would bring back a replica that
    /// forgot what it acknowledged, perhaps as a voter. Refused (SE1104).
    removed_at: u64,
    /// The turn ([`NodeStats::turns`]) in which a message stepped here
    /// restarted this replica's election timer (its leader's append,
    /// heartbeat or snapshot; a vote it granted). That turn's ticks are
    /// time that passed before the message was stepped, so they don't count
    /// for this replica (SE1580).
    timer_turn: u64,
    /// What is left of a tick the election stretch didn't count yet, in
    /// thousandths of a stretched tick (SE2321).
    tick_carry: u64,
    /// The election timer's count when the driver last ticked it: lower
    /// now, and a message restarted it since (the carry goes).
    tick_seen: usize,
    /// When this leader last sent a transfer's `MsgTimeoutNow`, and until
    /// when, after raft-rs gave the transfer up, it still holds proposals
    /// back: its target may still be campaigning (SE2321).
    timeout_now_at: Option<Instant>,
    transfer_hold: Option<Instant>,
    /// A new group's starting record, not yet in a batch: the driver's
    /// next collect of the group puts it in the batch ahead of anything
    /// the group writes (SE2200).
    start: Option<GroupWrite>,
    /// How far this replica trails its leader, in time, when it doesn't
    /// lead ([`crate::lag`], SE2103).
    marks: crate::lag::LeadMarks,
}

/// Whether a replica created again after its removal at `removed_at` drops
/// a vote request (SE1155). Its earlier incarnation acknowledged entries up
/// to the removal, which may have counted toward their commit (the joint
/// configuration that removed it needed it); the new one starts with an
/// empty log, so it would grant its vote to any candidate, even one that
/// lacks those entries and still lists this node as a voter (a replica cut
/// off before the removal): that candidate wins with the old membership
/// and overwrites what the new one committed (the simulator's split brains,
/// seeds 7,304,905 and 7,309,864). Until its log reaches past the removal
/// it answers no vote, as before it was created again (a vote request
/// never creates a replica over a tombstone). The leader that re-added it
/// needs no vote from it: it is a learner, and a promotion comes after the
/// re-add, which is past the removal.
fn refuses_vote_after_removal(g: &Group, m: &Message) -> bool {
    if g.removed_at == 0 || g.raw.raft.raft_log.last_index() > g.removed_at {
        return false;
    }
    tracing::debug!(
        group = g.id,
        from = m.from,
        term = m.term,
        candidate_last = m.index,
        removed_at = g.removed_at,
        "raft: a vote request to a replica created again after its removal was dropped; it votes once its log is past the removal"
    );
    true
}

/// The most time one driver turn spends applying committed entries: past
/// it, what is left waits for the next turn, so the driver goes back to
/// its messages and ticks (heartbeats, votes, replies) in between. A
/// follower whose apply ran for seconds under a bulk load stopped
/// answering its leader, which then lost its quorum (check-quorum).
const APPLY_BUDGET: Duration = Duration::from_millis(100);

/// A log sync this long is logged ([`Node::note_slow_sync`]).
const SLOW_SYNC: Duration = Duration::from_millis(500);

/// A log store's housekeeping this long is logged (raft-engine's purge
/// rewrites the entries old files still hold, SE1160).
const SLOW_MAINTAIN: Duration = Duration::from_secs(2);
/// The most bytes of entries one state machine apply call takes, so the
/// budget is checked between calls of bounded size.
const APPLY_CHUNK: usize = 1 << 20;

/// [`Node::prepare_group`]'s answer.
struct Prepared {
    sm: Box<dyn StateMachine>,
    skip_until: u64,
    trim: Option<Snapshot>,
}

impl Group {
    /// Whether the driver should take this group's next ready now. A group
    /// held back (SE1092) whose ready would carry nothing but more
    /// committed entries waits for a frame, a tick, a proposal, or its
    /// apply thread getting back under the bound (SE2505, SE1238). Each of
    /// those readies carries one entry (SE1114), so the apply queue grows
    /// by at most one entry for each of them. Before, the group was taken
    /// again at once, turn after turn, and its queue grew by one entry for
    /// each read of the log the driver could make: with reads faster than
    /// the applies, the whole stretch reached the queue (SE1236); with
    /// slower ones, the apply thread, which publishes under the group's
    /// lock, waited out each read and never got back under the bound
    /// (SE2417).
    fn wants_ready(&self) -> bool {
        if !self.raw.has_ready() {
            return false;
        }
        if self.held_persist.is_none() {
            return true;
        }
        let r = &self.raw.raft;
        !r.msgs.is_empty()
            || !r.read_states.is_empty()
            || !r.raft_log.unstable_entries().is_empty()
            || self.raw.snap().is_some_and(|s| !s.is_empty())
    }

    /// The lease is given up (a leader transfer) or gone (the role or the
    /// membership changed): nobody may read under what was published.
    fn unpublish_lease(&self) {
        self.lease_until.store(0, Ordering::Release);
    }

    /// After a leader transfer of this term that didn't move the
    /// leadership (it ran out after an election timeout, or was replaced):
    /// the lease comes back once each target has accepted an entry
    /// appended after its transfer, in this term ([`Lease::settle_transfers`],
    /// SE1990). An empty entry is appended for it when none came since.
    /// Before, the lease stayed off for the rest of the term: every read
    /// of a unit whose transfer target was cut off when it was asked
    /// confirmed leadership with a quorum until the next election, and the
    /// simulator's leaders refused them (`sim_ddl` seed 47,994,375).
    fn settle_transfers(&mut self, now: Instant, hold: Duration) {
        if self.raw.raft.lead_transferee.is_some() {
            return;
        }
        // raft-rs gives a transfer up after an election timeout of the
        // leader's. With slow syncs its target may still be campaigning
        // then (its vote requests wait for its own sync, each vote for its
        // voter's): an entry appended now (a write, or the empty one below)
        // makes the voters' logs longer than the target's, they refuse it,
        // and the group waits an election timeout for another election
        // (SE2321). So proposals wait until the campaign could have ended:
        // `hold` after the transfer's `MsgTimeoutNow` (none on fast syncs).
        if let Some(at) = self.timeout_now_at {
            let until = at + hold;
            if now < until {
                self.transfer_hold = Some(until);
                return;
            }
            self.timeout_now_at = None;
            self.transfer_hold = None;
        }
        if !self.lease.transfers_pending() {
            return;
        }
        let Group {
            raw,
            lease,
            draining,
            id,
            ..
        } = self;
        let prs = raw.raft.prs();
        let left = lease.settle_transfers(|n| prs.get(n).map(|p| p.matched));
        let last = raw.raft.raft_log.last_index();
        match left {
            None => tracing::debug!(
                group = *id,
                term = raw.raft.term,
                "raft: a leader transfer that didn't move the leadership can no longer elect its target: the lease starts again"
            ),
            Some(fence) if fence >= last && !*draining => {
                if let Err(e) = raw.propose(Vec::new(), Vec::new()) {
                    tracing::debug!(group = *id, error = %e, "raft: no empty entry after a leader transfer");
                }
            }
            Some(_) => {}
        }
    }
}

/// A group's state machine behind a lock of its own (SE1090). The group's
/// lock comes first: whoever holds both took [`Cell::g`] before
/// [`Cell::m`]. An apply thread takes only this one while it applies, so
/// the driver, proposals and reads go on meanwhile.
struct Machine {
    sm: Box<dyn StateMachine>,
    /// The last entry applied to `sm`.
    applied: u64,
    applied_term: u64,
    /// Durable state machines: entries up to here were applied before the
    /// restart.
    skip_until: u64,
    /// The replica left and its state was dropped: nothing is applied any
    /// more.
    gone: bool,
}

/// Committed entries handed to a group's apply thread, not yet published
/// as applied (SE1090). A leaf lock: nothing else is taken under it.
#[derive(Default)]
struct ApplyQueue {
    entries: VecDeque<Entry>,
    /// Payload bytes queued or being applied.
    bytes: u64,
    /// The apply thread is applying a batch it took (up to `running_to`).
    running: bool,
    running_to: u64,
    /// The cell is in its apply thread's channel, or being worked on.
    scheduled: bool,
    /// Callers that need the machine for a moment (a snapshot build fixing
    /// its point): the apply thread starts no batch meanwhile.
    hold: u32,
    /// The replica is gone: nothing more is applied.
    closed: bool,
}

impl ApplyQueue {
    fn idle(&self) -> bool {
        self.entries.is_empty() && !self.running
    }
}

struct Cell {
    id: GroupId,
    g: Mutex<Group>,
    m: Mutex<Machine>,
    aq: Mutex<ApplyQueue>,
    progress: Arc<Progress>,
    /// Until when this replica may answer reads as the group's leader
    /// without asking anyone ([`Node::leader_barrier`]), as nanoseconds on
    /// the node's clock after the node started; 0: not known to. Written
    /// under `g`: set when the lease is found to hold with an entry of the
    /// leader's own term applied, cleared when the lease is given up.
    /// Readers check it without taking `g`.
    lease_until: Arc<AtomicU64>,
    /// The term this replica leads the group in; 0: it doesn't lead.
    /// Written by the driver as the role changes; read on delivery.
    lead_term: AtomicU64,
    /// The newest term of a message delivered for the group that the
    /// driver hasn't stepped yet, when above `lead_term` (0: none): the
    /// lease isn't used meanwhile (SE1823).
    inbound_term: AtomicU64,
    /// Held by a restore thread for its whole import
    /// ([`Node::start_restore`]): a departed replica's state is dropped
    /// only after it ([`Node::drop_state_when_durable`]), so a restore that
    /// was still running when the replica left can't write the unit back
    /// after its state went.
    restore_gate: Mutex<()>,
    /// The bytes written so far of the snapshot file being built for this
    /// group (0: none being built). While a build runs, the log above its
    /// point is kept up to at least this much ([`Node::snapshot_pin`]).
    building_bytes: Arc<AtomicU64>,
}

#[derive(Debug, Default)]
struct Peer {
    last_heard: Option<Instant>,
    /// The driver's tick count ([`Inner::ticks`]) when its last frame was
    /// stepped.
    heard_tick: u64,
    alive: bool,
    next_seq: u64,
    epoch_seen: u64,
    /// Per epoch of the peer (its last few starts, newest first): the
    /// newest seq of its frames stepped here (SE1991).
    newest_seq: Vec<(u64, u64)>,
    /// Seqs of the peer's frames processed this turn.
    acks: Vec<u64>,
    last_sent: Option<Instant>,
    /// This node's last [`SENT_RING`] frames to the peer: (seq, sent at),
    /// seqs consecutive (SE2103).
    sent_at: VecDeque<(u64, Instant)>,
    /// The newest seq of the peer's frames (its epoch `epoch_seen`) this
    /// node processed in an earlier turn. A frame that carries no Raft
    /// response and no ack of this turn acknowledges it, so a peer that
    /// only hears heartbeats or pings from here still learns which of its
    /// frames this node had processed (SE2103's anchor).
    processed: Option<u64>,
    /// When this node last repeated to the peer the quiesce notices of the
    /// groups it leads quiesced with the peer as a learner (SE2103).
    repeated_at: Option<Instant>,
}

/// How many of its last frames to a peer a node remembers the send time of.
const SENT_RING: usize = 64;

impl Peer {
    /// The send time of this node's frame `seq` to the peer, if remembered.
    fn sent_time(&self, seq: u64) -> Option<Instant> {
        let (first, _) = *self.sent_at.front()?;
        let i = usize::try_from(seq.checked_sub(first)?).ok()?;
        self.sent_at
            .get(i)
            .filter(|(s, _)| *s == seq)
            .map(|(_, t)| *t)
    }
}

#[derive(Default)]
struct Inbox {
    /// Frames delivered, decoded on delivery ([`Node::deliver`]).
    frames: Vec<Frame>,
    /// Their encoded bytes.
    frame_bytes: u64,
    dirty: BTreeSet<GroupId>,
    writes: Vec<GroupWrite>,
    created: Vec<Slot<Result<(), RaftError>>>,
    /// Snapshots restored off the driver, whose messages wait to be stepped.
    restored: Vec<Restored>,
}

/// A snapshot a restore thread finished ([`Node::start_restore`]).
struct Restored {
    cell: Arc<Cell>,
    msg: Message,
    id: u64,
    index: u64,
    outcome: Result<(), RaftError>,
}

/// One log write handed to the log writer thread.
struct LogJob {
    seq: u64,
    batch: WriteBatch,
    sync: bool,
}

/// A log write the writer thread hasn't finished, and what waits on it:
/// the readies to mark persisted, the messages that may leave only once
/// it is durable, and groups whose creation it makes durable.
struct InFlight {
    seq: u64,
    done: Vec<Collected>,
    out: BTreeMap<NodeId, Vec<Item>>,
    created: Vec<Slot<Result<(), RaftError>>>,
}

#[derive(Default)]
struct WriterState {
    /// The last job written (and synced, if any job in its group asked).
    persisted: u64,
    failed: Option<RaftError>,
}

/// A write group of the pipelined log writer on its way to persisted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SyncWait {
    /// Written; waits for a sync that begins after now.
    Sync,
    /// A sync (by number) that began after it was written is running.
    Syncing(u64),
    /// Durable, or it needed no sync.
    Done,
}

/// The pipelined log writer's write groups, in write order, and its syncs.
#[derive(Default)]
struct SyncQueue {
    /// (the group's last job, its state), oldest first.
    groups: VecDeque<(u64, SyncWait)>,
    /// Syncs begun.
    begun: u64,
    /// No more groups come: the sync workers finish what waits and exit.
    stop: bool,
    /// A sync failed: nothing more is synced.
    failed: bool,
}

/// Log writes on a thread of their own ([`RaftConfig::log_writer_thread`]):
/// the loop hands each pass's batch over and goes on stepping groups while
/// the write and sync run; jobs queued meanwhile go out together, with one
/// sync. With a store that overlaps syncs ([`LogStore::sync_pipeline`]) the
/// thread only writes, and sync workers beside it sync what was written.
#[derive(Default)]
struct Writer {
    tx: Mutex<Option<std::sync::mpsc::Sender<LogJob>>>,
    /// Joined by the driver thread when it stops, so nothing is written
    /// after it returned.
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// The last job handed over.
    next: AtomicU64,
    state: Mutex<WriterState>,
    cv: Condvar,
    in_flight: Mutex<VecDeque<InFlight>>,
}

struct Inner {
    /// The memory governor's limit for every group's in-memory log tail
    /// together (`raft_tail`); `u64::MAX`: none.
    tail_budget: AtomicU64,
    /// The node's log tails as the governor's member (it holds it weakly).
    tail_member: Mutex<Option<Arc<dyn sprig_common::memgov::Member>>>,
    id: NodeId,
    cfg: RaftConfig,
    store: Arc<dyn LogStore>,
    transport: Arc<dyn Transport>,
    clock: Arc<dyn Clock>,
    machines: Arc<dyn StateMachineFactory>,
    observer: Arc<dyn Observer>,
    logger: slog::Logger,
    /// When a slow log sync was last logged ([`Node::note_slow_sync`]).
    slow_sync_logged: Mutex<Option<Instant>>,
    /// Recent log sync times, for the election stretch (SE2321).
    sync_times: Mutex<stretch::SyncTimes>,
    /// When the stretch was last logged.
    stretch_logged: Mutex<Option<Instant>>,
    /// Tests: the stretch off (the code before SE2321, for comparisons).
    #[cfg(test)]
    stretch_off: AtomicBool,
    epoch: u64,
    started: Instant,
    groups: RwLock<BTreeMap<GroupId, Arc<Cell>>>,
    tombstones: Mutex<BTreeMap<GroupId, u64>>,
    active: Mutex<BTreeSet<GroupId>>,
    inbox: Mutex<Inbox>,
    wake: tokio::sync::Notify,
    closed: AtomicBool,
    rng: Mutex<u64>,
    next_ctx: AtomicU64,
    /// The latest `ReadIndex` round trip per leader, for a group with
    /// none of its own yet ([`Node::read_rtt`]).
    read_rtts: Mutex<BTreeMap<NodeId, Duration>>,
    peers: Mutex<BTreeMap<NodeId, Peer>>,
    counters: Counters,
    writer: Writer,
    /// Snapshot files and transfers ([`crate::snapfile`]).
    snaps: crate::snapfile::Snaps,
    /// [`RaftConfig::snapshot_bytes_per_second`], as changed since.
    snapshot_rate: AtomicU64,
    /// Peers whose snapshots have a pace of their own, and that pace
    /// ([`Node::set_snapshot_peer_rate`], SE2102).
    snapshot_peer_rate: RwLock<Option<PeerRate>>,
    /// Log bytes a group may read back to send in one turn (SE1532).
    send_reads: Arc<crate::storage::SendReads>,
    /// The log's syncs as snapshot builds see them (SE1522).
    log_syncs: Arc<crate::snapfile::LogSyncs>,
    next_snapshot: AtomicU64,
    /// Tests: each snapshot restore from a file waits this long first (ms).
    restore_delay_ms: AtomicU64,
    /// Tests: each snapshot built off the driver waits this long before it
    /// is offered (ms).
    offer_delay_ms: AtomicU64,
    /// Ticks the driver has counted since the node opened (at most
    /// [`RaftConfig::max_turn_ticks`] a turn).
    ticks: AtomicU64,
    /// Tests: the driver's next turn holds its thread this long at its end
    /// (ms), as a long apply or a starved host would.
    turn_stall_ms: AtomicU64,
    /// The runtime [`Node::spawn`] was called from (the process's own): a
    /// turn runs with it entered, so a task that a state machine or an
    /// observer spawns from the driver (`tokio::spawn`) runs there, not on
    /// the driver's thread.
    host: Mutex<Option<tokio::runtime::Handle>>,
    /// [`RaftConfig::whole_snapshot_peers`], as changed since.
    whole_peers: Mutex<BTreeSet<NodeId>>,
    /// With [`RaftConfig::snapshot_files_on_driver`]: snapshot builds asked
    /// for this turn, run at its end.
    #[allow(clippy::type_complexity)]
    driver_builds: Mutex<Vec<(GroupId, Arc<Cell>, Arc<dyn SnapshotExporter>, u64)>>,
    /// Groups whose departed replica's state is being dropped here
    /// ([`Node::drop_state_when_durable`]): no new replica of them starts
    /// until that is done. Taken before `groups`, never after.
    dropping: Mutex<BTreeSet<GroupId>>,
    /// Held through a [`Node::create_group`], from its check that the group
    /// isn't here to its starting record's queueing: two callers that
    /// start the same new unit at once (a split's birth listener and the
    /// first sessions routed to the unit) both passed the check, both
    /// restored the empty state and queued a starting record, and the
    /// second record's clean start wiped on disk what the first replica
    /// had written (SE2200). Taken before `groups`, never after.
    creating: Mutex<()>,
    /// Where the driver's turns spend their time ([`crate::turnwatch`]).
    watch: crate::turnwatch::TurnWatch,
    /// Until when the running turn may apply entries ([`APPLY_BUDGET`]).
    apply_deadline: Mutex<Instant>,
    /// Apply threads are running ([`RaftConfig::apply_off_driver`], started
    /// by [`Node::spawn`]): committed entries go to them.
    apply_off: AtomicBool,
    /// Each apply thread's channel (emptied when the node closes).
    appliers: Mutex<Vec<std::sync::mpsc::Sender<Arc<Cell>>>>,
    applier_threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    /// An apply thread's state machine failed: the driver stops the node.
    apply_failed: Mutex<Option<RaftError>>,
    /// Payload bytes handed to the apply threads and not yet applied, over
    /// every group ([`RaftConfig::apply_queue_bytes`] bounds it).
    queued: AtomicU64,
    /// Groups holding back their persisted mark until `queued` is back
    /// under the bound (SE1092).
    held: Mutex<BTreeSet<GroupId>>,
    /// [`RaftConfig::lease_reads`], as changed since.
    lease_reads: AtomicBool,
    /// Bumped whenever published leases must go (a stopped clock found,
    /// lease reads turned off): a lease published while it changed is
    /// taken back ([`Node::publish_lease`]).
    lease_epoch: AtomicU64,
    /// When this node last found its clock had stood still, on the scale
    /// of [`Cell::lease_until`] (0: never): a lease must start after it
    /// (its followers accepted frames sent after it).
    lease_fence: AtomicU64,
    /// Peers' frame stamps, for a stopped clock ([`crate::clockwatch`]).
    peer_clocks: crate::clockwatch::PeerClocks,
    /// Second clocks, for a stopped clock ([`crate::clockwatch`]).
    stop_watch: crate::clockwatch::StopWatch,
    /// When each kind of evidence last counted a stop ([`Node::fence`]).
    stops_counted: [AtomicU64; 5],
    /// `replication.lease_ms_uncounted` (ns; 0: off): the longest a leader
    /// with no counting second clock uses its lease ([`Node::usable_lease`]).
    uncounted_lease_ns: AtomicU64,
    /// Asks to close groups' timestamps, by the leader they go to
    /// ([`Node::want_closed`]): sent at the end of the driver's next turn,
    /// one frame per leader.
    close_wants: Mutex<BTreeMap<NodeId, BTreeMap<GroupId, u64>>>,
    /// The DC write fence (SE2104), once set ([`Node::set_write_fence`]):
    /// while its permit lapsed, the node proposes nothing and answers no
    /// lease read for the units it fences.
    write_fence: std::sync::OnceLock<Arc<sprig_common::dcfence::WriteFence>>,
}

/// A node hosting Raft groups. Clones share the node.
#[derive(Clone)]
pub struct Node {
    inner: Arc<Inner>,
}

/// A node's in-memory log tails as a member of the memory governor: it
/// reports what they hold; its limit is shared out among the groups.
struct TailMember(std::sync::Weak<Inner>);

impl sprig_common::memgov::Member for TailMember {
    fn stats(&self) -> sprig_common::memgov::Stats {
        let used = self
            .0
            .upgrade()
            .map_or(0, |inner| Node { inner }.log_mem_bytes() as u64);
        let (misses, miss_bytes) = crate::storage::read_backs();
        sprig_common::memgov::Stats {
            used,
            hits: 0,
            misses,
            miss_bytes,
        }
    }

    fn set_limit(&self, bytes: u64) {
        if let Some(inner) = self.0.upgrade() {
            // The governor's floor for the tails is 0: keep at least 1 MiB
            // a group, or every append would be read back at once.
            inner
                .tail_budget
                .store(bytes.max(1 << 20), Ordering::Relaxed);
        }
    }
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

/// What step 2 of a turn keeps for step 4.
struct Collected {
    cell: Arc<Cell>,
    number: u64,
    committed: Vec<Entry>,
    snapshot_index: Option<u64>,
    /// The group was removed from this node while applying.
    removed: bool,
    /// No ready: only entries an earlier turn deferred ([`Group::deferred`]).
    deferred_only: bool,
}

/// The payload bytes of `entries`.
fn payload_bytes(entries: &[Entry]) -> u64 {
    entries.iter().map(|e| e.data.len() as u64).sum()
}

fn is_conf(e: &Entry) -> bool {
    matches!(
        e.get_entry_type(),
        EntryType::EntryConfChange | EntryType::EntryConfChangeV2
    )
}

/// Log bytes one group reads back from the log store to send to its
/// followers in one driver turn (SE1532). A follower far behind gets the
/// rest over the next turns. Measured on 120 MB/s volumes, a move's
/// catch-up after its restore: 4 MiB still held writers up 68-103 ms, 1 MiB
/// left no gap over 45 ms, and the catch-up was no slower.
const SEND_READ_BYTES_PER_TURN: u64 = 1 << 20;

/// Snapshot chunks the driver sends per turn with
/// [`RaftConfig::snapshot_files_on_driver`] (the simulator).
const DRIVER_CHUNKS_PER_TURN: usize = 4;

/// Snapshots built off the driver at once, at most, per node.
const MAX_SNAPSHOT_BUILDS: usize = 2;

/// The most entries a replica may lag its leader by and still be handed the
/// leadership it asks for ([`Node::request_leadership`]): beyond it, or when
/// it isn't replicated to in step, the request is declined (SE826). A
/// transfer refuses every proposal until it ends, and a replica this far
/// behind (or needing a snapshot) can't take over within an election timeout.
const TRANSFER_MAX_LAG: u64 = 1024;

/// Entries proposed with a relaxed durability class carry this context
/// byte; every other entry is synced before it is acknowledged.
const RELAXED: u8 = b'r';

pub(crate) fn needs_sync(e: &Entry) -> bool {
    e.context.first() != Some(&RELAXED)
}

fn in_conf(cs: &ConfState, id: NodeId) -> bool {
    cs.voters
        .iter()
        .chain(&cs.voters_outgoing)
        .chain(&cs.learners)
        .chain(&cs.learners_next)
        .any(|v| *v == id)
}

fn conf_ids(cs: &ConfState) -> impl Iterator<Item = NodeId> + '_ {
    cs.voters
        .iter()
        .chain(&cs.voters_outgoing)
        .chain(&cs.learners)
        .chain(&cs.learners_next)
        .copied()
}

fn known(id: u64) -> Option<NodeId> {
    (id != raft::INVALID_ID).then_some(id)
}

/// Notes that a frame of `epoch` (the sender's start) with `seq` was
/// stepped, in `newest` (per epoch, newest first, the last 4 kept):
/// whether a later frame of that epoch was stepped before it.
fn note_seq(newest: &mut Vec<(u64, u64)>, epoch: u64, seq: u64) -> bool {
    if let Some(i) = newest.iter().position(|(e, _)| *e == epoch) {
        let (_, n) = newest.remove(i);
        newest.insert(0, (epoch, n.max(seq)));
        seq < n
    } else {
        newest.insert(0, (epoch, seq));
        newest.truncate(4);
        false
    }
}

/// The lag mark a message of a group's leader brings (SE2103): its term and
/// the index every write the leader acknowledged before sending it sits at
/// or below (the leader's applied index, or an append's commit index).
fn lag_target(m: &Message, sender_applied: u64) -> Option<(u64, u64)> {
    match m.get_msg_type() {
        MessageType::MsgAppend => Some((m.term, sender_applied.max(m.commit))),
        MessageType::MsgHeartbeat | MessageType::MsgSnapshot => Some((m.term, sender_applied)),
        _ => None,
    }
}

/// Notes `target` on a replica that follows `from` as its leader in
/// `term`, once the message was stepped: the leader built it after
/// processing this node's frame sent `at` (`None`: no such frame known,
/// no proof). The leader speaking means its next quiesce notice is a new
/// one.
fn note_lead_mark(g: &mut Group, from: NodeId, term: u64, target: u64, at: Option<Instant>) {
    let r = &g.raw.raft;
    if r.state == StateRole::Leader || r.leader_id != from || r.term != term {
        return;
    }
    g.marks.spoke();
    let Some(at) = at else { return };
    let applied = g.applied;
    g.marks.note(target, at, applied);
}

/// Whether `items` hold a Raft response (the frames whose acks feed a
/// leader's lease, [`crate::lease`]).
fn carries_response(items: &[Item]) -> bool {
    items.iter().any(|it| {
        matches!(it, Item::Raft(_, _, m) if matches!(
            m.get_msg_type(),
            MessageType::MsgHeartbeatResponse | MessageType::MsgAppendResponse
        ))
    })
}

fn leader_msg(t: MessageType) -> bool {
    matches!(
        t,
        MessageType::MsgAppend | MessageType::MsgHeartbeat | MessageType::MsgSnapshot
    )
}

impl Node {
    /// Opens the node: recovers every group from the log store. Call
    /// [`Node::run`] (or [`Node::spawn`]) to drive it.
    ///
    /// # Errors
    /// The log store could not be read, or a group could not be rebuilt.
    #[allow(clippy::too_many_lines)] // the node's state, then recovery, in order
    pub fn open(opts: NodeOptions) -> Result<Node, RaftError> {
        let now = opts.clock.now();
        let mut seed = opts.seed ^ opts.id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        if seed == 0 {
            seed = 0x2545_f491_4f6c_dd1d;
        }
        let rate = opts.config.snapshot_bytes_per_second;
        let snaps = if opts.config.snapshot_off_driver {
            crate::snapfile::Snaps::open(opts.config.snapshot_dir.clone().unwrap_or_else(|| {
                // One folder per node in this process (tests run many nodes
                // with the same ids side by side).
                static NEXT: AtomicU64 = AtomicU64::new(0);
                std::env::temp_dir().join(format!(
                    "sprig-raft-snaps-{}-{}-{}",
                    std::process::id(),
                    opts.id,
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ))
            }))
            .with_keyring(opts.config.snapshot_keyring.clone())
        } else {
            crate::snapfile::Snaps::default()
        };
        let whole: BTreeSet<NodeId> = opts.config.whole_snapshot_peers.iter().copied().collect();
        let lease_reads = opts.config.lease_reads;
        let uncounted = opts
            .config
            .lease_uncounted
            .map_or(0, crate::clockwatch::nanos);
        let inner = Arc::new(Inner {
            id: opts.id,
            logger: crate::logger::logger(opts.id),
            slow_sync_logged: Mutex::new(None),
            sync_times: Mutex::new(stretch::SyncTimes::default()),
            stretch_logged: Mutex::new(None),
            #[cfg(test)]
            stretch_off: AtomicBool::new(false),
            cfg: opts.config,
            store: opts.store,
            transport: opts.transport,
            clock: opts.clock,
            machines: opts.machines,
            observer: opts.observer.unwrap_or_else(|| Arc::new(NoObserver)),
            epoch: splitmix(seed) | 1,
            started: now,
            groups: RwLock::new(BTreeMap::new()),
            tombstones: Mutex::new(BTreeMap::new()),
            active: Mutex::new(BTreeSet::new()),
            inbox: Mutex::new(Inbox::default()),
            wake: tokio::sync::Notify::new(),
            closed: AtomicBool::new(false),
            rng: Mutex::new(splitmix(seed ^ 0x5eed)),
            next_ctx: AtomicU64::new(1),
            read_rtts: Mutex::new(BTreeMap::new()),
            peers: Mutex::new(BTreeMap::new()),
            counters: Counters::default(),
            writer: Writer::default(),
            snaps,
            snapshot_rate: AtomicU64::new(rate),
            snapshot_peer_rate: RwLock::new(None),
            send_reads: Arc::new(crate::storage::SendReads::new(SEND_READ_BYTES_PER_TURN)),
            log_syncs: Arc::default(),
            next_snapshot: AtomicU64::new(1),
            restore_delay_ms: AtomicU64::new(0),
            offer_delay_ms: AtomicU64::new(0),
            ticks: AtomicU64::new(0),
            turn_stall_ms: AtomicU64::new(0),
            host: Mutex::new(None),
            whole_peers: Mutex::new(whole),
            driver_builds: Mutex::new(Vec::new()),
            dropping: Mutex::new(BTreeSet::new()),
            creating: Mutex::new(()),
            watch: crate::turnwatch::TurnWatch::new(),
            apply_deadline: Mutex::new(now),
            tail_budget: AtomicU64::new(u64::MAX),
            tail_member: Mutex::new(None),
            apply_off: AtomicBool::new(false),
            appliers: Mutex::new(Vec::new()),
            applier_threads: Mutex::new(Vec::new()),
            apply_failed: Mutex::new(None),
            queued: AtomicU64::new(0),
            held: Mutex::new(BTreeSet::new()),
            lease_reads: AtomicBool::new(lease_reads),
            lease_epoch: AtomicU64::new(0),
            write_fence: std::sync::OnceLock::new(),
            lease_fence: AtomicU64::new(0),
            peer_clocks: crate::clockwatch::PeerClocks::default(),
            stop_watch: crate::clockwatch::StopWatch::default(),
            stops_counted: Default::default(),
            uncounted_lease_ns: AtomicU64::new(uncounted),
            close_wants: Mutex::default(),
        });
        let node = Node { inner };
        node.join_governor();
        // Each group's state machine is created while the log is read, so
        // a durable one's group holds in memory only what its store lacks:
        // the log below the store's applied index (and the observers' cap)
        // is trimmed at open, as the next checkpoint would.
        let store = Arc::clone(&node.inner.store);
        let mut prepared: BTreeMap<GroupId, Prepared> = BTreeMap::new();
        let mut trims: Vec<GroupWrite> = Vec::new();
        let mut prepare = |rg: &RecoveredGroup| -> Result<u64, RaftError> {
            let p = node.prepare_group(rg)?;
            let from = p.trim.as_ref().map_or(0, |t| t.get_metadata().index + 1);
            prepared.insert(rg.group, p);
            Ok(from)
        };
        // Groups that read written entries back (SE890) hold only their
        // newest ones from the start too: the rest of what the store must
        // apply again is read back a ready at a time (SE1113).
        let recovered = if node.inner.cfg.memory_tail_bytes > 0 && store.reads_ranges() {
            store.recover_lean(&mut prepare, node.tail_bytes())?
        } else {
            store.recover_from(&mut prepare)?
        };
        for rg in recovered {
            if let Some(t) = rg.tombstone {
                lock(&node.inner.tombstones).insert(rg.group, t);
                continue;
            }
            let Some(p) = prepared.remove(&rg.group) else {
                return Err(RaftError::Storage(format!(
                    "group {}: recovered without being prepared",
                    rg.group
                )));
            };
            let snapshot = p.trim.as_ref().unwrap_or(&rg.snapshot);
            let meta = snapshot.get_metadata().clone();
            let storage =
                GroupStorage::recovered_from(rg.hard_state, snapshot, &rg.skipped, rg.entries)
                    .map_err(|e| RaftError::Storage(format!("group {}: {e}", rg.group)))?;
            node.insert_group(
                rg.group,
                storage,
                p.sm,
                p.skip_until,
                meta.index,
                meta.term,
                meta.get_conf_state().clone(),
                None,
            )?;
            if let Some(snap) = p.trim {
                trims.push(GroupWrite {
                    group: rg.group,
                    snapshot: Some(SnapshotWrite::Checkpoint(snap)),
                    ..GroupWrite::default()
                });
            }
        }
        node.write_open_trims(trims)?;
        // Recovered groups may have committed entries to apply again.
        let ids: Vec<GroupId> = node.read_groups().keys().copied().collect();
        lock(&node.inner.inbox).dirty.extend(ids);
        Ok(node)
    }

    /// The trims at open, written (synced) before the node is handed out,
    /// not in the driver's first turn: an apply observer that registers
    /// after open (the change log, apply-time indexes) checks the log's
    /// first index and then reads from it, and a trim landing between the
    /// two left it missing entries it was told were there ("the log of
    /// unit ... no longer holds entry 1", SE935). Only entries the store
    /// already holds and every observer's floor covers are trimmed
    /// (`prepare_group`), so nothing is lost here.
    fn write_open_trims(&self, trims: Vec<GroupWrite>) -> Result<(), RaftError> {
        if trims.is_empty() {
            return Ok(());
        }
        self.inner.store.write(&WriteBatch { groups: trims }, true)
    }

    /// At open, for one recovered group: its state machine, the index up
    /// to which its entries were applied before the restart, and for a
    /// durable state machine whose store holds more than the log's
    /// snapshot point, the checkpoint record the log is trimmed to.
    fn prepare_group(&self, rg: &RecoveredGroup) -> Result<Prepared, RaftError> {
        let mut sm = self.inner.machines.create(rg.group);
        let meta = rg.snapshot.get_metadata();
        if !sm.durable() {
            if meta.index > 0 {
                sm.restore(meta.index, &rg.snapshot.data)?;
            }
            return Ok(Prepared {
                sm,
                skip_until: 0,
                trim: None,
            });
        }
        let applied = sm.applied_index();
        // A snapshot installed just before a crash: its record is
        // durable, but the state machine may not have made the
        // restore durable. The record still holds the data (a
        // checkpoint's record has none, and comes only after the
        // state machine made everything up to it durable). A
        // snapshot restored from a file was made durable before its
        // record was written; the store's index can be below the
        // snapshot's only by entries without data.
        let skip_until =
            if applied < meta.index && crate::snapfile::parse_token(&rg.snapshot.data).is_some() {
                meta.index
            } else if applied < meta.index
                && !rg.snapshot.data.is_empty()
                && (meta.index, meta.term) != (INIT_INDEX, INIT_TERM)
            {
                // (The group's creation record holds the empty state
                // the group started from: a store that lost its
                // unflushed applies since replays them from the log,
                // and restoring that record would only hand the
                // state's other parts, the stream log's, an empty
                // unit in place of what they kept.)
                sm.restore(meta.index, &rg.snapshot.data)?;
                meta.index
            } else {
                applied
            };
        // The store holds everything up to `skip_until`; raft-rs may not
        // start above its commit index, nor the trim pass an observer's
        // floor.
        let mut point = skip_until.min(rg.hard_state.commit);
        if let Some(c) = self
            .inner
            .cfg
            .recovery_cap
            .as_ref()
            .and_then(|c| c.of(rg.group))
        {
            point = point.min(c);
        }
        let trim = if point > meta.index {
            self.trim_record(rg, point)?
        } else {
            None
        };
        Ok(Prepared {
            sm,
            skip_until,
            trim,
        })
    }

    /// The checkpoint record of `rg`'s log at `point` (above its snapshot
    /// point): the entry's term and the membership after the changes up to
    /// it, read a bounded batch at a time. `None` when the log doesn't hold
    /// the entry, or the membership there no longer has this node (its
    /// removal is replayed instead).
    fn trim_record(&self, rg: &RecoveredGroup, point: u64) -> Result<Option<Snapshot>, RaftError> {
        let meta = rg.snapshot.get_metadata();
        // The last `retain_log_bytes` up to `point` stay: a replica that
        // stopped a little behind this one catches up from them if this
        // one leads next. `base` is the entry just below them.
        let mut window: VecDeque<(u64, u64, usize)> = VecDeque::new();
        let retain = usize::try_from(self.inner.cfg.retain_log_bytes).unwrap_or(usize::MAX);
        let mut held = 0usize;
        let mut base: Option<(u64, u64)> = None;
        let mut changes: Vec<Entry> = Vec::new();
        let mut visit = |e: &Entry| -> Result<(), RaftError> {
            if e.index > point {
                return Ok(());
            }
            window.push_back((e.index, e.term, e.data.len()));
            held += e.data.len();
            while held > retain && window.len() > 1 {
                if let Some((i, t, len)) = window.pop_front() {
                    held -= len;
                    base = Some((i, t));
                }
            }
            if is_conf(e) {
                changes.push(e.clone());
            }
            Ok(())
        };
        if rg.entries.is_empty() {
            self.inner
                .store
                .scan(rg.group, meta.index + 1, point + 1, &mut visit)?;
        } else {
            for e in rg
                .entries
                .iter()
                .filter(|e| e.index > meta.index && e.index <= point)
            {
                visit(e)?;
            }
        }
        // The whole log up to `point` fits in the tail: nothing to trim.
        let Some((point, term)) = base else {
            return Ok(None);
        };
        changes.retain(|e| e.index <= point);
        let cs = self.conf_after(meta.get_conf_state(), &changes)?;
        if !cs.voters.is_empty() && !in_conf(&cs, self.inner.id) {
            return Ok(None);
        }
        let mut snap = Snapshot::default();
        let mut m = SnapshotMetadata::default();
        m.index = point;
        m.term = term;
        m.set_conf_state(cs);
        snap.set_metadata(m);
        Ok(Some(snap))
    }

    /// The membership `start` becomes after the changes `changes` (as the
    /// apply step would apply them: one that fails leaves it as it was).
    fn conf_after(&self, start: &ConfState, changes: &[Entry]) -> Result<ConfState, RaftError> {
        if changes.is_empty() {
            return Ok(start.clone());
        }
        let store = raft::storage::MemStorage::new_with_conf_state(start.clone());
        let cfg = raft::Config {
            id: self.inner.id,
            ..raft::Config::default()
        };
        let mut raw = RawNode::new(&cfg, store, &self.inner.logger)?;
        let mut cs = start.clone();
        for e in changes {
            let next = if e.get_entry_type() == EntryType::EntryConfChange {
                ConfChange::parse_from_bytes(&e.data)
                    .map_err(|x| RaftError::Raft(x.to_string()))
                    .and_then(|cc| raw.apply_conf_change(&cc).map_err(RaftError::from))
            } else {
                ConfChangeV2::parse_from_bytes(&e.data)
                    .map_err(|x| RaftError::Raft(x.to_string()))
                    .and_then(|cc| raw.apply_conf_change(&cc).map_err(RaftError::from))
            };
            if let Ok(n) = next {
                cs = n;
            }
        }
        Ok(cs)
    }

    fn read_groups(&self) -> std::sync::RwLockReadGuard<'_, BTreeMap<GroupId, Arc<Cell>>> {
        self.inner
            .groups
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn write_groups(&self) -> std::sync::RwLockWriteGuard<'_, BTreeMap<GroupId, Arc<Cell>>> {
        self.inner
            .groups
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn raft_config(&self, applied: u64) -> raft::Config {
        let c = &self.inner.cfg;
        raft::Config {
            id: self.inner.id,
            election_tick: c.election_ticks,
            heartbeat_tick: c.heartbeat_ticks,
            applied,
            max_size_per_msg: c.max_size_per_msg,
            max_inflight_msgs: c.max_inflight_msgs,
            max_committed_size_per_ready: c.max_apply_bytes.max(1),
            check_quorum: true,
            pre_vote: true,
            read_only_option: ReadOnlyOption::Safe,
            ..raft::Config::default()
        }
    }

    fn rand(&self) -> u64 {
        let mut r = lock(&self.inner.rng);
        *r = splitmix(*r);
        *r
    }

    /// raft-rs draws election timeouts from the thread's random generator;
    /// the driver redraws them from its seeded one so simulations replay.
    fn reseed_timeout(&self, raw: &mut RawNode<GroupStorage>) {
        let min = self.inner.cfg.election_ticks.max(1);
        let extra = usize::try_from(self.rand() % min as u64).unwrap_or(0);
        raw.raft.set_randomized_election_timeout(min + extra);
    }

    /// Adds the group's replica. `None` when the node already holds one:
    /// it is never replaced (SE2200). `start` (a new group's starting
    /// record, and the slot set once it is durable) travels with the
    /// replica: the driver's first collect of the group writes the record
    /// ahead of the group's first ready, whichever turn that is. Queued in
    /// the inbox instead, a turn that had already taken its inbox could
    /// reach the new replica (its ticks, a request for its leadership that
    /// made it campaign) and write its first entry; the starting record
    /// written by the next turn wiped that entry on disk, and the log
    /// reopened with a hole after its snapshot point.
    #[allow(clippy::too_many_arguments)]
    fn insert_group(
        &self,
        id: GroupId,
        storage: GroupStorage,
        sm: Box<dyn StateMachine>,
        skip_until: u64,
        applied: u64,
        applied_term: u64,
        applied_conf: ConfState,
        start: Option<(GroupWrite, Slot<Result<(), RaftError>>)>,
    ) -> Result<Option<Arc<Cell>>, RaftError> {
        let mut storage = storage;
        // SE890: written entries past a short tail are read back from the
        // log store instead of held.
        if self.inner.cfg.memory_tail_bytes > 0 && self.inner.store.reads_ranges() {
            storage.read_from(Arc::clone(&self.inner.store), id, self.tail_bytes());
            storage.pace_sends(Arc::clone(&self.inner.send_reads));
        }
        let mut raw = RawNode::new(
            &self.raft_config(applied),
            storage,
            &crate::logger::for_group(&self.inner.logger, id),
        )?;
        self.reseed_timeout(&mut raw);
        let role = (raw.raft.term, raw.raft.state);
        self.note_peers(&applied_conf);
        let lease_until = Arc::new(AtomicU64::new(0));
        let (durable, exporter, importer) = (sm.durable(), sm.exporter(), sm.importer());
        let cell = Arc::new(Cell {
            id,
            lease_until: Arc::clone(&lease_until),
            lead_term: AtomicU64::new(0),
            inbound_term: AtomicU64::new(0),
            m: Mutex::new(Machine {
                sm,
                applied,
                applied_term,
                skip_until,
                gone: false,
            }),
            aq: Mutex::new(ApplyQueue::default()),
            g: Mutex::new(Group {
                id,
                raw,
                durable,
                exporter,
                importer,
                applied,
                applied_term,
                queued_to: applied,
                barrier_wait: false,
                held_persist: None,
                gone: false,
                applied_conf,
                conf_index: applied,
                pending: VecDeque::new(),
                reads: BTreeMap::new(),
                read_rtt: None,
                waiting: Vec::new(),
                lease: Lease::default(),
                lease_until,
                quiesced: false,
                idle: 0,
                role,
                snap_wait: BTreeMap::new(),
                restoring: None,
                prerestored: None,
                building_at: None,
                snap_bytes: 0,
                deferred: Vec::new(),
                draining: false,
                removed_at: 0,
                timer_turn: 0,
                tick_carry: 0,
                tick_seen: 0,
                timeout_now_at: None,
                transfer_hold: None,
                start: None,
                marks: crate::lag::LeadMarks::default(),
            }),
            progress: Arc::new(Progress::default()),
            restore_gate: Mutex::new(()),
            building_bytes: Arc::new(AtomicU64::new(0)),
        });
        cell.progress.set(applied, applied);
        let (start, created) = start.unzip();
        lock(&cell.g).start = start;
        {
            // A replica of this group that left is still having its state
            // dropped: a new one starts once that is done (the leader, or
            // the caller, tries again).
            let dropping = lock(&self.inner.dropping);
            if dropping.contains(&id) {
                return Err(RaftError::Busy(
                    "this node is still dropping the group's previous replica",
                ));
            }
            match self.write_groups().entry(id) {
                std::collections::btree_map::Entry::Occupied(_) => return Ok(None),
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert(Arc::clone(&cell));
                }
            }
        }
        lock(&self.inner.active).insert(id);
        if let Some(slot) = created {
            #[cfg(test)]
            restart_tests::between_insert_and_queue(id);
            let mut ib = lock(&self.inner.inbox);
            ib.created.push(slot);
            ib.dirty.insert(id);
        }
        Ok(Some(cell))
    }

    fn note_peers(&self, cs: &ConfState) {
        let mut peers = lock(&self.inner.peers);
        for id in conf_ids(cs) {
            if id != self.inner.id {
                peers.entry(id).or_insert_with(|| Peer {
                    alive: true,
                    ..Peer::default()
                });
            }
        }
    }

    fn cell(&self, group: GroupId) -> Option<Arc<Cell>> {
        self.read_groups().get(&group).cloned()
    }

    fn mark_dirty(&self, group: GroupId) {
        lock(&self.inner.inbox).dirty.insert(group);
        self.inner.wake.notify_one();
    }

    /// After a message was stepped into `g`: a replica that isn't leading
    /// and whose election timer the message restarted heard it at this
    /// turn's time, after every tick the turn counts (SE1580).
    fn note_timer_restart(&self, g: &mut Group) {
        if g.raw.raft.state != StateRole::Leader && g.raw.raft.election_elapsed == 0 {
            g.timer_turn = self.inner.counters.turns.load(Ordering::Relaxed);
        }
    }

    fn wake_group(&self, g: &mut Group) {
        if g.quiesced {
            g.quiesced = false;
            g.idle = 0;
            lock(&self.inner.active).insert(g.id);
        }
    }

    /// This node's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.inner.id
    }

    /// Whether received snapshot chunks wait for this node's receive thread
    /// past what it queues freely: a transport holds back its connection's
    /// next frame meanwhile (SE1136).
    #[must_use]
    pub fn snapshot_chunks_backlogged(&self) -> bool {
        self.inner.snaps.backlogged()
    }

    /// Hands the node a frame another node sent (transports call this).
    ///
    /// The frame is decoded here, on the transport's thread, before the
    /// driver steps it, so what it shows reaches the lock-free lease check
    /// at once (SE1822, SE1823): a stamp showing this node's clock stood
    /// still drops every lease; a message of a newer term than a group's
    /// leader here drops that group's lease until the driver steps it.
    pub fn deliver(&self, frame: Vec<u8>) {
        if self.inner.closed.load(Ordering::Acquire) {
            return;
        }
        let len = frame.len() as u64;
        // A large entry's data stays in the frame's buffer (SE1750).
        let f = match Frame::decode_shared(&bytes::Bytes::from(frame)) {
            Some(f) if f.to == self.inner.id => f,
            Some(_) => return,
            None => {
                tracing::debug!(node = self.inner.id, "raft: malformed frame dropped");
                return;
            }
        };
        if let Some(stamp) = f.stamp {
            let now = self.inner.clock.now();
            let local = self.lease_stamp(now) / 1_000;
            let bound = crate::clockwatch::nanos(self.stop_bound()) / 1_000;
            if let Some(lost) = self.inner.peer_clocks.observe(
                f.from,
                f.epoch,
                stamp,
                local,
                bound,
                self.drift_ppm(),
            ) {
                self.fence(
                    now,
                    crate::clockwatch::Cause::PeerOffset,
                    Duration::from_micros(lost),
                    Some(f.from),
                );
            }
        }
        self.note_newer_terms(&f);
        {
            let mut ib = lock(&self.inner.inbox);
            ib.frames.push(f);
            ib.frame_bytes += len;
        }
        self.inner.wake.notify_one();
    }

    /// For each group of `f` this node leads: a message of a newer term
    /// (an election, a vote request, a newer leader's append) drops the
    /// group's published lease now and keeps it from being used until the
    /// driver steps the message (SE1823). Under a working lease no newer
    /// term exists yet: one that does means this leader's clock or its
    /// followers' ran wrong, and the newer term may already have written.
    fn note_newer_terms(&self, f: &Frame) {
        let mut groups: Option<std::sync::RwLockReadGuard<'_, BTreeMap<GroupId, Arc<Cell>>>> = None;
        for it in &f.items {
            let Item::Raft(gid, _, m) = it else { continue };
            // A frame speaks for its sender only (as `on_frame` steps it).
            if m.from != f.from {
                continue;
            }
            let groups = groups.get_or_insert_with(|| self.read_groups());
            let Some(cell) = groups.get(gid) else {
                continue;
            };
            let led = cell.lead_term.load(Ordering::Acquire);
            if led == 0 || m.term <= led {
                continue;
            }
            cell.inbound_term.fetch_max(m.term, Ordering::SeqCst);
            // Counted when the lease it drops still held.
            let until = cell.lease_until.swap(0, Ordering::SeqCst);
            if until != 0 && self.lease_stamp(self.inner.clock.now()) < until {
                let cause = crate::clockwatch::Cause::HigherTerm;
                bump(&self.inner.counters.lease_drops[cause.index()], 1);
                self.inner.observer.on_lease_drop(cell.id, cause.label());
            }
        }
    }

    /// How much lost time the clock checks ignore (SE1821): a quarter of
    /// the lease margin, between 5 and 50 ms. A lease holds within its
    /// margin and the gap to the followers' election timeout, so a smaller
    /// stop does no harm; larger ones are what the checks are for.
    fn drift_ppm(&self) -> u64 {
        u64::from(self.inner.cfg.max_clock_drift_ppm)
    }

    fn stop_bound(&self) -> Duration {
        (self.inner.cfg.lease_margin / 4).clamp(Duration::from_millis(5), Duration::from_millis(50))
    }

    /// The clock stood still (a VM stopped and resumed, `lost` of true time
    /// not counted), as `evidence` shows: every lease of this node goes at
    /// once, and a lease must start after `now` (its quorum accepted frames
    /// sent after it). Reads go through `ReadIndex` until then (SE1821).
    fn fence(
        &self,
        now: Instant,
        evidence: crate::clockwatch::Cause,
        lost: Duration,
        from: Option<NodeId>,
    ) {
        let at = self.lease_stamp(now);
        // A wall clock step says nothing of how much the monotonic clock
        // lost; the other kinds measure it.
        if evidence != crate::clockwatch::Cause::Realtime {
            self.inner
                .peer_clocks
                .shift(u64::try_from(lost.as_micros()).unwrap_or(u64::MAX), from);
        }
        self.inner.lease_fence.fetch_max(at, Ordering::SeqCst);
        self.inner.lease_epoch.fetch_add(1, Ordering::SeqCst);
        for c in self.read_groups().values() {
            c.lease_until.store(0, Ordering::SeqCst);
        }
        // The DC permit goes too, until a renewal sent after now (SE2104,
        // SE1821's rule for permits).
        if let Some(f) = self.inner.write_fence.get() {
            f.clock_stopped();
        }
        // One stop may show several times (a reader and the driver, many
        // peers' frames): counted once per lease and kind of evidence.
        let lease = crate::clockwatch::nanos(self.inner.cfg.lease);
        let counted = &self.inner.stops_counted[evidence.index()];
        let before = counted.load(Ordering::Relaxed);
        if before == 0 || at.saturating_sub(before) > lease {
            counted.store(at, Ordering::Relaxed);
            bump(&self.inner.counters.lease_drops[evidence.index()], 1);
            self.inner.observer.on_lease_drop(0, evidence.label());
            tracing::warn!(
                node = self.inner.id,
                evidence = evidence.label(),
                lost_ms = u64::try_from(lost.as_millis()).unwrap_or(u64::MAX),
                "raft: this node's clock stood still (a VM stopped and resumed?): every lease dropped; reads confirm leadership with a quorum until new leases start"
            );
        }
    }

    /// Whether this node's monotonic clock is found to have stood still,
    /// by its second clocks against the driver's last turn (cheap: the
    /// cycle counter and `CLOCK_BOOTTIME`, no lock); fences if so. `src`
    /// was read before `now`: a thread held up between the two readings
    /// (a CPU quota, a preemption) only makes the monotonic clock look
    /// further ahead, never the second clocks.
    fn clock_stopped(&self, src: &sprig_common::time::StopSources, now: Instant) -> bool {
        let bound = crate::clockwatch::nanos(self.stop_bound());
        match self
            .inner
            .stop_watch
            .check(self.lease_stamp(now), src, bound, self.drift_ppm())
        {
            Some((evidence, lost)) => {
                self.fence(now, evidence, Duration::from_nanos(lost), None);
                true
            }
            None => false,
        }
    }

    /// The driver's clock check at each turn: the second clocks and the
    /// wall clock against the last turn.
    fn watch_clock(&self) {
        // The second clocks around the monotonic reading (SE1821): the
        // reading before for this turn's comparison, the one after for the
        // anchor readers compare with, both for calibration.
        let before = self.inner.clock.stop_sources();
        let now = self.inner.clock.now();
        let after = self.inner.clock.stop_sources();
        let wall = self
            .inner
            .clock
            .wall()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i128::try_from(d.as_nanos()).unwrap_or(0));
        let bound = crate::clockwatch::nanos(self.stop_bound());
        if let Some((evidence, lost)) = self.inner.stop_watch.turn(
            self.lease_stamp(now),
            &before,
            &after,
            wall,
            bound,
            self.drift_ppm(),
        ) {
            self.fence(now, evidence, Duration::from_nanos(lost), None);
        }
    }

    /// Turns lease reads on or off ([`RaftConfig::lease_reads`]). Off: every
    /// lease published so far goes, and every read confirms leadership
    /// with a quorum (`ReadIndex`).
    pub fn set_lease_reads(&self, on: bool) {
        if self.inner.lease_reads.swap(on, Ordering::SeqCst) == on || on {
            return;
        }
        self.inner.lease_epoch.fetch_add(1, Ordering::SeqCst);
        for c in self.read_groups().values() {
            c.lease_until.store(0, Ordering::SeqCst);
        }
    }

    /// Whether leaders here answer reads under their lease.
    #[must_use]
    pub fn lease_reads(&self) -> bool {
        self.inner.lease_reads.load(Ordering::Relaxed)
    }

    /// Sets [`RaftConfig::lease_uncounted`] (`replication.lease_ms_uncounted`;
    /// `None`: off) while the node runs.
    pub fn set_lease_uncounted(&self, cap: Option<Duration>) {
        self.inner
            .uncounted_lease_ns
            .store(cap.map_or(0, crate::clockwatch::nanos), Ordering::SeqCst);
    }

    /// Whether a calibrated, steady second clock that keeps counting while
    /// a VM is stopped watches this node's clock (an x86 TSC; SE1821).
    #[must_use]
    pub fn counting_clock(&self) -> bool {
        self.inner.stop_watch.counting()
    }

    /// Sets the DC write fence (SE2104; once, later calls are ignored).
    /// While it doesn't allow a unit, proposals of that unit fail with
    /// 39501 (nothing written) and its leader answers no read under its
    /// lease (reads confirm leadership with a quorum); a clock this node
    /// finds to have stood still ends the fence's permit at once.
    pub fn set_write_fence(&self, fence: Arc<sprig_common::dcfence::WriteFence>) {
        let _ = self.inner.write_fence.set(fence);
    }

    /// The DC write fence, if set.
    #[must_use]
    pub fn write_fence(&self) -> Option<&Arc<sprig_common::dcfence::WriteFence>> {
        self.inner.write_fence.get()
    }

    /// Whether the DC write fence (if set) allows `group` now.
    fn fence_allows(&self, group: GroupId) -> bool {
        self.inner.write_fence.get().is_none_or(|f| f.allows(group))
    }

    /// The part of a lease this node's leaders use: [`RaftConfig::usable_lease`],
    /// at most [`RaftConfig::lease_uncounted`] while no counting second
    /// clock watches this node's clock (SE1821): a frozen VM that no peer's
    /// frame reaches then answers from a lapsed lease for that long at most.
    fn usable_lease(&self) -> Duration {
        let usable = self.inner.cfg.usable_lease();
        let cap = self.inner.uncounted_lease_ns.load(Ordering::Relaxed);
        if cap == 0 || self.counting_clock() {
            usable
        } else {
            usable.min(Duration::from_nanos(cap))
        }
    }

    /// Creates `group` here with `voters` as its first members. Every
    /// initial voter calls this with the same voters; replicas added later
    /// are created by the leader's first message instead. The slot is set
    /// once the group is durable.
    ///
    /// # Errors
    /// The node is closed, `voters` is empty, or the state machine refused
    /// the empty state.
    pub fn create_group(
        &self,
        group: GroupId,
        voters: &[NodeId],
    ) -> Result<Slot<Result<(), RaftError>>, RaftError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RaftError::Closed);
        }
        if voters.is_empty() {
            return Err(RaftError::Invalid("a group needs voters".into()));
        }
        // One creation at a time, the check included (SE2200).
        let creating = lock(&self.inner.creating);
        self.create_locked(group, voters, creating)
    }

    /// [`Node::create_group`] on the driver: `None` while another creation
    /// runs (its state machine's restore may wait for this driver), and the
    /// message that asked for the group is then left unstepped; its leader
    /// sends again.
    fn try_create_group(
        &self,
        group: GroupId,
        voters: &[NodeId],
    ) -> Option<Result<Slot<Result<(), RaftError>>, RaftError>> {
        let creating = match self.inner.creating.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some(self.create_locked(group, voters, creating))
    }

    /// [`Node::create_group`]'s work, `creating` held throughout.
    fn create_locked(
        &self,
        group: GroupId,
        voters: &[NodeId],
        creating: MutexGuard<'_, ()>,
    ) -> Result<Slot<Result<(), RaftError>>, RaftError> {
        let _creating = creating;
        if self.cell(group).is_some() {
            return Ok(Slot::ready(Ok(())));
        }
        lock(&self.inner.tombstones).remove(&group);
        let mut cs = ConfState::default();
        cs.voters = voters.to_vec();
        let mut sm = self.inner.machines.create(group);
        sm.restore(INIT_INDEX, &[])?;
        let mut snap = Snapshot::default();
        // A durable state machine keeps its own state: the starting record
        // carries none (exporting it here would read a unit that already
        // holds keys, such as a shard a split gave birth to, on the driver).
        if !sm.durable() {
            snap.data = sm.snapshot()?.into();
        }
        let mut meta = SnapshotMetadata::default();
        meta.index = INIT_INDEX;
        meta.term = INIT_TERM;
        meta.set_conf_state(cs.clone());
        snap.set_metadata(meta);
        let mut hs = HardState::default();
        hs.term = INIT_TERM;
        hs.commit = INIT_INDEX;
        let storage = GroupStorage::recovered(hs.clone(), &snap, Vec::new())?;
        let slot = Slot::new();
        let start = GroupWrite {
            group,
            snapshot: Some(SnapshotWrite::Install(snap)),
            hard_state: Some(hs),
            ..GroupWrite::default()
        };
        if self
            .insert_group(
                group,
                storage,
                sm,
                0,
                INIT_INDEX,
                INIT_TERM,
                cs,
                Some((start, slot.clone())),
            )?
            .is_none()
        {
            // The driver started a replica of it meanwhile (a leader's
            // first message): that one stands.
            return Ok(Slot::ready(Ok(())));
        }
        self.inner.wake.notify_one();
        Ok(slot)
    }

    fn leading<'a>(&self, cell: &'a Cell) -> Result<MutexGuard<'a, Group>, RaftError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RaftError::Closed);
        }
        let g = match cell.g.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                let began = Instant::now();
                let g = lock(&cell.g);
                crate::turnwatch::waited_for_group(self.inner.id, g.id, began.elapsed());
                g
            }
        };
        if g.raw.raft.state != StateRole::Leader {
            return Err(RaftError::NotLeader {
                leader: known(g.raw.raft.leader_id),
            });
        }
        Ok(g)
    }

    /// Proposes `data` to `group`, calling `waiter(term)` for the object
    /// that learns the outcome. Returns the entry's term and index, known
    /// at once.
    ///
    /// # Errors
    /// [`RaftError::NotLeader`] (nothing written), [`RaftError::Busy`]
    /// during a leader transfer, [`RaftError::NoGroup`], [`RaftError::Closed`].
    pub fn propose_with(
        &self,
        group: GroupId,
        data: Vec<u8>,
        durability: Durability,
        waiter: impl FnOnce(u64) -> Box<dyn Waiter>,
    ) -> Result<(u64, u64), RaftError> {
        self.propose_in_term(group, None, data, durability, waiter)
    }

    /// [`Node::propose_with`], accepted only while this replica leads
    /// `group` in `term` (when given): a caller that decided `data` on what
    /// it read as the leader of that term must not have it appended in a
    /// later one, after entries it has not seen.
    ///
    /// # Errors
    /// As for [`Node::propose_with`]; [`RaftError::NotLeader`] also when
    /// the replica leads in another term.
    pub fn propose_in_term(
        &self,
        group: GroupId,
        term: Option<u64>,
        data: Vec<u8>,
        durability: Durability,
        waiter: impl FnOnce(u64) -> Box<dyn Waiter>,
    ) -> Result<(u64, u64), RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        let mut g = self.leading(&cell)?;
        if !self.fence_allows(group) {
            // The DC's write permit lapsed (SE2104): nothing is written.
            if let Some(f) = self.inner.write_fence.get() {
                f.count_refused_proposal();
                return Err(RaftError::DcFenced(f.dc().to_owned()));
            }
        }
        if term.is_some_and(|t| t != g.raw.raft.term) {
            return Err(RaftError::NotLeader {
                leader: Some(self.inner.id),
            });
        }
        if g.raw.raft.lead_transferee.is_some() || g.draining {
            return Err(RaftError::Busy("a leader transfer is running"));
        }
        if g.transfer_hold
            .is_some_and(|until| self.inner.clock.now() < until)
        {
            return Err(RaftError::Busy(
                "a leader transfer's target may still be campaigning",
            ));
        }
        let index = g.raw.raft.raft_log.last_index() + 1;
        let term = g.raw.raft.term;
        let ctx = if durability.needs_sync() {
            Vec::new()
        } else {
            vec![RELAXED]
        };
        g.raw.propose(ctx, data)?;
        if g.raw.raft.raft_log.last_index() != index {
            return Err(RaftError::NotLeader { leader: None });
        }
        g.pending.push_back(Pending {
            term,
            index,
            conf: false,
            waiter: waiter(term),
        });
        self.wake_group(&mut g);
        drop(g);
        self.mark_dirty(group);
        Ok((term, index))
    }

    /// Proposes `data`; the slot gets the entry's index once it is applied
    /// here, or why it failed.
    ///
    /// # Errors
    /// As for [`Node::propose_with`].
    pub fn propose(
        &self,
        group: GroupId,
        data: Vec<u8>,
        durability: Durability,
    ) -> Result<Slot<Result<u64, RaftError>>, RaftError> {
        let slot = Slot::new();
        let s = slot.clone();
        self.propose_with(group, data, durability, move |_| Box::new(SlotWaiter(s)))?;
        Ok(slot)
    }

    /// A linearizable read: under the leader's lease when it holds,
    /// otherwise through `ReadIndex`. The slot gets the state machine's answer
    /// to `query` once the read's index is applied.
    ///
    /// # Errors
    /// [`RaftError::NotLeader`], [`RaftError::NoGroup`], [`RaftError::Closed`].
    pub fn read(
        &self,
        group: GroupId,
        query: Vec<u8>,
    ) -> Result<Slot<Result<Vec<u8>, RaftError>>, RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        // A clock found to have stood still drops the leases first.
        let stopped = self.lease_reads() && {
            let src = self.inner.clock.stop_sources();
            self.clock_stopped(&src, self.inner.clock.now())
        };
        let mut g = self.leading(&cell)?;
        let slot = Slot::new();
        let now = self.inner.clock.now();
        if let Some((start, _)) = self.lease_at(&cell, &g, now).filter(|_| !stopped) {
            let index = g.raw.raft.raft_log.committed;
            self.inner
                .observer
                .on_lease_read(group, g.raw.raft.term, start, now);
            bump(&self.inner.counters.lease_reads, 1);
            let req = ReadReq {
                slot: slot.clone(),
                query,
                sent: Instant::now(),
            };
            if g.applied >= index {
                // The machine holds at least `index`: asked without the
                // group's lock, or, while an apply thread holds the
                // machine, answered by it once its batch is in (SE1090).
                drop(g);
                self.answer_now(group, &cell, index, req);
            } else {
                g.waiting.push((index, req));
            }
            return Ok(slot);
        }
        bump(&self.inner.counters.index_reads, 1);
        let ctx = self.inner.next_ctx.fetch_add(1, Ordering::Relaxed);
        g.raw.read_index(ctx.to_le_bytes().to_vec());
        g.reads.insert(
            ctx,
            ReadReq {
                slot: slot.clone(),
                query,
                sent: Instant::now(),
            },
        );
        self.wake_group(&mut g);
        drop(g);
        self.mark_dirty(group);
        Ok(slot)
    }

    /// Answers a read whose index the group published as applied: from the
    /// machine if its lock is free; otherwise the read waits in
    /// [`Group::waiting`] for whoever holds it (an apply thread answers it
    /// after its batch; the driver answers it once the machine is idle).
    fn answer_now(&self, group: GroupId, cell: &Arc<Cell>, index: u64, req: ReadReq) {
        match cell.m.try_lock() {
            Ok(m) => answer(&m, &req, group),
            Err(std::sync::TryLockError::Poisoned(p)) => answer(&p.into_inner(), &req, group),
            Err(std::sync::TryLockError::WouldBlock) => {
                let mut g = lock(&cell.g);
                if g.gone {
                    req.slot.set(Err(RaftError::NoGroup(group)));
                    return;
                }
                g.waiting.push((index, req));
                drop(g);
                self.mark_dirty(group);
            }
        }
    }

    /// The leader's lease at `now`, if it holds: when it started and when
    /// it ends. It holds on a leader that isn't quiesced, has committed an
    /// entry of its own term, and whose frames a quorum accepted recently
    /// enough ([`Lease::valid_until`]); with lease reads on, no message of
    /// a newer term waiting to be stepped (SE1823), started after the
    /// clock was last found to have stood still (SE1821), and no leader
    /// transfer of this term that could still elect its target (SE1990).
    fn lease_at(&self, cell: &Cell, g: &Group, now: Instant) -> Option<(Instant, Instant)> {
        if !self.lease_reads()
            || g.quiesced
            || g.raw.raft.state != StateRole::Leader
            || !g.raw.raft.commit_to_current_term()
            || g.lease.term() != g.raw.raft.term
            || g.raw.raft.lead_transferee.is_some()
            || g.lease.transfers_pending()
            || cell.inbound_term.load(Ordering::SeqCst) > g.raw.raft.term
        {
            return None;
        }
        if !self.fence_allows(g.id) {
            // A leader whose DC permit lapsed may already be replaced in
            // another DC: no read under its lease (SE2104).
            if let Some(f) = self.inner.write_fence.get() {
                f.count_refused_lease_read();
            }
            return None;
        }
        let (start, end) =
            g.lease
                .valid_until(&g.applied_conf, self.inner.id, now, self.usable_lease())?;
        (self.lease_stamp(start) > self.inner.lease_fence.load(Ordering::SeqCst))
            .then_some((start, end))
    }

    /// Publishes the lease until `end` for the lock-free check
    /// ([`Cell::lease_until`]), unless what could take it back changed
    /// since `epoch` was read before the lease was judged: a stopped
    /// clock found, lease reads turned off, a newer term delivered. Those
    /// set their marks first and clear published leases after, so either
    /// they see this one or this sees them. Whether it stays published.
    fn publish_lease(&self, cell: &Cell, g: &Group, end: Instant, epoch: u64) -> bool {
        cell.lease_until
            .store(self.lease_stamp(end), Ordering::SeqCst);
        if self.inner.lease_epoch.load(Ordering::SeqCst) != epoch
            || cell.inbound_term.load(Ordering::SeqCst) > g.raw.raft.term
        {
            cell.lease_until.store(0, Ordering::SeqCst);
            return false;
        }
        bump(&self.inner.counters.lease_publishes, 1);
        true
    }

    /// Whether a lease published as lasting `until` (0: none) may answer a
    /// read now, without the group's lock: lease reads on, not run out on
    /// this clock, this clock not found to have stood still since the
    /// driver's last turn, and the DC write fence allowing `group`.
    fn published_lease_holds(&self, group: GroupId, until: u64) -> bool {
        if until == 0 || !self.lease_reads() {
            return false;
        }
        if !self.fence_allows(group) {
            // The DC's write permit lapsed (SE2104).
            if let Some(f) = self.inner.write_fence.get() {
                f.count_refused_lease_read();
            }
            return false;
        }
        let src = self.inner.clock.stop_sources();
        let now = self.inner.clock.now();
        self.lease_stamp(now) < until && !self.clock_stopped(&src, now)
    }

    /// A frame's stamp: this node's monotonic time now, in microseconds
    /// since it started (SE1822).
    fn frame_stamp(&self) -> u64 {
        self.lease_stamp(self.inner.clock.now()) / 1_000
    }

    /// `t` on the scale of [`Cell::lease_until`] (never 0).
    fn lease_stamp(&self, t: Instant) -> u64 {
        u64::try_from(t.saturating_duration_since(self.inner.started).as_nanos())
            .unwrap_or(u64::MAX)
            .max(1)
    }

    /// Whether this replica is known to hold `group`'s leader lease right
    /// now, without taking the group's lock: a lease published by an
    /// earlier [`Node::leader_barrier`] that hasn't run out or been given
    /// up.
    #[must_use]
    pub fn lease_holds(&self, group: GroupId) -> bool {
        let Some(cell) = self.cell(group) else {
            return false;
        };
        self.published_lease_holds(group, cell.lease_until.load(Ordering::SeqCst))
    }

    /// Before this replica answers a read from its own state as `group`'s
    /// leader: `None` when its lease holds (no other replica can have
    /// committed as leader, and this one has applied an entry of its own
    /// term, so its state holds every acknowledged write); otherwise a slot
    /// that is set once a quorum has confirmed this leader (`ReadIndex`)
    /// and the confirmed index is applied here, or fails when this replica
    /// stops leading. A leader cut off from its followers gets no answer:
    /// the caller gives up after a wait and reports a retryable error.
    ///
    /// A lease found to hold is published until its end, so the reads that
    /// follow check it without the group's lock ([`Node::lease_holds`]),
    /// and the group counts as busy (it doesn't quiesce under reads).
    ///
    /// # Errors
    /// [`RaftError::NotLeader`], [`RaftError::NoGroup`], [`RaftError::Closed`].
    pub fn leader_barrier(&self, group: GroupId) -> Result<Option<ReadSlot>, RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        if self.published_lease_holds(group, cell.lease_until.load(Ordering::SeqCst)) {
            bump(&self.inner.counters.lease_reads, 1);
            return Ok(None);
        }
        let epoch = self.inner.lease_epoch.load(Ordering::SeqCst);
        let stopped = self.lease_reads() && {
            let src = self.inner.clock.stop_sources();
            self.clock_stopped(&src, self.inner.clock.now())
        };
        {
            let mut g = self.leading(&cell)?;
            let now = self.inner.clock.now();
            if !stopped
                && let Some((start, end)) = self.lease_at(&cell, &g, now)
                && g.applied >= g.raw.raft.raft_log.committed
                && self.publish_lease(&cell, &g, end, epoch)
            {
                g.idle = 0;
                self.inner
                    .observer
                    .on_lease_read(group, g.raw.raft.term, start, now);
                bump(&self.inner.counters.lease_reads, 1);
                return Ok(None);
            }
        }
        self.read(group, Vec::new()).map(Some)
    }

    /// Whether this replica hears from a majority of `group`'s voters (its
    /// applied membership, itself included; both halves of a joint
    /// configuration), by the node's liveness checks. A replica that hears
    /// fewer can't reach any leader the group may have.
    #[must_use]
    pub fn hears_majority(&self, group: GroupId) -> bool {
        let Some(cell) = self.cell(group) else {
            return false;
        };
        let cs = lock(&cell.g).applied_conf.clone();
        let alive = self.alive_peers();
        let half = |ids: &[NodeId]| {
            ids.is_empty() || ids.iter().filter(|id| alive.contains(id)).count() * 2 > ids.len()
        };
        half(&cs.voters) && half(&cs.voters_outgoing)
    }

    /// The latest round trip of a `ReadIndex` of `group` here (asked to
    /// answered), else of any group whose leader is `group`'s leader;
    /// `None` before any. Read barriers size each try's wait from it, so
    /// a replica far from its leader waits long enough for an answer
    /// (SE2232).
    #[must_use]
    pub fn read_rtt(&self, group: GroupId) -> Option<Duration> {
        let cell = self.cell(group)?;
        let (own, leader) = {
            let g = lock(&cell.g);
            (g.read_rtt, g.raw.raft.leader_id)
        };
        own.or_else(|| lock(&self.inner.read_rtts).get(&leader).copied())
    }

    /// A read barrier on any replica: the slot is set once this replica
    /// has applied everything the group's leader had committed when the
    /// barrier was asked (a `ReadIndex` the leader confirms with a quorum,
    /// or the leader's own lease). After it, a read of this replica's state
    /// sees every write acknowledged before the barrier started.
    ///
    /// # Errors
    /// [`RaftError::NotLeader`] with no leader known here (retry),
    /// [`RaftError::NoGroup`], [`RaftError::Closed`].
    pub fn read_barrier(
        &self,
        group: GroupId,
    ) -> Result<Slot<Result<Vec<u8>, RaftError>>, RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RaftError::Closed);
        }
        let mut g = lock(&cell.g);
        if g.raw.raft.state == StateRole::Leader {
            drop(g);
            return self.read(group, Vec::new());
        }
        if g.raw.raft.leader_id == raft::INVALID_ID {
            // A learner (a read copy) never stands for election, so ticking
            // teaches it nothing: in a quiesced group the leader sends it
            // nothing until the next write (a read copy restarted while its
            // unit was quiet stayed leaderless). It asks every voter instead
            // (SE2181): the leader answers this barrier itself and, woken,
            // tells this replica who leads with its heartbeats; a follower
            // forwards the request, which its leader drops (a frame speaks
            // for its sender only).
            if !g.raw.raft.promotable() && !g.applied_conf.voters.is_empty() {
                bump(&self.inner.counters.index_reads, 1);
                let slot = Slot::new();
                let ctx = self.inner.next_ctx.fetch_add(1, Ordering::Relaxed);
                let me = self.inner.id;
                let voters: BTreeSet<NodeId> = g
                    .applied_conf
                    .voters
                    .iter()
                    .chain(&g.applied_conf.voters_outgoing)
                    .copied()
                    .filter(|v| *v != me)
                    .collect();
                for to in voters {
                    let mut m = Message::default();
                    m.set_msg_type(MessageType::MsgReadIndex);
                    m.to = to;
                    m.from = me;
                    let mut e = Entry::default();
                    e.data = ctx.to_le_bytes().to_vec().into();
                    m.set_entries(vec![e].into());
                    g.raw.raft.msgs.push(m);
                }
                g.reads.insert(
                    ctx,
                    ReadReq {
                        slot: slot.clone(),
                        query: Vec::new(),
                        sent: Instant::now(),
                    },
                );
                self.wake_group(&mut g);
                drop(g);
                self.mark_dirty(group);
                return Ok(slot);
            }
            // raft-rs drops a follower's ReadIndex with no leader to send
            // it to: say so, so the caller retries. A quiesced group ticks
            // again meanwhile, so it learns (or elects) a leader.
            self.wake_group(&mut g);
            drop(g);
            self.mark_dirty(group);
            return Err(RaftError::NotLeader { leader: None });
        }
        bump(&self.inner.counters.index_reads, 1);
        let slot = Slot::new();
        let ctx = self.inner.next_ctx.fetch_add(1, Ordering::Relaxed);
        g.raw.read_index(ctx.to_le_bytes().to_vec());
        g.reads.insert(
            ctx,
            ReadReq {
                slot: slot.clone(),
                query: Vec::new(),
                sent: Instant::now(),
            },
        );
        self.wake_group(&mut g);
        drop(g);
        self.mark_dirty(group);
        Ok(slot)
    }

    /// Answers `query` from this replica's state without any check (stale
    /// reads, diagnostics), with the applied index it reflects.
    #[must_use]
    pub fn query_local(&self, group: GroupId, query: &[u8]) -> Option<(u64, Vec<u8>)> {
        let cell = self.cell(group)?;
        let m = lock(&cell.m);
        Some((m.applied, m.sm.query(query)))
    }

    /// Proposes a membership change (adding or removing voters and
    /// learners; several changes at once go through a joint configuration).
    /// The slot is set once the change is applied here.
    ///
    /// # Errors
    /// [`RaftError::NotLeader`], [`RaftError::Busy`] while another change is
    /// pending, [`RaftError::NoGroup`], [`RaftError::Closed`].
    pub fn change_membership(
        &self,
        group: GroupId,
        cc: ConfChangeV2,
    ) -> Result<Slot<Result<u64, RaftError>>, RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        let mut g = self.leading(&cell)?;
        if g.raw.raft.has_pending_conf() || !g.applied_conf.voters_outgoing.is_empty() {
            return Err(RaftError::Busy("a membership change is pending"));
        }
        if g.raw.raft.lead_transferee.is_some() || g.draining {
            return Err(RaftError::Busy("a leader transfer is running"));
        }
        let index = g.raw.raft.raft_log.last_index() + 1;
        let term = g.raw.raft.term;
        g.raw.propose_conf_change(Vec::new(), cc)?;
        if g.raw.raft.raft_log.last_index() != index {
            return Err(RaftError::NotLeader { leader: None });
        }
        let slot = Slot::new();
        g.pending.push_back(Pending {
            term,
            index,
            conf: true,
            waiter: Box::new(SlotWaiter(slot.clone())),
        });
        self.wake_group(&mut g);
        drop(g);
        self.mark_dirty(group);
        Ok(slot)
    }

    /// A reader here waits on `group`, which another replica leads: asks
    /// that leader to close the group's timestamp at or above `ts`
    /// (SE2006). The asks of one driver turn go to each leader together,
    /// in one frame of their own (a build before kind 5 drops it whole);
    /// nothing when no other leader is known.
    pub fn want_closed(&self, group: GroupId, ts: u64) {
        let Some(cell) = self.cell(group) else {
            return;
        };
        let leader = lock(&cell.g).raw.raft.leader_id;
        if leader == raft::INVALID_ID || leader == self.inner.id {
            return;
        }
        let first = {
            let mut w = lock(&self.inner.close_wants);
            let first = w.is_empty();
            let t = w.entry(leader).or_default().entry(group).or_insert(ts);
            *t = (*t).max(ts);
            first
        };
        if first {
            self.inner.wake.notify_one();
        }
    }

    /// Sends the asks [`Node::want_closed`] gathered.
    fn send_close_wants(&self) {
        let wants = std::mem::take(&mut *lock(&self.inner.close_wants));
        for (to, groups) in wants {
            let items = groups
                .into_iter()
                .map(|(group, ts)| Item::CloseWant { group, ts })
                .collect();
            self.send_items(to, items);
        }
    }

    /// Asks the leader to hand leadership to `to`. The lease stops, for the
    /// rest of this term if the transfer moves the leadership; if it
    /// doesn't, until `to` can no longer act on it (SE1990).
    ///
    /// # Errors
    /// [`RaftError::NotLeader`], [`RaftError::NoGroup`], [`RaftError::Closed`].
    pub fn transfer_leader(&self, group: GroupId, to: NodeId) -> Result<(), RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        let mut g = self.leading(&cell)?;
        let last = g.raw.raft.raft_log.last_index();
        g.lease.transfer_started(to, last);
        g.unpublish_lease();
        let term = g.raw.raft.term;
        self.inner
            .observer
            .on_lease_end(group, term, self.inner.clock.now());
        g.raw.transfer_leader(to);
        self.wake_group(&mut g);
        drop(g);
        self.mark_dirty(group);
        Ok(())
    }

    /// [`Node::transfer_leader`] once the writes already proposed here are
    /// applied: from the call on, new proposals are refused as during a
    /// transfer ([`RaftError::Busy`], retryable), and the transfer starts
    /// when nothing proposed is pending any more, or after `drain`. A write
    /// still in flight when the leadership moves learns its outcome only
    /// from the new leader, once it is elected and has committed in its
    /// term (about 100 ms on the build VM, SE830); drained, the old leader
    /// answers it itself first. Returns how long the drain took.
    ///
    /// # Errors
    /// As for [`Node::transfer_leader`]; [`RaftError::NotLeader`] when the
    /// leadership moved meanwhile.
    pub fn transfer_leader_drained(
        &self,
        group: GroupId,
        to: NodeId,
        drain: Duration,
    ) -> Result<Duration, RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        self.leading(&cell)?.draining = true;
        let started = Instant::now();
        let ready = loop {
            {
                let g = lock(&cell.g);
                if g.raw.raft.state != StateRole::Leader {
                    break Err(RaftError::NotLeader {
                        leader: known(g.raw.raft.leader_id),
                    });
                }
                if g.pending.is_empty() || started.elapsed() >= drain {
                    break Ok(());
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        let r = ready.and_then(|()| self.transfer_leader(group, to));
        lock(&cell.g).draining = false;
        r.map(|()| started.elapsed())
    }

    /// Asks `group`'s leader to hand its leadership to this replica (a
    /// transfer, sent through the leader, which waits until this replica's
    /// log has caught up). Returns at once; nothing to do if this replica
    /// already leads.
    ///
    /// # Errors
    /// [`RaftError::NotLeader`] with no leader known here,
    /// [`RaftError::NoGroup`], [`RaftError::Closed`].
    pub fn request_leadership(&self, group: GroupId) -> Result<(), RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RaftError::Closed);
        }
        let mut g = lock(&cell.g);
        if g.raw.raft.state == StateRole::Leader {
            return Ok(());
        }
        if g.restoring.is_some() {
            return Err(RaftError::Busy("a snapshot is being restored"));
        }
        if g.raw.raft.leader_id == raft::INVALID_ID {
            return Err(RaftError::NotLeader { leader: None });
        }
        // A follower's transfer request goes to the leader, which starts
        // the transfer to this replica (see `on_frame`: its lease ends).
        g.raw.transfer_leader(self.inner.id);
        self.wake_group(&mut g);
        drop(g);
        self.mark_dirty(group);
        Ok(())
    }

    /// Starts an election for `group` on this replica now.
    ///
    /// # Errors
    /// [`RaftError::NoGroup`], or raft-rs refused.
    pub fn campaign(&self, group: GroupId) -> Result<(), RaftError> {
        let cell = self.cell(group).ok_or(RaftError::NoGroup(group))?;
        let mut g = lock(&cell.g);
        if g.restoring.is_some() {
            return Err(RaftError::Busy("a snapshot is being restored"));
        }
        self.wake_group(&mut g);
        g.raw.campaign()?;
        drop(g);
        self.mark_dirty(group);
        Ok(())
    }

    /// The group's state here.
    #[must_use]
    pub fn status(&self, group: GroupId) -> Option<GroupStatus> {
        let cell = self.cell(group)?;
        let g = lock(&cell.g);
        let r = &g.raw.raft;
        Some(GroupStatus {
            group,
            term: r.term,
            leader: known(r.leader_id),
            is_leader: r.state == StateRole::Leader,
            committed: r.raft_log.committed,
            applied: g.applied,
            last_index: r.raft_log.last_index(),
            quiesced: g.quiesced,
            voters: g.applied_conf.voters.clone(),
            voters_outgoing: g.applied_conf.voters_outgoing.clone(),
            learners: g.applied_conf.learners.clone(),
        })
    }

    /// How far this replica of `group` trails its leader, in time, by this
    /// node's clock (SE2103): now minus the last time it held every write
    /// its leader had acknowledged when it last heard from it. It keeps
    /// rising while nothing arrives (the leader's DC gone). `None` on the
    /// leader, on a replica not caught up once yet, and for a group not
    /// held here.
    #[must_use]
    pub fn lead_lag(&self, group: GroupId) -> Option<Duration> {
        let cell = self.cell(group)?;
        let mut g = lock(&cell.g);
        if g.raw.raft.state == StateRole::Leader {
            return None;
        }
        let applied = g.applied;
        let now = self.inner.clock.now();
        g.marks.lag(applied, now)
    }

    /// The entries `from..to` of `group` in this node's log store (the
    /// caller asks for committed indexes only). Doesn't take the group's
    /// lock: callers may hold locks the apply path waits for.
    ///
    /// # Errors
    /// The log store could not be read.
    pub fn log_entries(&self, group: GroupId, from: u64, to: u64) -> Result<Vec<Entry>, RaftError> {
        self.inner.store.entries(group, from, to)
    }

    /// [`Node::log_entries`], stopping once the entries read hold more
    /// than `max_bytes` (at least one is read): for readers that size
    /// their reads by bytes (the backup archive, observers' catch-up).
    ///
    /// # Errors
    /// The log store failed to read.
    pub fn log_entries_capped(
        &self,
        group: GroupId,
        from: u64,
        to: u64,
        max_bytes: usize,
    ) -> Result<Vec<Entry>, RaftError> {
        self.inner.store.entries_capped(group, from, to, max_bytes)
    }

    /// The lowest index of `group` in this node's log store. Doesn't take
    /// the group's lock.
    #[must_use]
    pub fn log_first_index(&self, group: GroupId) -> Option<u64> {
        self.inner.store.first_index(group)
    }

    /// The group's log here: the index it is trimmed to (its snapshot
    /// point), its last index, and the payload bytes of the entries in
    /// between, held in memory or on disk (SE1151). Takes the group's
    /// lock; for reports, not for the apply path.
    #[must_use]
    pub fn log_held(&self, group: GroupId) -> Option<LogHeld> {
        let cell = self.cell(group)?;
        let g = lock(&cell.g);
        let s = g.raw.store();
        let trimmed_to = s.snapshot_index();
        let last = s.last();
        Some(LogHeld {
            trimmed_to,
            last,
            bytes: s.bytes_between(trimmed_to + 1, last + 1),
        })
    }

    /// Payload bytes of `group`'s entries above `index` held here, in
    /// memory or on disk (`None`: no such group). For an observer that
    /// bounds what its floor holds (SE1150).
    #[must_use]
    pub fn log_bytes_above(&self, group: GroupId, index: u64) -> Option<u64> {
        let cell = self.cell(group)?;
        let g = lock(&cell.g);
        let s = g.raw.store();
        Some(s.bytes_between(index.max(s.snapshot_index()) + 1, s.last() + 1))
    }

    /// On the group's leader: the highest index `peer`'s log is known to
    /// match (`None`: not the leader, or not a member).
    #[must_use]
    pub fn matched(&self, group: GroupId, peer: NodeId) -> Option<u64> {
        let cell = self.cell(group)?;
        let g = lock(&cell.g);
        if g.raw.raft.state != StateRole::Leader {
            return None;
        }
        g.raw.raft.prs().get(peer).map(|p| p.matched)
    }

    /// The voters this node starts `group` with if it doesn't hold it yet
    /// ([`RaftConfig::start_voters`]): `None` when this node isn't one of
    /// them, or the unit's placement isn't known here.
    #[must_use]
    pub fn start_voters(&self, group: GroupId) -> Option<Vec<NodeId>> {
        // Never a replica this node may not hold (SE2101).
        if self
            .inner
            .cfg
            .admit
            .as_ref()
            .is_some_and(|a| !a.allows(group))
        {
            return None;
        }
        self.inner.cfg.start_voters(self.inner.id, group)
    }

    /// Whether units are placed per unit here ([`RaftConfig::placement`]).
    #[must_use]
    pub fn placed(&self) -> bool {
        self.inner.cfg.placement.is_some()
    }

    /// The groups hosted here.
    #[must_use]
    pub fn groups(&self) -> Vec<GroupId> {
        self.read_groups().keys().copied().collect()
    }

    /// The commit index of `group` known here.
    #[must_use]
    pub fn committed(&self, group: GroupId) -> u64 {
        self.cell(group)
            .map_or(0, |c| c.progress.committed.load(Ordering::Acquire))
    }

    /// The applied index of `group` here.
    #[must_use]
    pub fn applied(&self, group: GroupId) -> u64 {
        self.cell(group)
            .map_or(0, |c| c.progress.applied.load(Ordering::Acquire))
    }

    /// Blocks until `group` has applied `index` here.
    ///
    /// # Errors
    /// [`RaftError::NoGroup`], or the node closed first.
    pub fn wait_applied(&self, group: GroupId, index: u64) -> Result<(), RaftError> {
        let p = self
            .cell(group)
            .map(|c| Arc::clone(&c.progress))
            .ok_or(RaftError::NoGroup(group))?;
        p.wait_applied(index)
    }

    /// The async form of [`Node::wait_applied`].
    ///
    /// # Errors
    /// As for [`Node::wait_applied`].
    pub async fn wait_applied_async(&self, group: GroupId, index: u64) -> Result<(), RaftError> {
        let p = self
            .cell(group)
            .map(|c| Arc::clone(&c.progress))
            .ok_or(RaftError::NoGroup(group))?;
        p.wait_applied_async(index).await
    }

    /// For a durable state machine whose store has made everything up to
    /// `up_to` durable: trims the group's log up to there. `up_to` may be
    /// below the applied index (entries went on applying while the store
    /// was flushed), as long as no membership change was applied above it,
    /// so the recorded configuration is right; otherwise a later
    /// checkpoint trims. Returns whether it trimmed.
    #[must_use]
    pub fn compact_durable(&self, group: GroupId, up_to: u64) -> bool {
        let Some(cell) = self.cell(group) else {
            return false;
        };
        let asked_up_to = up_to;
        // The unit's size, once a lagging replica turns out to need more
        // than the other bounds keep: asked without the group's lock (the
        // estimate reads the state machine's store).
        let mut unit_bytes: Option<u64> = None;
        let mut g = loop {
            let g = lock(&cell.g);
            if g.raw.raft.state != StateRole::Leader || unit_bytes.is_some() {
                break g;
            }
            let Some(f) = &self.inner.cfg.unit_bytes else {
                break g;
            };
            let keep = self.inner.cfg.retain_log_bytes.max(g.snap_bytes);
            let me = self.inner.id;
            let short = g
                .raw
                .raft
                .prs()
                .iter()
                .filter(|(id, _)| **id != me)
                .map(|(_, p)| p.matched)
                .min()
                .is_some_and(|low| low < up_to && g.raw.store().bytes_between(low, up_to) > keep);
            if !short {
                break g;
            }
            drop(g);
            unit_bytes = Some(f.of(group));
        };
        let mut up_to = asked_up_to;
        // A leader keeps the entries a lagging replica still needs (one
        // that was stopped a moment, or missed the last few), as long as
        // they come to at most `retain_log_bytes`: past that the
        // replica gets a snapshot. Trimming them sent a replica that missed
        // a single entry the whole unit as a snapshot (OCI: 28.9 GB, built
        // for 7 minutes while sessions ran).
        if g.raw.raft.state == StateRole::Leader {
            let me = self.inner.id;
            let lowest = g
                .raw
                .raft
                .prs()
                .iter()
                .filter(|(id, _)| **id != me)
                .map(|(_, p)| p.matched)
                .min();
            // Up to the size of the newest snapshot built here, when larger:
            // the target of a large move installs it after minutes and then
            // catches up from the log written meanwhile; trimmed at
            // `retain_log_bytes` (64 MiB) it needed a second whole snapshot
            // (m10stall's 10 GB move, SE1520). And up to the unit's own
            // size: a snapshot now would weigh about that, so the log is
            // never the dearer catch-up (SE2171).
            let keep = self
                .inner
                .cfg
                .retain_log_bytes
                .max(g.snap_bytes)
                .max(unit_bytes.unwrap_or(0));
            if let Some(low) = lowest
                && low < up_to
                && g.raw.store().bytes_between(low, up_to) <= keep
            {
                up_to = low;
            }
            let building = cell.building_bytes.load(Ordering::Relaxed);
            up_to = self.snapshot_pin(&mut g, up_to, building);
        }
        if !g.durable
            || up_to > g.applied
            || up_to < g.conf_index
            || up_to <= g.raw.store().snapshot_index()
        {
            return false;
        }
        let term = if up_to == g.applied {
            g.applied_term
        } else {
            match g.raw.store().term_at(up_to) {
                Some(t) => t,
                None => return false,
            }
        };
        let mut snap = Snapshot::default();
        let mut meta = SnapshotMetadata::default();
        meta.index = up_to;
        meta.term = term;
        meta.set_conf_state(g.applied_conf.clone());
        snap.set_metadata(meta);
        g.raw.mut_store().trim(&snap);
        // Queued before the group is let go: two trims queue in the order
        // they moved the snapshot point (SE2202).
        lock(&self.inner.inbox).writes.push(GroupWrite {
            group,
            snapshot: Some(SnapshotWrite::Checkpoint(snap)),
            ..GroupWrite::default()
        });
        drop(g);
        self.inner.wake.notify_one();
        true
    }

    /// Where a leader's trim stops for a snapshot it is building or holds
    /// to send: at the snapshot's index while a replica still lacks it and
    /// the entries above come to at most the larger of `snapshot_pin_bytes`
    /// and the snapshot's own size (`building_bytes`: what a build running
    /// has written so far). A replica that installs a snapshot catches up
    /// from the entries after its index; trimmed past it, the snapshot was
    /// useless the moment it was built, and the leader built another
    /// (n-bulk's OCI rerun: 28.9 GB snapshots, built for 6-10 minutes each,
    /// one after another, none sent while writes went on).
    ///
    /// The bound grows with the snapshot (SE1520): a large unit's snapshot
    /// takes long to build, send and restore (OCI 3 Dec: 53.7 GB, 705 s +
    /// 448 s + 837 s), and the 256 MiB fixed bound let the pin go during
    /// the restore (271 MB written meanwhile), so the target needed a second
    /// whole snapshot. Keeping up to as much log as the snapshot weighs is
    /// never worse than sending a new one, and the log costs disk only
    /// (entries are read back on demand, SE890), no more than the file the
    /// leader already keeps for the transfer.
    fn snapshot_pin(&self, g: &mut Group, up_to: u64, building_bytes: u64) -> u64 {
        let (at, size) = match g.building_at {
            Some(at) => (Some(at), building_bytes),
            None => (
                g.raw.store().cached_data().map(|(_, at)| at),
                g.raw.store().cached_len() as u64,
            ),
        };
        let Some(at) = at.filter(|at| *at < up_to) else {
            return up_to;
        };
        let me = self.inner.id;
        let wanted = g
            .raw
            .raft
            .prs()
            .iter()
            .any(|(id, pr)| *id != me && pr.matched < at);
        if !wanted {
            return up_to;
        }
        let above = g.raw.store().bytes_between(at, up_to);
        let bound = self.inner.cfg.snapshot_pin_bytes.max(size);
        if above <= bound {
            return at;
        }
        // Held too long: the log above it outweighs the snapshot itself, so
        // a newer snapshot costs less than the catch-up. Let it go once.
        g.building_at = None;
        bump(&self.inner.counters.snapshots_abandoned, 1);
        tracing::warn!(
            group = g.id,
            index = at,
            log_bytes_above = above,
            snapshot_bytes = size,
            "raft: a snapshot for a lagging replica was let go: the log written since outgrew it and snapshot_pin_bytes; a newer one is built when the replica asks"
        );
        up_to
    }

    /// Removes this node's replica of `group` on its own, as a membership
    /// change that removed it would: its pending proposals and reads fail,
    /// its log is deleted and a tombstone at its applied index kept, so no
    /// message (nor the placement lookup) brings it back; only
    /// [`Node::create_group`] does. For a unit whose owner is gone (a
    /// deleted tenant), which every member drops this way. Returns whether
    /// this node held it.
    ///
    /// # Errors
    /// [`RaftError::Closed`].
    pub fn drop_group(&self, group: GroupId) -> Result<bool, RaftError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(RaftError::Closed);
        }
        let Some(cell) = self.cell(group) else {
            return Ok(false);
        };
        // Nothing more is applied; a batch being applied ends first, so the
        // state is dropped after it (SE1090).
        {
            let mut q = lock(&cell.aq);
            q.closed = true;
            let gone: u64 = q.entries.drain(..).map(|e| e.data.len() as u64).sum();
            q.bytes = q.bytes.saturating_sub(gone);
            self.unqueue(gone);
        }
        let machine_at = lock(&cell.m).applied;
        let mut g = lock(&cell.g);
        let at = g.applied.max(machine_at);
        g.gone = true;
        let (term, role) = g.role;
        self.inner.snaps.forget(group);
        fail_pending(&mut g, 0, &RaftError::NoGroup(group));
        fail_reads(&mut g, &RaftError::NoGroup(group));
        for (_, r) in g.waiting.drain(..) {
            r.slot.set(Err(RaftError::NoGroup(group)));
        }
        self.write_groups().remove(&group);
        lock(&self.inner.active).remove(&group);
        lock(&self.inner.tombstones).insert(group, at);
        lock(&self.inner.inbox).writes.push(GroupWrite {
            group,
            remove: Some(at),
            ..GroupWrite::default()
        });
        drop(g);
        cell.progress.close();
        self.drop_state_when_durable(group, Arc::clone(&cell));
        if role == StateRole::Leader {
            let now = self.inner.clock.now();
            self.inner.observer.on_lease_end(group, term, now);
            self.inner.observer.on_role(group, term, false);
        }
        self.inner.wake.notify_one();
        Ok(true)
    }

    /// Counters.
    #[must_use]
    pub fn stats(&self) -> NodeStats {
        let c = &self.inner.counters;
        let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
        NodeStats {
            turns: ld(&c.turns),
            writes: ld(&c.writes),
            syncs: ld(&c.syncs),
            sync_micros: ld(&c.sync_micros),
            frames_sent: ld(&c.frames_sent),
            frames_received: ld(&c.frames_received),
            messages_sent: ld(&c.messages_sent),
            group_ticks: ld(&c.group_ticks),
            lease_reads: ld(&c.lease_reads),
            index_reads: ld(&c.index_reads),
            groups: self.read_groups().len() as u64,
            active: lock(&self.inner.active).len() as u64,
            snapshot_restore_failures: ld(&c.snapshot_restore_failures),
            leadership_requests_declined: ld(&c.leadership_requests_declined),
            snapshots_built: ld(&c.snapshots_built),
            snapshot_bytes_sent: ld(&c.snapshot_bytes_sent),
            snapshot_bytes_received: ld(&c.snapshot_bytes_received),
            late_ticks: ld(&c.late_ticks),
            role_changes: ld(&c.role_changes),
            snapshots_abandoned: ld(&c.snapshots_abandoned),
            max_turn_micros: ld(&c.max_turn_micros),
            heartbeats_coalesced: ld(&c.heartbeats_coalesced),
            appends_deduplicated: ld(&c.appends_deduplicated),
            applies_deferred: ld(&c.applies_deferred),
            persist_holds: ld(&c.persist_holds),
            election_stretch_per_mille: ld(&c.election_stretch_per_mille).max(1000),
            stretched_ticks: ld(&c.stretched_ticks),
            apply_barrier_waits: ld(&c.apply_barrier_waits),
            stale_snapshots_refused: ld(&c.stale_snapshots_refused),
            snapshot_transfers_resumed: ld(&c.snapshot_transfers_resumed),
            snapshot_bytes_resumed: ld(&c.snapshot_bytes_resumed),
            snapshot_offers_unanswered: ld(&c.snapshot_offers_unanswered),
            snapshot_partials_expired: self.inner.snaps.expired.load(Ordering::Relaxed),
            snapshot_files_damaged: self.inner.snaps.damaged.load(Ordering::Relaxed),
            snapshot_window_waits: ld(&c.snapshot_window_waits),
            snapshot_on_the_way_peak: ld(&c.snapshot_on_the_way_peak),
            snapshot_chunks_queued_peak: self.inner.snaps.queued_peak.load(Ordering::Relaxed),
            lease_drops: std::array::from_fn(|i| ld(&c.lease_drops[i])),
            lease_publishes: ld(&c.lease_publishes),
        }
    }

    /// Payload bytes of entries appended to this node's group logs since
    /// it opened (a running total: checkpoints by bytes compare two).
    #[must_use]
    pub fn appended_bytes(&self) -> u64 {
        self.inner.counters.appended_bytes.load(Ordering::Relaxed)
    }

    /// The most bytes of written log one group holds in memory: the
    /// configured tail, or its share of the governor's limit if lower.
    fn tail_bytes(&self) -> usize {
        let cfg = self.inner.cfg.memory_tail_bytes;
        let budget = self.inner.tail_budget.load(Ordering::Relaxed);
        let groups = self.read_groups().len().max(1) as u64;
        usize::try_from(cfg.min(budget / groups)).unwrap_or(usize::MAX)
    }

    /// Registers the node's log tails with the process's memory governor,
    /// if there is one (class `raft_tail`).
    fn join_governor(&self) {
        let Some(g) = sprig_common::memgov::global() else {
            return;
        };
        let m: Arc<dyn sprig_common::memgov::Member> =
            Arc::new(TailMember(Arc::downgrade(&self.inner)));
        // Start with room for eight groups' tails; the governor grows it
        // when read-backs cost reads, and takes it back under pressure.
        let start = self.inner.cfg.memory_tail_bytes.saturating_mul(8);
        g.register(sprig_common::memgov::Class::RaftTail, &m, start);
        *lock(&self.inner.tail_member) = Some(m);
    }

    /// Bytes of log entries and cached snapshots held in memory.
    #[must_use]
    pub fn log_mem_bytes(&self) -> usize {
        // The cells first, then each group's lock: never a group's lock
        // under the map's (`drop_group` takes them the other way round).
        let cells: Vec<Arc<Cell>> = self.read_groups().values().cloned().collect();
        cells
            .iter()
            .map(|c| lock(&c.g).raw.store().mem_bytes())
            .sum()
    }

    /// Committed entries waiting for a later turn's apply budget or a
    /// barrier ([`Group::deferred`]) or for an apply thread, and their bytes,
    /// over every group.
    #[must_use]
    pub fn apply_backlog(&self) -> (usize, u64) {
        let cells: Vec<Arc<Cell>> = self.read_groups().values().cloned().collect();
        cells.iter().fold((0, 0), |(n, b), c| {
            let (dn, db) = {
                let g = lock(&c.g);
                (g.deferred.len(), payload_bytes(&g.deferred))
            };
            let q = lock(&c.aq);
            (n + dn + q.entries.len(), b + db + q.bytes)
        })
    }

    /// Frames delivered and not yet stepped by the driver, and their bytes.
    #[must_use]
    pub fn inbox_backlog(&self) -> (usize, u64) {
        let ib = lock(&self.inner.inbox);
        (ib.frames.len(), ib.frame_bytes)
    }

    /// Whether the node was closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Stops the node: the loop exits, pending proposals fail with
    /// [`RaftError::Unknown`] and reads with [`RaftError::Closed`]. A
    /// simulated crash calls this too.
    pub fn close(&self) {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.inner.wake.notify_one();
        let cells: Vec<Arc<Cell>> = self.read_groups().values().cloned().collect();
        for c in cells {
            let mut g = lock(&c.g);
            fail_pending(&mut g, 0, &RaftError::Unknown);
            fail_reads(&mut g, &RaftError::Closed);
            for (_, r) in g.waiting.drain(..) {
                r.slot.set(Err(RaftError::Closed));
            }
            drop(g);
            c.progress.close();
        }
        let mut ib = lock(&self.inner.inbox);
        for s in ib.created.drain(..) {
            s.set(Err(RaftError::Closed));
        }
        drop(ib);
        // The apply threads finish the batch they hold and exit.
        lock(&self.inner.appliers).clear();
        // The snapshot sender stops at its next chunk; the receive thread
        // after the chunk it writes. The far sender too (SE2102).
        self.inner.snaps.cv.notify_all();
        self.inner.snaps.far_cv.notify_all();
        self.inner.snaps.close_receiving();
        if self.inner.cfg.snapshot_dir.is_none() && self.inner.cfg.snapshot_off_driver {
            let _ = std::fs::remove_dir_all(&self.inner.snaps.dir);
        }
        // The writer thread finishes what it was handed, then exits.
        drop(lock(&self.inner.writer.tx).take());
        for f in lock(&self.inner.writer.in_flight).drain(..) {
            for s in f.created {
                s.set(Err(RaftError::Closed));
            }
        }
        self.inner.writer.cv.notify_all();
    }

    /// Runs the driver on a thread of its own (with its own current-thread
    /// runtime) until [`Node::close`].
    ///
    /// # Errors
    /// The thread could not be started.
    pub fn spawn(&self) -> std::io::Result<std::thread::JoinHandle<()>> {
        if self.inner.cfg.log_writer_thread {
            self.start_writer()?;
        }
        *lock(&self.inner.host) = tokio::runtime::Handle::try_current().ok();
        if self.inner.cfg.apply_off_driver {
            self.start_appliers()?;
        }
        let node = self.clone();
        std::thread::Builder::new()
            .name(format!("sprig-raft-{}", self.inner.id))
            .spawn(move || {
                let maint = node.start_maintenance();
                match tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                {
                    Ok(rt) => rt.block_on(node.run()),
                    Err(e) => {
                        tracing::error!(error = %e, "raft driver: no runtime");
                        node.close();
                    }
                }
                // The node is closed: the writer thread finishes what it
                // was handed and exits.
                let writer = lock(&node.inner.writer.thread).take();
                if let Some(t) = writer {
                    let _ = t.join();
                }
                if let Some(t) = maint {
                    let _ = t.join();
                }
                let appliers = std::mem::take(&mut *lock(&node.inner.applier_threads));
                for t in appliers {
                    let _ = t.join();
                }
                // The far snapshot sender (SE2102) stops at its next chunk.
                let far = lock(&node.inner.snaps.far_sender).take();
                if let Some(t) = far {
                    let _ = t.join();
                }
            })
    }

    /// Starts the apply threads ([`RaftConfig::apply_off_driver`]).
    fn start_appliers(&self) -> std::io::Result<()> {
        let n = self.inner.cfg.apply_threads.max(1);
        let mut txs = Vec::with_capacity(n);
        let mut threads = Vec::with_capacity(n);
        for i in 0..n {
            let (tx, rx) = std::sync::mpsc::channel::<Arc<Cell>>();
            let node = self.clone();
            threads.push(
                std::thread::Builder::new()
                    .name(format!("sprig-raft-apply-{}-{i}", self.inner.id))
                    .spawn(move || node.apply_loop(&rx))?,
            );
            txs.push(tx);
        }
        *lock(&self.inner.appliers) = txs;
        *lock(&self.inner.applier_threads) = threads;
        self.inner.apply_off.store(true, Ordering::Release);
        Ok(())
    }

    /// Whether committed entries go to apply threads.
    fn apply_off(&self) -> bool {
        self.inner.apply_off.load(Ordering::Acquire)
    }

    /// An apply thread: applies the batches of the groups handed to it, one
    /// batch at a time, each group's in order. Runs with the host runtime
    /// entered, as the driver's turns do (a task a state machine or an
    /// observer spawns goes there).
    fn apply_loop(&self, rx: &std::sync::mpsc::Receiver<Arc<Cell>>) {
        let host = lock(&self.inner.host).clone();
        let _entered = host.as_ref().map(tokio::runtime::Handle::enter);
        while let Ok(cell) = rx.recv() {
            self.apply_batch(&cell);
        }
    }

    /// Hands `cell` to its apply thread.
    fn schedule(&self, cell: &Arc<Cell>) {
        let a = lock(&self.inner.appliers);
        if a.is_empty() {
            return;
        }
        let i = usize::try_from(splitmix(cell.id) % a.len() as u64).unwrap_or(0);
        let _ = a[i].send(Arc::clone(cell));
    }

    /// Hands `batch` (committed entries in order, after everything handed
    /// before) to the group's apply thread.
    fn enqueue(&self, cell: &Arc<Cell>, g: &mut Group, batch: &mut Vec<Entry>) {
        let Some(last) = batch.last().map(|e| e.index) else {
            return;
        };
        let bytes = payload_bytes(batch);
        let send = {
            let mut q = lock(&cell.aq);
            if q.closed {
                batch.clear();
                return;
            }
            q.entries.extend(batch.drain(..));
            q.bytes += bytes;
            self.inner.queued.fetch_add(bytes, Ordering::AcqRel);
            let send = !q.scheduled && q.hold == 0;
            if send {
                q.scheduled = true;
            }
            send
        };
        g.queued_to = g.queued_to.max(last);
        if send {
            self.schedule(cell);
        }
    }

    /// Whether the group's apply thread has nothing queued or running.
    fn queue_idle(cell: &Cell) -> bool {
        lock(&cell.aq).idle()
    }

    /// `bytes` handed to an apply thread were applied or dropped.
    fn unqueue(&self, bytes: u64) {
        let _ = self
            .inner
            .queued
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |q| {
                Some(q.saturating_sub(bytes))
            });
    }

    /// Whether `cell`'s group holds back its persisted mark: the node's apply
    /// threads have more than [`RaftConfig::apply_queue_bytes`] to apply
    /// and this group has some of it (SE1092).
    fn behind(&self, cell: &Cell) -> bool {
        self.apply_off()
            && self.inner.queued.load(Ordering::Acquire) > self.inner.cfg.apply_queue_bytes
            && lock(&cell.aq).bytes > 0
    }

    /// One batch of `cell`'s queue on its apply thread: applied under the
    /// machine's lock only, then published under the group's (applied
    /// index, proposals, waiting reads, raft-rs, progress). The cell goes
    /// back to its thread's channel if more is queued, behind the other
    /// groups waiting there.
    #[allow(clippy::too_many_lines)] // take, apply, publish, go on: in order
    fn apply_batch(&self, cell: &Arc<Cell>) {
        let mut batch: Vec<Entry> = {
            let mut q = lock(&cell.aq);
            if q.closed || q.hold > 0 || q.entries.is_empty() || self.is_closed() {
                q.scheduled = false;
                return;
            }
            let mut out = Vec::new();
            let mut bytes = 0usize;
            while let Some(e) = q.entries.front() {
                if !out.is_empty() && bytes + e.data.len() > APPLY_CHUNK {
                    break;
                }
                bytes += e.data.len();
                if let Some(e) = q.entries.pop_front() {
                    out.push(e);
                }
            }
            q.running = true;
            q.running_to = out.last().map_or(0, |e| e.index);
            out
        };
        let bytes = payload_bytes(&batch);
        let ids: Vec<(u64, u64)> = batch.iter().map(|e| (e.index, e.term)).collect();
        let applied = {
            let mut m = lock(&cell.m);
            if m.gone || lock(&cell.aq).closed {
                Ok(false)
            } else {
                let skip = m.skip_until.max(m.applied);
                batch.retain(|e| !e.data.is_empty() && e.index > skip);
                let r = if batch.is_empty() {
                    Ok(())
                } else {
                    m.sm.apply_owned(std::mem::take(&mut batch))
                };
                if r.is_ok()
                    && let Some(&(i, t)) = ids.last()
                    && i > m.applied
                {
                    m.applied = i;
                    m.applied_term = t;
                }
                r.map(|()| true)
            }
        };
        drop(batch);
        let applied = match applied {
            Ok(a) => a,
            Err(e) => {
                tracing::error!(group = cell.id, error = %e, "raft: a state machine failed to apply; the node stops");
                *lock(&self.inner.apply_failed) = Some(e);
                let mut q = lock(&cell.aq);
                q.running = false;
                q.closed = true;
                q.scheduled = false;
                drop(q);
                self.inner.wake.notify_one();
                return;
            }
        };
        let mut dirty = false;
        let mut writes = Vec::new();
        {
            let mut g = lock(&cell.g);
            if applied && !g.gone {
                for &(i, t) in &ids {
                    if i > g.applied {
                        g.applied = i;
                        g.applied_term = t;
                        self.inner.observer.on_apply(cell.id, i, t);
                    }
                }
                resolve_run(&mut g, &ids);
            }
            let idle = {
                let mut q = lock(&cell.aq);
                q.running = false;
                q.bytes = q.bytes.saturating_sub(bytes);
                q.entries.is_empty()
            };
            self.unqueue(bytes);
            let below = !self.behind(cell);
            if !g.gone {
                if let Err(e) = self.settle(cell, &mut g, true, &mut writes) {
                    tracing::error!(group = cell.id, error = %e, "raft: a snapshot after an apply failed; the node stops");
                    *lock(&self.inner.apply_failed) = Some(e);
                    self.inner.wake.notify_one();
                }
                if g.barrier_wait && idle {
                    g.barrier_wait = false;
                    dirty = true;
                }
                dirty |= (g.held_persist.is_some() && below) || g.wants_ready();
            }
        }
        if !writes.is_empty() {
            lock(&self.inner.inbox).writes.extend(writes);
            dirty = true;
        }
        if dirty {
            self.mark_dirty(cell.id);
        }
        // Groups that held back their persisted mark go on once the node's
        // apply threads are back under the bound.
        if self.inner.queued.load(Ordering::Acquire) <= self.inner.cfg.apply_queue_bytes {
            let held = std::mem::take(&mut *lock(&self.inner.held));
            if !held.is_empty() {
                lock(&self.inner.inbox).dirty.extend(held);
                self.inner.wake.notify_one();
            }
        }
        let again = {
            let mut q = lock(&cell.aq);
            let again = !q.entries.is_empty() && !q.closed && q.hold == 0 && !self.is_closed();
            if !again {
                q.scheduled = false;
            }
            again
        };
        if again {
            self.schedule(cell);
        }
    }

    /// After entries were applied up to `g.applied`: raft-rs learns it, reads
    /// waiting on it are answered, progress is published, and a volatile
    /// machine's snapshot or one raft-rs asked for is taken. `machine_idle`:
    /// nothing is being applied to the machine (its lock is free but for
    /// moments); otherwise the apply thread does these after its batch.
    fn settle(
        &self,
        cell: &Arc<Cell>,
        g: &mut Group,
        machine_idle: bool,
        writes: &mut Vec<GroupWrite>,
    ) -> Result<(), RaftError> {
        let applied = g.applied;
        if g.raw.raft.raft_log.applied < applied {
            g.raw.advance_apply_to(applied);
        }
        cell.progress.set(g.raw.raft.raft_log.committed, applied);
        if !machine_idle {
            return Ok(());
        }
        let reads = g.waiting.iter().any(|(i, _)| *i <= applied);
        let volatile =
            !g.durable && applied >= g.raw.store().snapshot_index() + self.inner.cfg.compact_after;
        let wanted = g.raw.store().take_wanted();
        if !reads && !volatile && !wanted {
            return Ok(());
        }
        if reads {
            answer_waiting(cell, g);
        }
        if !volatile && !wanted {
            return Ok(());
        }
        let m = lock(&cell.m);
        // Volatile state machines: keep a snapshot in the log and trim it.
        if volatile {
            let snap = make_snapshot(g, &m)?;
            g.raw.mut_store().checkpoint(snap.clone());
            writes.push(GroupWrite {
                group: g.id,
                snapshot: Some(SnapshotWrite::Checkpoint(snap)),
                ..GroupWrite::default()
            });
        }
        if wanted {
            if let Some(ex) = g
                .exporter
                .clone()
                .filter(|_| self.inner.cfg.snapshot_off_driver)
            {
                drop(m);
                self.start_build(g.id, g, cell, ex);
            } else {
                let snap = make_snapshot(g, &m)?;
                g.raw.mut_store().set_cached(snap);
            }
        }
        Ok(())
    }

    /// The group's and the machine's locks together, for a caller that
    /// fixes a point of the state (a snapshot build): if an apply thread
    /// holds the machine, no new batch starts and the caller waits for the
    /// running one without holding the group's lock (SE1091).
    fn lock_both<'a>(
        &self,
        cell: &'a Arc<Cell>,
    ) -> (MutexGuard<'a, Group>, MutexGuard<'a, Machine>) {
        let g = lock(&cell.g);
        match cell.m.try_lock() {
            Ok(m) => return (g, m),
            Err(std::sync::TryLockError::Poisoned(p)) => return (g, p.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => {}
        }
        bump(&self.inner.counters.apply_barrier_waits, 1);
        lock(&cell.aq).hold += 1;
        drop(g);
        while lock(&cell.aq).running {
            std::thread::sleep(Duration::from_millis(1));
        }
        let g = lock(&cell.g);
        let m = lock(&cell.m);
        let resume = {
            let mut q = lock(&cell.aq);
            q.hold -= 1;
            let r = q.hold == 0 && !q.entries.is_empty() && !q.scheduled && !q.closed;
            if r {
                q.scheduled = true;
            }
            r
        };
        if resume {
            self.schedule(cell);
        }
        (g, m)
    }

    /// The log store's housekeeping ([`LogStore::maintain`]: files the log
    /// no longer needs are deleted) every ten seconds, on a thread of its
    /// own, until the node closes. Simulations drive [`Node::run`] without
    /// it.
    fn start_maintenance(&self) -> Option<std::thread::JoinHandle<()>> {
        let node = self.clone();
        let spawned = std::thread::Builder::new()
            .name(format!("sprig-raft-maint-{}", self.inner.id))
            .spawn(move || {
                let mut last = node.stats();
                loop {
                    for _ in 0..100 {
                        if node.is_closed() {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(100));
                        node.inner.watch.check(node.inner.id);
                    }
                    // The store's housekeeping runs on a thread of its own:
                    // a long purge (minutes, rewriting what old files still
                    // hold) must not stop the stuck-turn checks (SE1160).
                    let began = Instant::now();
                    let store = Arc::clone(&node.inner.store);
                    match std::thread::Builder::new()
                        .name(format!("sprig-raft-purge-{}", node.inner.id))
                        .spawn(move || store.maintain())
                    {
                        Ok(h) => {
                            while !h.is_finished() {
                                if node.is_closed() {
                                    return;
                                }
                                std::thread::sleep(Duration::from_millis(100));
                                node.inner.watch.check(node.inner.id);
                            }
                            let _ = h.join();
                        }
                        Err(_) => node.inner.store.maintain(),
                    }
                    let took = began.elapsed();
                    if took >= SLOW_MAINTAIN {
                        tracing::warn!(
                            node = node.inner.id,
                            took_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX),
                            "raft log: housekeeping (purging old log files) was slow"
                        );
                    }
                    let now = node.stats();
                    if now.writes != last.writes {
                        let syncs = now.syncs - last.syncs;
                        tracing::debug!(
                            node = node.inner.id,
                            writes = now.writes - last.writes,
                            syncs,
                            sync_avg_us = (now.sync_micros - last.sync_micros) / syncs.max(1),
                            turns = now.turns - last.turns,
                            "raft log in the last 10 s"
                        );
                    }
                    last = now;
                }
            });
        match spawned {
            Ok(t) => Some(t),
            Err(e) => {
                tracing::warn!(node = self.inner.id, error = %e, "raft log housekeeping not started: trimmed log files stay on disk");
                None
            }
        }
    }

    fn has_work(&self) -> bool {
        let work = {
            let ib = lock(&self.inner.inbox);
            !ib.frames.is_empty()
                || !ib.dirty.is_empty()
                || !ib.writes.is_empty()
                || !ib.restored.is_empty()
        };
        work || self.persisted_waiting()
    }

    /// Starts the log writer thread ([`RaftConfig::log_writer_thread`]).
    fn start_writer(&self) -> std::io::Result<()> {
        let (tx, rx) = std::sync::mpsc::channel::<LogJob>();
        let node = self.clone();
        let t = std::thread::Builder::new()
            .name(format!("sprig-raft-log-{}", self.inner.id))
            .spawn(move || node.write_loop(&rx))?;
        *lock(&self.inner.writer.tx) = Some(tx);
        *lock(&self.inner.writer.thread) = Some(t);
        Ok(())
    }

    /// The log writer thread: writes jobs in order; jobs that queued up
    /// while the last write ran go out together, synced once.
    fn write_loop(&self, rx: &std::sync::mpsc::Receiver<LogJob>) {
        match self.inner.store.sync_pipeline() {
            0 => self.write_loop_serial(rx),
            depth => self.write_loop_pipelined(rx, depth),
        }
    }

    /// [`Node::write_loop`] with each write synced before the next begins.
    fn write_loop_serial(&self, rx: &std::sync::mpsc::Receiver<LogJob>) {
        while let Ok(first) = rx.recv() {
            let mut jobs = vec![first];
            while let Ok(j) = rx.try_recv() {
                jobs.push(j);
            }
            let sync = jobs.iter().any(|j| j.sync);
            let n = jobs.len();
            let batches: Vec<&WriteBatch> = jobs.iter().map(|j| &j.batch).collect();
            let began = Instant::now();
            if sync {
                self.inner.log_syncs.begin();
                sprig_common::diskpace::log_syncs().begin();
            }
            let res = match self.inner.store.write_all(&batches, sync) {
                Ok(()) => {
                    bump(&self.inner.counters.writes, n as u64);
                    Ok(())
                }
                Err((done, e)) => {
                    bump(&self.inner.counters.writes, done as u64);
                    Err(e)
                }
            };
            if sync {
                self.inner.log_syncs.end(began.elapsed());
                sprig_common::diskpace::log_syncs().end(began.elapsed());
            }
            if sync && res.is_ok() {
                bump(&self.inner.counters.syncs, 1);
                bump(&self.inner.counters.sync_micros, micros(began));
                self.note_slow_sync(began.elapsed());
            }
            let failed = res.is_err();
            {
                let mut st = lock(&self.inner.writer.state);
                match res {
                    Ok(()) => st.persisted = jobs[n - 1].seq,
                    Err(e) => st.failed = Some(e),
                }
            }
            self.inner.writer.cv.notify_all();
            self.inner.wake.notify_one();
            if failed {
                return;
            }
        }
    }

    /// [`Node::write_loop`] with syncs overlapped: this thread only writes
    /// ([`LogStore::write_unsynced`]), and up to `depth` sync workers each
    /// sync everything written before they begin
    /// ([`LogStore::sync_written`], which returns only once everything
    /// written before the call is durable). A write group counts as
    /// persisted once a sync call that began after it was written has
    /// returned and every group before it counts too, so the persisted
    /// mark moves in order over a durable prefix. While syncs run, the
    /// next writes go to the file.
    fn write_loop_pipelined(&self, rx: &std::sync::mpsc::Receiver<LogJob>, depth: usize) {
        let q = (Mutex::new(SyncQueue::default()), Condvar::new());
        std::thread::scope(|s| {
            let mut workers = 0;
            for i in 0..depth {
                let q = &q;
                let spawned = std::thread::Builder::new()
                    .name(format!("sprig-raft-sync-{}-{i}", self.inner.id))
                    .spawn_scoped(s, move || self.sync_worker(q));
                workers += usize::from(spawned.is_ok());
            }
            if workers == 0 {
                tracing::warn!(
                    node = self.inner.id,
                    "raft log: no sync worker started; each write is synced before the next"
                );
                self.write_loop_serial(rx);
                return;
            }
            while let Ok(first) = rx.recv() {
                if lock(&q.0).failed {
                    break;
                }
                let mut jobs = vec![first];
                while let Ok(j) = rx.try_recv() {
                    jobs.push(j);
                }
                let sync = jobs.iter().any(|j| j.sync);
                let n = jobs.len();
                let last = jobs[n - 1].seq;
                let batches: Vec<&WriteBatch> = jobs.iter().map(|j| &j.batch).collect();
                if let Err((done, e)) = self.inner.store.write_unsynced(&batches, sync) {
                    bump(&self.inner.counters.writes, done as u64);
                    self.writer_failed(e);
                    break;
                }
                bump(&self.inner.counters.writes, n as u64);
                let mut g = lock(&q.0);
                let wait = if sync { SyncWait::Sync } else { SyncWait::Done };
                g.groups.push_back((last, wait));
                self.publish_persisted(&mut g);
                drop(g);
                q.1.notify_all();
            }
            lock(&q.0).stop = true;
            q.1.notify_all();
        });
    }

    /// One sync worker of [`Node::write_loop_pipelined`].
    fn sync_worker(&self, q: &(Mutex<SyncQueue>, Condvar)) {
        let mut g = lock(&q.0);
        loop {
            if g.failed {
                return;
            }
            if g.groups.iter().any(|(_, w)| *w == SyncWait::Sync) {
                g.begun += 1;
                let id = g.begun;
                for (_, w) in &mut g.groups {
                    if *w == SyncWait::Sync {
                        *w = SyncWait::Syncing(id);
                    }
                }
                drop(g);
                let began = Instant::now();
                self.inner.log_syncs.begin();
                sprig_common::diskpace::log_syncs().begin();
                let res = self.inner.store.sync_written();
                self.inner.log_syncs.end(began.elapsed());
                sprig_common::diskpace::log_syncs().end(began.elapsed());
                g = lock(&q.0);
                match res {
                    Ok(()) => {
                        bump(&self.inner.counters.syncs, 1);
                        bump(&self.inner.counters.sync_micros, micros(began));
                        self.note_slow_sync(began.elapsed());
                        for (_, w) in &mut g.groups {
                            if *w == SyncWait::Syncing(id) {
                                *w = SyncWait::Done;
                            }
                        }
                        self.publish_persisted(&mut g);
                    }
                    Err(e) => {
                        g.failed = true;
                        self.writer_failed(e);
                    }
                }
                q.1.notify_all();
                continue;
            }
            if g.stop {
                return;
            }
            g = q.1.wait(g).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// A log sync that took [`SLOW_SYNC`] or longer is logged (at most every
    /// ten seconds per node): what waits for it (a follower's append and
    /// vote responses, proposals' commits here) waited as long (SE1160).
    fn note_slow_sync(&self, took: Duration) {
        lock(&self.inner.sync_times).note(self.inner.clock.now(), took);
        if took < SLOW_SYNC {
            return;
        }
        let mut last = lock(&self.inner.slow_sync_logged);
        if last.is_some_and(|t| t.elapsed() < Duration::from_secs(10)) {
            return;
        }
        *last = Some(Instant::now());
        tracing::warn!(
            node = self.inner.id,
            took_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX),
            "raft log: a sync was slow (a busy or shared disk); writes waiting for it waited as long"
        );
    }

    /// Moves the persisted mark over the done groups at the front.
    fn publish_persisted(&self, g: &mut SyncQueue) {
        let mut upto = None;
        while let Some(&(seq, SyncWait::Done)) = g.groups.front() {
            g.groups.pop_front();
            upto = Some(seq);
        }
        if let Some(seq) = upto {
            {
                let mut st = lock(&self.inner.writer.state);
                st.persisted = st.persisted.max(seq);
            }
            self.inner.writer.cv.notify_all();
            self.inner.wake.notify_one();
        }
    }

    /// A log write or sync failed: the loop stops the node.
    fn writer_failed(&self, e: RaftError) {
        lock(&self.inner.writer.state).failed = Some(e);
        self.inner.writer.cv.notify_all();
        self.inner.wake.notify_one();
    }

    /// Whether a write handed to the writer thread is done and waits for
    /// the loop.
    fn persisted_waiting(&self) -> bool {
        let st = lock(&self.inner.writer.state);
        st.failed.is_some()
            || lock(&self.inner.writer.in_flight)
                .front()
                .is_some_and(|f| f.seq <= st.persisted)
    }

    /// Blocks until the writer thread wrote job `seq` (or failed, or the
    /// node closed).
    fn wait_persisted(&self, seq: u64) {
        let mut st = lock(&self.inner.writer.state);
        while st.persisted < seq && st.failed.is_none() && !self.is_closed() {
            st = self
                .inner
                .writer
                .cv
                .wait_timeout(st, Duration::from_millis(100))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Step 4 for the writes the writer thread finished: groups created,
    /// messages that waited for durability sent, readies marked persisted.
    fn take_persisted(
        &self,
        now: Instant,
        writes: &mut Vec<GroupWrite>,
        dirty: &mut BTreeSet<GroupId>,
    ) -> Result<(), RaftError> {
        let persisted = {
            let st = lock(&self.inner.writer.state);
            if let Some(e) = &st.failed {
                return Err(e.clone());
            }
            st.persisted
        };
        loop {
            let f = {
                let mut q = lock(&self.inner.writer.in_flight);
                if q.front().is_some_and(|f| f.seq <= persisted) {
                    q.pop_front()
                } else {
                    None
                }
            };
            let Some(mut f) = f else { break };
            for s in f.created.drain(..) {
                s.set(Ok(()));
            }
            self.flush(&mut f.out, &mut BTreeMap::new(), now);
            for c in f.done {
                self.finish(c, writes, dirty)?;
            }
        }
        Ok(())
    }

    /// The driver loop. Returns after [`Node::close`].
    pub async fn run(&self) {
        let cfg = self.inner.cfg.clone();
        let start = self.inner.clock.now();
        let mut next_tick = start + cfg.tick;
        let mut next_live = start;
        let max_ticks = cfg.max_turn_ticks();
        // When the driver last said it fell behind (at most every 10 s).
        let mut warned: Option<Instant> = None;
        loop {
            if self.is_closed() {
                return;
            }
            let now = self.inner.clock.now();
            let due = next_tick.min(next_live);
            if due > now && !self.has_work() {
                tokio::select! {
                    biased;
                    () = self.inner.wake.notified() => {}
                    () = tokio::time::sleep(due - now) => {}
                }
            }
            if self.is_closed() {
                return;
            }
            let now = self.inner.clock.now();
            let mut ticks = 0u32;
            while next_tick <= now {
                ticks = ticks.saturating_add(1);
                next_tick += cfg.tick;
            }
            // Held up longer than a few ticks: the time is not counted
            // (RaftConfig::max_turn_ticks says why).
            if ticks > max_ticks {
                let late = ticks - max_ticks;
                bump(&self.inner.counters.late_ticks, u64::from(late));
                if warned
                    .is_none_or(|w| now.saturating_duration_since(w) >= Duration::from_secs(10))
                {
                    warned = Some(now);
                    tracing::warn!(
                        node = self.inner.id,
                        behind_ms =
                            u64::try_from((cfg.tick * ticks).as_millis()).unwrap_or(u64::MAX),
                        ticks_dropped = late,
                        "raft: the driver was held up (a long turn or a busy host); the lost time is not counted toward elections"
                    );
                }
                ticks = max_ticks;
            }
            self.inner
                .ticks
                .fetch_add(u64::from(ticks), Ordering::Relaxed);
            let live = next_live <= now;
            if live {
                next_live = now + cfg.liveness_interval;
            }
            // A clock that stood still since the last turn drops every
            // lease before this turn uses one (SE1821).
            self.watch_clock();
            let began = Instant::now();
            let turned = self.turn(now, ticks, live).await;
            self.inner.watch.end(self.inner.id);
            // A send put off for its log read goes on in the next turn,
            // not at the next tick (SE1532).
            if self.inner.send_reads.pending() {
                self.inner.wake.notify_one();
            }
            self.inner
                .counters
                .max_turn_micros
                .fetch_max(micros(began), Ordering::Relaxed);
            if let Err(e) = turned {
                tracing::error!(node = self.inner.id, error = %e, "raft driver stopped: the log store or a state machine failed");
                self.close();
                return;
            }
            // Tests: the turn's end held up (Node::stall_next_turn).
            let stall = self.inner.turn_stall_ms.swap(0, Ordering::Relaxed);
            if stall > 0 {
                std::thread::sleep(Duration::from_millis(stall));
            }
        }
    }

    // One pass over the inbox, the ticks and the readies; split into the
    // blocks that run with the host runtime entered.
    #[allow(clippy::too_many_lines)]
    async fn turn(&self, now: Instant, ticks: u32, live: bool) -> Result<(), RaftError> {
        bump(&self.inner.counters.turns, 1);
        if let Some(e) = lock(&self.inner.apply_failed).clone() {
            return Err(e);
        }
        // Tasks spawned from the turn's callbacks (state machines,
        // observers) go to the runtime the node was started from, never to
        // the driver's own: there they ran on this thread after the turn.
        // The gateway's catalog cache reloads a tenant after every applied
        // catalog write (SE608), and the reload's follower read waited up
        // to 5 s for a read barrier only this driver could answer (SE681:
        // the driver silent 5 s, a fresh 3-node stack's follower fenced,
        // 39110). The guard is entered only in blocks with no await, so
        // the turn stays `Send`.
        let host = lock(&self.inner.host).clone();
        let entered_pre = host.as_ref().map(tokio::runtime::Handle::enter);
        let Inbox {
            frames: mut decoded,
            frame_bytes: _,
            mut dirty,
            mut writes,
            mut created,
            restored,
        } = std::mem::take(&mut *lock(&self.inner.inbox));
        let w = &self.inner.watch;
        w.begin(decoded.len());
        *lock(&self.inner.apply_deadline) = self.inner.clock.now() + APPLY_BUDGET;
        let mut out: BTreeMap<NodeId, Vec<Item>> = BTreeMap::new();
        let mut early: BTreeMap<NodeId, Vec<Item>> = BTreeMap::new();
        let mut ctrl: BTreeMap<NodeId, Vec<Item>> = BTreeMap::new();
        let threaded = lock(&self.inner.writer.tx).is_some();
        if threaded {
            w.mark(Step::Persisted, 0);
            self.take_persisted(now, &mut writes, &mut dirty)?;
        }
        bump(&self.inner.counters.frames_received, decoded.len() as u64);
        w.mark(Step::Restored, 0);
        for r in restored {
            self.on_restored(r, &mut dirty);
        }
        // Sends put off last turn for their log reads (SE1532): raft-rs
        // makes them again now, within this turn's budget.
        for gid in self.inner.send_reads.next_turn() {
            if let Some(cell) = self.cell(gid) {
                let mut g = lock(&cell.g);
                for ctx in g.raw.mut_store().take_put_off() {
                    g.raw.on_entries_fetched(ctx);
                }
                dirty.insert(gid);
            }
        }
        w.mark(Step::Frames, 0);
        let superseded = coalesce_heartbeats(&mut decoded);
        if superseded > 0 {
            bump(&self.inner.counters.heartbeats_coalesced, superseded as u64);
        }
        for f in decoded {
            self.on_frame(f, now, &mut dirty, &mut out);
        }
        // Groups the frames created: their first state goes in this turn's
        // batch, ahead of anything the frames made them write.
        {
            let mut ib = lock(&self.inner.inbox);
            writes.append(&mut ib.writes);
            created.append(&mut ib.created);
            dirty.append(&mut ib.dirty);
        }
        if live {
            w.mark(Step::Liveness, 0);
            self.check_liveness(now, &mut dirty);
        }
        if ticks > 0 {
            w.mark(Step::Ticks, 0);
            self.tick_groups(ticks, &mut dirty, &mut ctrl);
        }
        if threaded {
            // What the frames answered doesn't wait for a log write.
            w.mark(Step::Flush, 0);
            self.flush(&mut out, &mut BTreeMap::new(), now);
        }
        drop(entered_pre);
        for pass in 0..8 {
            if dirty.is_empty() && writes.is_empty() {
                break;
            }
            // Out of apply time: what is left goes to the next turn, after
            // this one's messages and ticks.
            if pass > 0 && self.inner.clock.now() >= *lock(&self.inner.apply_deadline) {
                break;
            }
            let mut batch = WriteBatch {
                groups: std::mem::take(&mut writes),
            };
            self.drop_stale_checkpoints(&mut batch.groups);
            let mut need_sync = !batch.is_empty();
            let mut done = Vec::new();
            let entered = host.as_ref().map(tokio::runtime::Handle::enter);
            for gid in std::mem::take(&mut dirty) {
                w.mark(Step::Collect, gid);
                if let Some(cell) = self.cell(gid)
                    && let Some(c) =
                        self.collect(cell, &mut batch, &mut early, &mut out, &mut need_sync)
                {
                    done.push(c);
                }
            }
            // The leader's appends go out while its own sync runs.
            w.mark(Step::Flush, 0);
            self.flush(&mut early, &mut BTreeMap::new(), now);
            // Committed entries are applied (and their proposers answered)
            // before this pass's write: a ready's committed entries are
            // already durable here (raft-rs hands out only those at or
            // below the persisted index), so they need not wait a sync for
            // entries that came after them. A snapshot's group keeps the
            // old order: everything after its write.
            for c in &mut done {
                if c.snapshot_index.is_none() {
                    w.mark(Step::Apply, 0);
                    self.apply_committed(c, &mut writes)?;
                }
            }
            if threaded {
                w.mark(Step::HandOver, 0);
                self.hand_over(
                    now,
                    batch,
                    need_sync,
                    done,
                    &mut out,
                    &mut created,
                    &mut writes,
                    &mut dirty,
                )?;
                w.mark(Step::Flush, 0);
                self.flush(&mut BTreeMap::new(), &mut ctrl, now);
                // The next pass starts when the write is done (or new
                // work arrives): the loop doesn't wait for the sync.
                break;
            }
            drop(entered);
            w.mark(Step::WriteOnLoop, 0);
            if !self.write_on_loop(&batch, need_sync).await? {
                return Ok(());
            }
            let entered_post = host.as_ref().map(tokio::runtime::Handle::enter);
            for s in created.drain(..) {
                s.set(Ok(()));
            }
            self.flush(&mut out, &mut ctrl, now);
            w.mark(Step::Finish, 0);
            for c in done {
                self.finish(c, &mut writes, &mut dirty)?;
            }
            drop(entered_post);
        }
        let _entered = host.as_ref().map(tokio::runtime::Handle::enter);
        if !dirty.is_empty() || !writes.is_empty() {
            let mut ib = lock(&self.inner.inbox);
            ib.dirty.extend(dirty);
            ib.writes.extend(writes);
        }
        w.mark(Step::Flush, 0);
        if live {
            self.ping_peers(now, &mut out);
        }
        self.flush(&mut out, &mut ctrl, now);
        self.send_close_wants();
        for p in lock(&self.inner.peers).values_mut() {
            if let Some(&a) = p.acks.iter().max() {
                p.processed = Some(p.processed.map_or(a, |o| o.max(a)));
            }
            p.acks.clear();
        }
        if live {
            self.inner
                .snaps
                .expire(now, self.inner.cfg.snapshot_partial_ttl);
        }
        if self.files_on_driver() {
            self.snapshots_on_driver();
        }
        Ok(())
    }

    /// Drops from `writes` the checkpoint records below their group's
    /// snapshot point here: a trim queued while the driver installed a
    /// newer snapshot (the trim was decided before the install and queued
    /// after the turn took the inbox). Written after the installed
    /// snapshot's record, its record moved the log's snapshot point back
    /// below the entries the install left, and the log reopened with a
    /// hole after it (SE2202). A newer record is written, or queued
    /// after this one, for whatever moved the point past it.
    fn drop_stale_checkpoints(&self, writes: &mut Vec<GroupWrite>) {
        let mut dropped = false;
        for w in writes.iter_mut() {
            let Some(SnapshotWrite::Checkpoint(s)) = &w.snapshot else {
                continue;
            };
            let index = s.get_metadata().index;
            let Some(cell) = self.cell(w.group) else {
                continue;
            };
            let at = lock(&cell.g).raw.store().snapshot_index();
            if at > index {
                tracing::debug!(
                    group = w.group,
                    index,
                    snapshot = at,
                    "raft: a trim below the group's newer snapshot point is not written"
                );
                w.snapshot = None;
                dropped = true;
            }
        }
        if dropped {
            writes.retain(|w| {
                w.remove.is_some()
                    || w.snapshot.is_some()
                    || !w.entries.is_empty()
                    || w.hard_state.is_some()
            });
        }
    }

    /// Step 3 on the loop itself: writes the batch, synced if asked.
    /// False when the node closed during a simulated slow sync.
    async fn write_on_loop(&self, batch: &WriteBatch, need_sync: bool) -> Result<bool, RaftError> {
        if batch.is_empty() {
            return Ok(true);
        }
        let began = self.inner.clock.now();
        if need_sync {
            // A slow disk (simulation): a crash meanwhile loses the batch,
            // and nothing waiting on it was answered.
            let d = self.inner.store.sync_delay();
            if !d.is_zero() {
                tokio::time::sleep(d).await;
            }
            if self.is_closed() {
                return Ok(false);
            }
            bump(&self.inner.counters.syncs, 1);
        }
        self.inner.store.write(batch, need_sync)?;
        if need_sync {
            let took = self.inner.clock.now().saturating_duration_since(began);
            lock(&self.inner.sync_times).note(self.inner.clock.now(), took);
        }
        bump(&self.inner.counters.writes, 1);
        Ok(true)
    }

    /// Hands a pass's write to the writer thread. Readies whose writes are
    /// all done (nothing to write, nothing in flight) finish at once. A
    /// snapshot's group applies only after its write, as on the loop.
    #[allow(clippy::too_many_arguments)]
    fn hand_over(
        &self,
        now: Instant,
        batch: WriteBatch,
        need_sync: bool,
        done: Vec<Collected>,
        out: &mut BTreeMap<NodeId, Vec<Item>>,
        created: &mut Vec<Slot<Result<(), RaftError>>>,
        writes: &mut Vec<GroupWrite>,
        dirty: &mut BTreeSet<GroupId>,
    ) -> Result<(), RaftError> {
        let w = &self.inner.writer;
        let snapshot = done.iter().any(|c| c.snapshot_index.is_some());
        let seq = if batch.is_empty() {
            w.next.load(Ordering::Acquire)
        } else {
            let seq = w.next.fetch_add(1, Ordering::AcqRel) + 1;
            let sent = lock(&w.tx).as_ref().is_some_and(|tx| {
                tx.send(LogJob {
                    seq,
                    batch,
                    sync: need_sync,
                })
                .is_ok()
            });
            if !sent {
                return Err(RaftError::Closed);
            }
            seq
        };
        lock(&w.in_flight).push_back(InFlight {
            seq,
            done,
            out: std::mem::take(out),
            created: std::mem::take(created),
        });
        if snapshot {
            self.wait_persisted(seq);
        }
        self.take_persisted(now, writes, dirty)
    }

    #[allow(clippy::too_many_lines)] // one pass over a frame's items, kind by kind
    fn on_frame(
        &self,
        frame: Frame,
        now: Instant,
        dirty: &mut BTreeSet<GroupId>,
        out: &mut BTreeMap<NodeId, Vec<Item>>,
    ) {
        // A later frame of the sender's was stepped before this one: it
        // arrived out of order (or again).
        let mut overtaken = false;
        // The send time of the newest frame of this node's that the sender
        // had processed before it sent this one (SE2103).
        let lead_at: Option<Instant>;
        {
            let mut peers = lock(&self.inner.peers);
            let peer = peers.entry(frame.from).or_default();
            peer.last_heard = Some(now);
            peer.heard_tick = self.inner.ticks.load(Ordering::Relaxed);
            peer.alive = true;
            if peer.epoch_seen != frame.epoch {
                peer.epoch_seen = frame.epoch;
                peer.acks.clear();
                peer.processed = None;
            }
            // Frames of the snapshot sender (seq 0) carry nothing a lease
            // waits for.
            if frame.seq != 0 {
                peer.acks.push(frame.seq);
                overtaken = note_seq(&mut peer.newest_seq, frame.epoch, frame.seq);
            }
            // The newest frame of ours it processed before sending this one.
            let acked = if frame.ack_epoch == self.inner.epoch {
                frame.acks.iter().max().and_then(|a| peer.sent_time(*a))
            } else {
                None
            };
            // What its Raft messages here reflect, from (SE2103): only what
            // the frame acknowledges itself. A leader that can't show a
            // fresh quorum sends its frames without (`flush`).
            lead_at = acked;
        }
        // A restarted node votes for no one until a leader's lease it may
        // have supported before the crash has run out.
        let grace =
            now.saturating_duration_since(self.inner.started) < self.inner.cfg.min_election();
        let mut responded = Vec::new();
        // A leader message of the frame this replica didn't step (dropped,
        // or held for a restore off the driver) restarted no election
        // timer here: the frame is then not acknowledged (SE1581).
        let mut unstepped = false;
        // The groups and terms of the frame's Raft messages: once they are
        // stepped (or dropped), a newer term they brought no longer holds
        // the group's lease back (`note_newer_terms`, SE1823).
        let mut terms_seen: Vec<(GroupId, u64)> = Vec::new();
        let mut close_wants: Vec<(GroupId, u64)> = Vec::new();
        for it in frame.items {
            match it {
                Item::CloseWant { group, ts } => close_wants.push((group, ts)),
                Item::SnapChunk {
                    group,
                    id,
                    offset,
                    total,
                    data,
                } => {
                    let c = crate::snapfile::Chunk {
                        from: frame.from,
                        group,
                        id,
                        offset,
                        total,
                        data,
                        offer: None,
                    };
                    // Written by the receive thread, not here (SE1136); on
                    // the driver where snapshots are (the simulator).
                    let n = if self.chunks_threaded() {
                        self.inner.snaps.queue_chunk(c)
                    } else {
                        let (n, answer) = self.inner.snaps.receive(&c, self.inner.clock.now());
                        if let Some(a) = answer {
                            self.send_items(frame.from, vec![a]);
                        }
                        n
                    };
                    bump(&self.inner.counters.snapshot_bytes_received, n as u64);
                }
                Item::SnapOffer {
                    group,
                    snap,
                    hash,
                    start,
                    window,
                } => {
                    // Answered once the chunks before it are written: in
                    // order with them (SE1308).
                    let c = crate::snapfile::Chunk {
                        from: frame.from,
                        group,
                        id: snap.id,
                        offset: 0,
                        total: snap.total,
                        data: Vec::new(),
                        offer: Some((snap, hash, start, window)),
                    };
                    if self.chunks_threaded() {
                        self.inner.snaps.queue_chunk(c);
                    } else {
                        let a = self.inner.snaps.offer_with(
                            frame.from,
                            group,
                            (snap, hash, start),
                            window,
                            self.inner.clock.now(),
                        );
                        self.send_items(frame.from, vec![a]);
                    }
                }
                Item::SnapHave {
                    group,
                    snap,
                    offset,
                    kind,
                } => {
                    self.inner
                        .snaps
                        .answer(frame.from, group, snap, offset, kind);
                }
                Item::Raft(gid, sender_applied, m) => {
                    // A frame speaks for its sender only.
                    if m.from != frame.from {
                        continue;
                    }
                    if m.term > 0 {
                        terms_seen.push((gid, m.term));
                    }
                    let t = m.get_msg_type();
                    // A snapshot whose file didn't arrive whole is dropped:
                    // the leader sends it again after its retry window. Its
                    // chunks came before it; the receive thread writes what
                    // is left of them first (the last few, at most
                    // QUEUED_MAX bytes).
                    if t == MessageType::MsgSnapshot
                        && let Some((id, len)) =
                            crate::snapfile::parse_token(&m.get_snapshot().data)
                        && !(self
                            .inner
                            .snaps
                            .wait_written(gid, id, Duration::from_secs(5))
                            && self.inner.snaps.has(gid, id, len, Some(m.from)))
                    {
                        tracing::debug!(
                            group = gid,
                            id,
                            "raft: a snapshot arrived without its whole file; dropped"
                        );
                        unstepped = true;
                        continue;
                    }
                    if grace
                        && matches!(
                            t,
                            MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
                        )
                    {
                        continue;
                    }
                    // A leader transfer's `MsgTimeoutNow` overtaken by a later
                    // frame of its leader is dropped: the transfer may have
                    // ended since, and the leader's lease come back once this
                    // replica accepted an entry it appended after (SE1990).
                    // Acted on, it would campaign past that lease (SE1991).
                    if overtaken && t == MessageType::MsgTimeoutNow {
                        tracing::debug!(
                            group = gid,
                            from = m.from,
                            seq = frame.seq,
                            "raft: a leader transfer's MsgTimeoutNow came after a later frame of its leader: dropped"
                        );
                        continue;
                    }
                    let Some(cell) = self.cell_or_create(gid, &m, sender_applied) else {
                        unstepped |= leader_msg(t);
                        continue;
                    };
                    let mut g = lock(&cell.g);
                    // A group restoring a snapshot off the driver takes no
                    // message until that snapshot's own is stepped: its
                    // Raft state must stay the one the restore was checked
                    // against. The leader sends again what it misses.
                    if g.restoring.is_some() {
                        unstepped |= leader_msg(t);
                        continue;
                    }
                    if t == MessageType::MsgSnapshot && self.refuses_stale_snapshot(&g, &m) {
                        unstepped = true;
                        continue;
                    }
                    if matches!(
                        t,
                        MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
                    ) && refuses_vote_after_removal(&g, &m)
                    {
                        continue;
                    }
                    if t == MessageType::MsgSnapshot && self.start_restore(&cell, &mut g, &m) {
                        unstepped = true;
                        continue;
                    }
                    let response = matches!(
                        t,
                        MessageType::MsgHeartbeatResponse | MessageType::MsgAppendResponse
                    );
                    let credit = response
                        && m.term == g.raw.raft.term
                        && g.raw.raft.state == StateRole::Leader;
                    let mut m = m;
                    if t == MessageType::MsgTransferLeader
                        && g.raw.raft.state == StateRole::Leader
                        && m.from != self.inner.id
                        && self.declines_transfer(&g, m.from)
                    {
                        // A replica that lags (or needs a snapshot) asks for
                        // the leadership: it couldn't take over within an
                        // election timeout, and while a transfer runs every
                        // proposal is refused (SE826). Declined; it asks again
                        // later, once caught up.
                        continue;
                    }
                    if t == MessageType::MsgTransferLeader
                        && g.raw.raft.state == StateRole::Leader
                        && m.from != self.inner.id
                    {
                        // A follower asks for the leadership: as in
                        // `transfer_leader`, the lease ends first, so no
                        // lease read here overlaps the next leader's writes.
                        let last = g.raw.raft.raft_log.last_index();
                        g.lease.transfer_started(m.from, last);
                        g.unpublish_lease();
                        let term = g.raw.raft.term;
                        self.inner.observer.on_lease_end(gid, term, now);
                    }
                    self.repair_stale(&mut g, gid, &mut m, out);
                    let mark = lag_target(&m, sender_applied);
                    let _ = g.raw.step(m);
                    if let Some((term, target)) = mark {
                        note_lead_mark(&mut g, frame.from, term, target, lead_at);
                    }
                    self.note_timer_restart(&mut g);
                    self.check_role(&mut g);
                    // A trailing response must not wake a group its leader
                    // just quiesced; anything else does.
                    if !response || g.raw.has_ready() {
                        self.wake_group(&mut g);
                    }
                    if credit
                        && g.raw.raft.state == StateRole::Leader
                        && g.lease.term() == g.raw.raft.term
                    {
                        responded.push(gid);
                    }
                    dirty.insert(gid);
                }
                Item::Quiesce { group, term, index } => {
                    if let Some(cell) = self.cell(group) {
                        let mut g = lock(&cell.g);
                        let r = &g.raw.raft;
                        let holds = g.restoring.is_none()
                            && r.state == StateRole::Follower
                            && r.term == term
                            && r.leader_id == frame.from
                            && r.raft_log.last_index() == index;
                        if holds && g.marks.repeats(index, term) {
                            // A quiesced leader's repeat to its learners
                            // (SE2103): a lag mark only, whether or not the
                            // group woke here on its own since.
                            let applied = g.applied;
                            g.marks.quiesced(index, term, lead_at, applied);
                        } else if !g.quiesced && holds {
                            // The leader quiesces only with every entry through
                            // `index` committed and matched on every follower, so
                            // a follower whose log ends there in the leader's term
                            // holds the leader's entries: it may commit them now.
                            // Otherwise it would learn of the last commits only at
                            // the group's next activity, and apply them late.
                            if g.raw.raft.raft_log.committed < index {
                                g.raw.raft.raft_log.commit_to(index);
                                dirty.insert(group);
                            }
                            g.quiesced = true;
                            g.idle = 0;
                            let applied = g.applied;
                            g.marks.quiesced(index, term, lead_at, applied);
                            lock(&self.inner.active).remove(&group);
                        }
                    }
                }
            }
        }
        for (group, ts) in close_wants {
            let leads = self
                .cell(group)
                .is_some_and(|c| lock(&c.g).raw.raft.state == StateRole::Leader);
            if leads {
                self.inner.observer.on_close_want(group, ts);
            }
        }
        for (gid, term) in terms_seen {
            if let Some(cell) = self.cell(gid) {
                let _ = cell.inbound_term.compare_exchange(
                    term,
                    0,
                    Ordering::SeqCst,
                    Ordering::Relaxed,
                );
            }
        }
        if unstepped
            && frame.seq != 0
            && let Some(p) = lock(&self.inner.peers).get_mut(&frame.from)
        {
            p.acks.retain(|s| *s != frame.seq);
        }
        if frame.ack_epoch == self.inner.epoch && !frame.acks.is_empty() {
            for gid in responded {
                if let Some(cell) = self.cell(gid) {
                    lock(&cell.g).lease.on_ack(frame.from, &frame.acks);
                }
            }
        }
    }

    /// Handles a group's leader holding progress for an old incarnation of
    /// this replica (removed and re-added), from either side.
    fn repair_stale(
        &self,
        g: &mut Group,
        gid: GroupId,
        m: &mut Message,
        out: &mut BTreeMap<NodeId, Vec<Item>>,
    ) {
        // A heartbeat's commit is the leader's view of what this
        // replica holds. A replica removed and re-added can get
        // one meant for its old incarnation (a reply of the old
        // one arrived late), past its log: raft-rs would panic.
        // Not advancing the commit then is always safe; and the
        // leader is told this replica's real last index, as a
        // rejection it would otherwise never ask for.
        let last = g.raw.raft.raft_log.last_index();
        if m.get_msg_type() == MessageType::MsgHeartbeat && m.commit > last {
            let mut r = Message::default();
            r.set_msg_type(MessageType::MsgAppendResponse);
            r.to = m.from;
            r.from = self.inner.id;
            r.term = m.term;
            r.index = m.commit;
            r.reject = true;
            r.reject_hint = last;
            out.entry(m.from)
                .or_default()
                .push(Item::Raft(gid, g.applied, r));
            m.commit = g.raw.raft.raft_log.committed;
        }
        // The leader's side: a follower whose log ends below what
        // the leader thought it matched lost its log (a new
        // incarnation). Lowering `matched` is always safe; the
        // leader then probes and sends a snapshot.
        if m.get_msg_type() == MessageType::MsgAppendResponse
            && m.reject
            && g.raw.raft.state == StateRole::Leader
            && m.term == g.raw.raft.term
            && let Some(pr) = g.raw.raft.mut_prs().get_mut(m.from)
            && m.reject_hint < pr.matched
        {
            pr.matched = m.reject_hint;
            pr.become_probe();
        }
    }

    /// The group, created when a message from its leader arrives for a
    /// replica being added here.
    fn cell_or_create(&self, gid: GroupId, m: &Message, sender_applied: u64) -> Option<Arc<Cell>> {
        if let Some(c) = self.cell(gid) {
            return Some(c);
        }
        // A replica this node may not hold (its tenant's residency,
        // SE2101): nothing is created; its leader's messages are dropped.
        if let Some(admit) = &self.inner.cfg.admit
            && !admit.allows(gid)
        {
            return None;
        }
        if let Some(voters) = self.inner.cfg.start_voters(self.inner.id, gid)
            && !lock(&self.inner.tombstones).contains_key(&gid)
        {
            // A fixed membership (the cluster's, or the unit's placement):
            // every member starts the group the same way, whoever hears of
            // it first.
            if voters.is_empty() {
                return None;
            }
            return match self.try_create_group(gid, &voters)? {
                Ok(_) => self.cell(gid),
                Err(e) => {
                    tracing::warn!(group = gid, error = %e, "raft: could not create a group");
                    None
                }
            };
        }
        if !self.inner.cfg.auto_create || !leader_msg(m.get_msg_type()) {
            return None;
        }
        if let Some(t) = lock(&self.inner.tombstones).get(&gid).copied() {
            // Only a leader that applied this replica's removal (and so,
            // since it still sends here, re-added it later) may bring it
            // back; one that hasn't applied the removal yet must not.
            if sender_applied <= t {
                return None;
            }
        }
        // The tombstone (kept on disk until a snapshot is installed) stays
        // with the new replica as the point below which no snapshot fits.
        let removed_at = lock(&self.inner.tombstones).remove(&gid).unwrap_or(0);
        let sm = self.inner.machines.create(gid);
        match self.insert_group(
            gid,
            GroupStorage::default(),
            sm,
            0,
            0,
            0,
            ConfState::default(),
            None,
        ) {
            Ok(Some(c)) => {
                lock(&c.g).removed_at = removed_at;
                Some(c)
            }
            // A create_group elsewhere started it meanwhile (SE2200).
            Ok(None) => self.cell(gid),
            Err(e) => {
                tracing::warn!(group = gid, error = %e, "raft: could not create a replica");
                None
            }
        }
    }

    /// Says why a group's role changed where a unit's availability depends
    /// on it (SE1160): a leader that stepped down in its own term (raft-rs's
    /// quorum check) and a follower that stands for election name how long
    /// ago each other member's node was last heard from, in time and in this
    /// driver's ticks, so the log tells a quiet peer from a held-up driver.
    fn explain_role(&self, g: &Group, role: (u64, StateRole)) {
        let r = &g.raw.raft;
        let quorum_lost = g.role.1 == StateRole::Leader
            && role.1 != StateRole::Leader
            && role.0 == g.role.0
            && r.leader_id == raft::INVALID_ID;
        // With pre-vote on, an election timeout makes a follower a
        // pre-candidate; a transfer (or a campaign asked for) makes it a
        // candidate at once.
        let stands = g.role.1 == StateRole::Follower && role.1 == StateRole::PreCandidate;
        if !quorum_lost && !stands {
            return;
        }
        let now = self.inner.clock.now();
        let ticks = self.inner.ticks.load(Ordering::Relaxed);
        let mut heard = String::new();
        {
            let peers = lock(&self.inner.peers);
            for id in conf_ids(&r.prs().conf().to_conf_state()) {
                if id == self.inner.id {
                    continue;
                }
                let _ = match peers.get(&id).and_then(|p| p.last_heard.map(|t| (p, t))) {
                    Some((p, t)) => write!(
                        heard,
                        " {id}:{}ms/{}t",
                        now.saturating_duration_since(t).as_millis(),
                        ticks.saturating_sub(p.heard_tick)
                    ),
                    None => write!(heard, " {id}:never"),
                };
            }
        }
        if quorum_lost {
            tracing::warn!(
                group = g.id,
                term = role.0,
                last_heard = heard.trim_start(),
                "raft: a leader stepped down: it heard from no quorum within an election timeout"
            );
        } else {
            tracing::info!(
                group = g.id,
                term = role.0,
                role = ?role.1,
                last_heard = heard.trim_start(),
                "raft: a follower stands for election: it heard from no leader within its election timeout"
            );
        }
    }

    /// Notices role and term changes: leases, election timeouts, events.
    fn check_role(&self, g: &mut Group) {
        let role = (g.raw.raft.term, g.raw.raft.state);
        if role == g.role {
            return;
        }
        bump(&self.inner.counters.role_changes, 1);
        self.explain_role(g, role);
        let was_leader = g.role.1 == StateRole::Leader;
        if was_leader && role.1 != StateRole::Leader {
            g.timeout_now_at = None;
            g.transfer_hold = None;
            self.release_snapshot_file(g);
            // Stepped down in its own term with no successor known: it lost
            // touch with a majority (raft-rs's quorum check). Its proposals
            // that hadn't committed wait for no one here: they fail now with
            // an unknown outcome (a majority may hold them, and a later
            // leader may commit them), instead of waiting for the cut to
            // heal. A leader that steps down because it heard of a newer
            // term (an election, a transfer) keeps them: the new leader's
            // entries soon commit them or replace them, and they resolve as
            // applied or lost as before. Committed entries resolve as applied.
            if role.0 == g.role.0 && g.raw.raft.leader_id == raft::INVALID_ID {
                let committed = g.raw.raft.raft_log.committed;
                fail_pending(g, committed + 1, &RaftError::Unknown);
            }
        }
        if was_leader {
            self.inner
                .observer
                .on_lease_end(g.id, g.role.0, self.inner.clock.now());
        }
        g.role = role;
        g.unpublish_lease();
        self.reseed_timeout(&mut g.raw);
        let leader = role.1 == StateRole::Leader;
        if let Some(cell) = self.cell(g.id) {
            cell.lead_term
                .store(if leader { role.0 } else { 0 }, Ordering::SeqCst);
        }
        if leader {
            g.lease.reset(role.0);
        } else {
            g.lease.reset(0);
            fail_reads(
                g,
                &RaftError::NotLeader {
                    leader: known(g.raw.raft.leader_id),
                },
            );
        }
        if leader || was_leader {
            self.inner.observer.on_role(g.id, role.0, leader);
        }
        self.wake_group(g);
    }

    fn alive_peers(&self) -> BTreeSet<NodeId> {
        let mut s: BTreeSet<NodeId> = lock(&self.inner.peers)
            .iter()
            .filter(|(_, p)| p.alive)
            .map(|(id, _)| *id)
            .collect();
        s.insert(self.inner.id);
        s
    }

    /// How long a leader holds proposals back after a transfer's
    /// `MsgTimeoutNow` (SE2321): what an election takes at the recent sync
    /// time, while the election stretch is on; zero otherwise.
    fn transfer_hold_for(&self) -> Duration {
        if self
            .inner
            .counters
            .election_stretch_per_mille
            .load(Ordering::Relaxed)
            <= 1000
        {
            return Duration::ZERO;
        }
        let sync = lock(&self.inner.sync_times).recent(self.inner.clock.now());
        sync * stretch::SYNCS_PER_ELECTION
    }

    /// Tests: turns the election stretch off (or on again).
    #[cfg(test)]
    pub(crate) fn set_stretch_off(&self, off: bool) {
        self.inner.stretch_off.store(off, Ordering::Relaxed);
    }

    /// The election stretch now, per mille (SE2321): published in the
    /// node's stats, and logged (at most every 10 s) while it is on.
    fn election_stretch(&self) -> u64 {
        let now = self.inner.clock.now();
        let sync = lock(&self.inner.sync_times).recent(now);
        let timeout =
            self.inner.cfg.tick * u32::try_from(self.inner.cfg.election_ticks).unwrap_or(u32::MAX);
        let pm = stretch::per_mille(timeout, sync);
        #[cfg(test)]
        let pm = if self.inner.stretch_off.load(Ordering::Relaxed) {
            1000
        } else {
            pm
        };
        let was = self
            .inner
            .counters
            .election_stretch_per_mille
            .swap(pm, Ordering::Relaxed)
            .max(1000);
        if pm != was && (pm == 1000 || was == 1000) {
            let mut last = lock(&self.inner.stretch_logged);
            if pm == 1000
                || last.is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_secs(10))
            {
                *last = Some(now);
                if pm == 1000 {
                    tracing::info!(
                        node = self.inner.id,
                        "raft: log syncs are fast again: replicas wait the election timeout for their leader"
                    );
                } else {
                    tracing::info!(
                        node = self.inner.id,
                        stretch_per_mille = pm,
                        sync_ms = u64::try_from(sync.as_millis()).unwrap_or(u64::MAX),
                        election_timeout_ms =
                            u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                        "raft: log syncs are slow: replicas that aren't leading wait longer for their leader before standing for election"
                    );
                }
            }
        }
        pm
    }

    fn tick_groups(
        &self,
        ticks: u32,
        dirty: &mut BTreeSet<GroupId>,
        ctrl: &mut BTreeMap<NodeId, Vec<Item>>,
    ) {
        let alive = self.alive_peers();
        let turn = self.inner.counters.turns.load(Ordering::Relaxed);
        let stretch = self.election_stretch();
        let active: Vec<GroupId> = lock(&self.inner.active).iter().copied().collect();
        bump(
            &self.inner.counters.group_ticks,
            active.len() as u64 * u64::from(ticks),
        );
        for gid in active {
            let Some(cell) = self.cell(gid) else {
                lock(&self.inner.active).remove(&gid);
                continue;
            };
            let mut g = lock(&cell.g);
            if g.quiesced {
                lock(&self.inner.active).remove(&gid);
                continue;
            }
            // Frozen while a snapshot is restored off the driver: its
            // election timer doesn't run (it hears nothing meanwhile).
            if g.restoring.is_some() {
                continue;
            }
            // The turn's ticks passed before its frames were stepped (they
            // are stepped first: RaftConfig::max_turn_ticks). A replica that
            // heard from its leader in those frames (or granted a vote)
            // heard it now: counting the ticks after that would shorten the
            // election timeout it owes the leader's lease by up to
            // max_turn_ticks ticks, and it could vote while the lease it
            // supported still held (SE1580).
            let heard_now = g.raw.raft.state != StateRole::Leader && g.timer_turn == turn;
            // A replica that isn't leading waits longer while syncs are
            // slow (SE2321, `stretch`); from where its timer last restarted.
            if heard_now || g.raw.raft.election_elapsed < g.tick_seen {
                g.tick_carry = 0;
            }
            let counted = if heard_now {
                0
            } else if g.raw.raft.state == StateRole::Leader {
                ticks
            } else {
                let n = stretch::counted(ticks, stretch, &mut g.tick_carry);
                bump(&self.inner.counters.stretched_ticks, u64::from(ticks - n));
                n
            };
            for _ in 0..counted {
                g.raw.tick();
            }
            // What the next turn compares (a restart in between lowers it).
            g.tick_seen = g.raw.raft.election_elapsed;
            self.check_role(&mut g);
            if g.raw.raft.state == StateRole::Leader {
                let hold = self.transfer_hold_for();
                g.settle_transfers(self.inner.clock.now(), hold);
                self.retry_snapshots(&mut g, ticks);
                if self.can_quiesce(&g, &alive) {
                    g.idle += ticks;
                    if g.idle >= self.inner.cfg.quiesce_ticks {
                        let r = &g.raw.raft;
                        let (term, index) = (r.term, r.raft_log.last_index());
                        for (id, _) in r.prs().iter() {
                            if *id != self.inner.id {
                                ctrl.entry(*id).or_default().push(Item::Quiesce {
                                    group: gid,
                                    term,
                                    index,
                                });
                            }
                        }
                        g.quiesced = true;
                        g.idle = 0;
                        lock(&self.inner.active).remove(&gid);
                    }
                } else {
                    g.idle = 0;
                }
            }
            if g.raw.has_ready() {
                dirty.insert(gid);
            }
        }
    }

    /// Whether the leader declines `from`'s request for the leadership:
    /// `from` isn't being replicated to in step (probing, or waiting for a
    /// snapshot) or lags by more than [`TRANSFER_MAX_LAG`] entries. Counted
    /// in [`NodeStats::leadership_requests_declined`] and logged (SE826).
    /// A probing replica that holds every entry is not declined: in an idle
    /// group nothing is appended, so its progress stays `Probe` however
    /// long it has been caught up, and its requests were declined forever
    /// (a replacement's 300 s wait for unit 0's leadership, SE1130).
    fn declines_transfer(&self, g: &Group, from: NodeId) -> bool {
        let r = &g.raw.raft;
        let last = r.raft_log.last_index();
        let lagging = r.prs().get(from).is_none_or(|pr| match pr.state {
            ProgressState::Replicate => last.saturating_sub(pr.matched) > TRANSFER_MAX_LAG,
            ProgressState::Probe => pr.matched < last,
            ProgressState::Snapshot => true,
        });
        if lagging {
            bump(&self.inner.counters.leadership_requests_declined, 1);
            let pr = r.prs().get(from);
            tracing::debug!(
                group = g.id,
                from,
                matched = pr.map(|p| p.matched),
                last,
                state = ?pr.map(|p| p.state),
                "raft: a lagging replica asked for the leadership: declined"
            );
        }
        lagging
    }

    fn can_quiesce(&self, g: &Group, alive: &BTreeSet<NodeId>) -> bool {
        let r = &g.raw.raft;
        let last = r.raft_log.last_index();
        g.pending.is_empty()
            && g.reads.is_empty()
            && g.waiting.is_empty()
            && r.lead_transferee.is_none()
            && r.raft_log.committed == last
            && g.applied == last
            && !r.has_pending_conf()
            && g.applied_conf.voters_outgoing.is_empty()
            && r.prs()
                .iter()
                .all(|(id, pr)| *id == self.inner.id || (pr.matched == last && alive.contains(id)))
    }

    /// A follower that waited too long for a snapshot gets it again (the
    /// first one was lost or its install was cut short).
    fn retry_snapshots(&self, g: &mut Group, ticks: u32) {
        let waiting: Vec<NodeId> = g
            .raw
            .raft
            .prs()
            .iter()
            .filter(|(_, pr)| pr.state == ProgressState::Snapshot)
            .map(|(id, _)| *id)
            .collect();
        g.snap_wait.retain(|id, _| waiting.contains(id));
        // Every follower holds what the snapshot holds: its file can go.
        let needed = g.raw.store().cached_data().map(|(_, at)| at);
        let covered =
            needed.is_none_or(|at| g.raw.raft.prs().iter().all(|(_, pr)| pr.matched >= at));
        if waiting.is_empty() && covered {
            self.release_snapshot_file(g);
        }
        // A large snapshot takes longer to send and install: allow the time
        // to restore it at 20 MiB/s on top (a tick per 2 MiB at 100 ms
        // ticks), so it isn't declared lost and sent again while it is
        // still being restored.
        let per_tick = (self.inner.cfg.tick.as_secs_f64() * f64::from(20u32 << 20)).max(1.0);
        #[allow(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss
        )]
        let size_ticks =
            (g.raw.store().cached_len() as f64 / per_tick).min(f64::from(u32::MAX)) as u32;
        let limit = self
            .inner
            .cfg
            .snapshot_retry_ticks
            .saturating_add(size_ticks);
        for id in waiting {
            // Its chunks are still on their way: not lost.
            if self.inner.snaps.sending(id, g.id) {
                g.snap_wait.remove(&id);
                continue;
            }
            let w = g.snap_wait.entry(id).or_insert(0);
            *w += ticks;
            if *w >= limit {
                g.snap_wait.remove(&id);
                g.raw.report_snapshot(id, SnapshotStatus::Failure);
            }
        }
    }

    fn check_liveness(&self, now: Instant, dirty: &mut BTreeSet<GroupId>) {
        let cfg = &self.inner.cfg;
        let timeout = cfg.peer_timeout();
        // The same span in this driver's own ticks: a peer is down only
        // once both have passed, so a driver held up (its ticks capped per
        // turn) doesn't take its peers for dead while it couldn't listen.
        let timeout_ticks =
            u64::try_from(timeout.as_nanos() / cfg.tick.as_nanos().max(1)).unwrap_or(u64::MAX);
        let ticks = self.inner.ticks.load(Ordering::Relaxed);
        let mut died = Vec::new();
        {
            let mut peers = lock(&self.inner.peers);
            for (id, p) in peers.iter_mut() {
                let since = p.last_heard.unwrap_or(self.inner.started);
                let alive = now.saturating_duration_since(since) < timeout
                    || ticks.saturating_sub(p.heard_tick) < timeout_ticks;
                if p.alive && !alive {
                    died.push(*id);
                }
                p.alive = alive;
            }
        }
        if died.is_empty() {
            return;
        }
        let cells: Vec<Arc<Cell>> = self.read_groups().values().cloned().collect();
        for c in cells {
            let mut g = lock(&c.g);
            let r = &g.raw.raft;
            let leader = r.state == StateRole::Leader;
            let touched = died
                .iter()
                .any(|d| r.leader_id == *d || (leader && r.prs().get(*d).is_some()));
            if !touched {
                continue;
            }
            if leader {
                for d in &died {
                    if g.raw.raft.prs().get(*d).is_some() {
                        g.raw.report_unreachable(*d);
                    }
                }
            }
            self.wake_group(&mut g);
            dirty.insert(g.id);
        }
    }

    fn ping_peers(&self, now: Instant, out: &mut BTreeMap<NodeId, Vec<Item>>) {
        let every = self.inner.cfg.liveness_interval;
        for (id, p) in lock(&self.inner.peers).iter() {
            let due = p
                .last_sent
                .is_none_or(|t| now.saturating_duration_since(t) >= every);
            if due {
                out.entry(*id).or_default();
            }
        }
    }

    /// Step 2 for one group.
    #[allow(clippy::too_many_lines)] // one ready, part by part
    fn collect(
        &self,
        cell: Arc<Cell>,
        batch: &mut WriteBatch,
        early: &mut BTreeMap<NodeId, Vec<Item>>,
        out: &mut BTreeMap<NodeId, Vec<Item>>,
        need_sync: &mut bool,
    ) -> Option<Collected> {
        let mut g = lock(&cell.g);
        let gid = g.id;
        // A new group's starting record goes ahead of its first ready
        // (SE2200): what the ready adds lands in it or after it.
        if let Some(w) = g.start.take() {
            batch.groups.push(w);
            *need_sync = true;
        }
        let off = self.apply_off();
        // The apply thread caught up: raft-rs learns of the writes persisted
        // meanwhile and hands out committed entries again (SE1092).
        if let Some(n) = g.held_persist
            && !self.behind(&cell)
        {
            g.held_persist = None;
            lock(&self.inner.held).remove(&gid);
            g.raw.on_persist_ready(n);
        }
        if off && g.raw.snap().is_some_and(|s| !s.is_empty()) {
            // A snapshot replaces the machine's state: nothing may be queued
            // for it or being applied (SE1091). What is queued is below the
            // snapshot (raft-rs takes one only above its commit index); a
            // running batch finishes first, and its end marks the group
            // dirty.
            let mut q = lock(&cell.aq);
            let dropped = std::mem::take(&mut q.entries);
            let gone: u64 = dropped.iter().map(|e| e.data.len() as u64).sum();
            q.bytes = q.bytes.saturating_sub(gone);
            self.unqueue(gone);
            let (running, to) = (q.running, q.running_to);
            drop(q);
            g.queued_to = if running {
                to.max(g.applied)
            } else {
                g.applied
            };
            if running {
                bump(&self.inner.counters.apply_barrier_waits, 1);
                g.barrier_wait = true;
                return None;
            }
        }
        if !g.raw.has_ready() {
            let deferred = !g.deferred.is_empty() && !g.barrier_wait;
            if off && !g.waiting.is_empty() && Self::queue_idle(&cell) {
                // A read that found the machine busy (SE1090).
                answer_waiting(&cell, &mut g);
            }
            drop(g);
            if !deferred {
                // Reads may be waiting on an index applied meanwhile.
                return None;
            }
            // Entries an earlier turn had no time to apply.
            return Some(Collected {
                cell,
                number: 0,
                committed: Vec::new(),
                snapshot_index: None,
                removed: false,
                deferred_only: true,
            });
        }
        let mut rd = g.raw.ready();
        let mut snapshot_index = None;
        if !rd.snapshot().is_empty() {
            let mut snap = rd.snapshot().clone();
            let meta = snap.get_metadata().clone();
            let restored = match crate::snapfile::parse_token(&snap.data) {
                // Restored off the driver before its message was stepped.
                Some((id, _)) if g.prerestored == Some((id, meta.index)) => Ok(()),
                Some((id, len)) => {
                    self.inner.watch.mark(Step::RestoreFile, gid);
                    self.restore_file(&cell, gid, meta.index, id, len)
                }
                None => lock(&cell.m).sm.restore(meta.index, &snap.data),
            };
            g.prerestored = None;
            // A state machine that doesn't keep its own state across a
            // restart is rebuilt from the install's record: it holds the
            // state, not the file's token.
            let restored = restored.and_then(|()| {
                if !g.durable && crate::snapfile::parse_token(&snap.data).is_some() {
                    Ok(Some(lock(&cell.m).sm.snapshot()?))
                } else {
                    Ok(None)
                }
            });
            let state = match restored {
                Ok(state) => state,
                Err(e) => {
                    bump(&self.inner.counters.snapshot_restore_failures, 1);
                    tracing::error!(
                        group = gid,
                        index = meta.index,
                        error = %e,
                        "raft: snapshot restore failed; the replica keeps its log and waits for the snapshot again"
                    );
                    drop(rd);
                    self.refuse_snapshot(&mut g);
                    return None;
                }
            };
            if let Some(state) = state {
                snap.data = state.into();
            }
            g.raw.mut_store().install(&snap);
            // Entries deferred from an earlier turn are below the snapshot.
            g.deferred.clear();
            g.barrier_wait = false;
            g.applied = meta.index;
            g.applied_term = meta.term;
            g.applied_conf = meta.get_conf_state().clone();
            g.conf_index = meta.index;
            g.queued_to = meta.index;
            {
                let mut m = lock(&cell.m);
                m.applied = meta.index;
                m.applied_term = meta.term;
                m.skip_until = 0;
            }
            self.note_peers(&g.applied_conf);
            // The log was replaced: whatever this replica proposed may or
            // may not survive in the leader's log.
            fail_pending(&mut g, 0, &RaftError::Unknown);
            batch.group(gid).snapshot = Some(SnapshotWrite::Install(snap));
            *need_sync = true;
            snapshot_index = Some(meta.index);
        }
        let entries = rd.take_entries();
        if let Some(first) = entries.first().map(|e| e.index) {
            g.raw.mut_store().append(&entries);
            bump(&self.inner.counters.appended_bytes, payload_bytes(&entries));
            // Proposals another leader's entries replaced never commit.
            let mut lost = None;
            for p in &g.pending {
                if p.index >= first && g.raw.store().term_at(p.index) != Some(p.term) {
                    lost = Some(p.index);
                    break;
                }
            }
            if let Some(i) = lost {
                fail_pending(&mut g, i, &RaftError::Dropped);
            }
            if entries.iter().any(needs_sync) {
                *need_sync = true;
            }
            batch.group(gid).entries.extend(entries);
        }
        // Whether this ready changes the term or the vote: its messages then
        // all wait for the sync (a vote, or a term a reply speaks for, must
        // be durable before anyone hears of it).
        let mut new_vote = false;
        if let Some(hs) = rd.hs() {
            let old = g.raw.store().hard_state();
            if hs.term != old.term || hs.vote != old.vote {
                *need_sync = true;
                new_vote = true;
            }
            let hs = hs.clone();
            g.raw.mut_store().set_hard_state(hs.clone());
            batch.group(gid).hard_state = Some(hs);
        }
        // A leader transfer's `MsgTimeoutNow` can go out again while the
        // transfer runs, after entries appended since it started (raft-rs
        // sends one on each append response that finds the target caught
        // up; its own auto-leave of a joint configuration appends even
        // then). The target can act on the newest one until it has accepted
        // an entry appended after it, so the lease's fence moves up to the
        // log's end now. Every message raft-rs emits, from our calls or its
        // own step and tick, leaves through this ready, so both of its lists
        // are checked here rather than where a transfer is asked for
        // (SE2134; `sim_raft` seed 2,100,001,160: the fence stayed at the
        // transfer's start, the lease came back once the target accepted
        // the auto-leave entry, and the late `MsgTimeoutNow` elected it
        // inside that lease).
        let last = g.raw.raft.raft_log.last_index();
        let mut timeout_now = false;
        for m in rd.messages().iter().chain(rd.persisted_messages()) {
            if m.get_msg_type() == MessageType::MsgTimeoutNow {
                g.lease.transfer_started(m.to, last);
                timeout_now = true;
            }
        }
        if timeout_now {
            g.timeout_now_at = Some(self.inner.clock.now());
        }
        // A leader's appends and heartbeats may go before its own write is
        // durable (its entries count towards a quorum only once persisted
        // here); everything else (votes, responses) waits for the sync,
        // except a follower's heartbeat responses (SE1160). raft-rs hands
        // out every message of a follower's ready as one to send after its
        // write, but a heartbeat response says nothing the write makes
        // durable (as in etcd's raft, where only append and vote responses
        // wait): held behind a sync, a slow disk (0.3-1.4 s fsyncs on a
        // shared one under a bulk load) kept both followers' responses from
        // their leader past an election timeout, and raft-rs's quorum check
        // stepped a healthy leader down. One in a ready that changes the
        // term or the vote still waits.
        for m in rd.take_messages() {
            early
                .entry(m.to)
                .or_default()
                .push(Item::Raft(gid, g.applied, m));
        }
        for m in rd.take_persisted_messages() {
            let to = if !new_vote && m.get_msg_type() == MessageType::MsgHeartbeatResponse {
                &mut *early
            } else {
                &mut *out
            };
            to.entry(m.to)
                .or_default()
                .push(Item::Raft(gid, g.applied, m));
        }
        let committed = rd.take_committed_entries();
        // Written entries up to here may leave memory; later ones are
        // applied from memory, not read back (SE1752).
        let handed = committed
            .last()
            .map_or(g.raw.raft.raft_log.applied, |e| e.index);
        g.raw.mut_store().set_handed(handed);
        for rs in rd.take_read_states() {
            let mut b = [0u8; 8];
            let n = rs.request_ctx.len().min(8);
            b[..n].copy_from_slice(&rs.request_ctx[..n]);
            if let Some(req) = g.reads.remove(&u64::from_le_bytes(b)) {
                // The answer's round trip, even for a request its asker
                // stopped waiting for (SE2232): the next try waits for it.
                let rtt = req.sent.elapsed();
                g.read_rtt = Some(rtt);
                let leader = g.raw.raft.leader_id;
                if leader != raft::INVALID_ID {
                    lock(&self.inner.read_rtts).insert(leader, rtt);
                }
                g.waiting.push((rs.index, req));
            }
        }
        let number = rd.number();
        g.raw.advance_append_async(rd);
        self.check_role(&mut g);
        drop(g);
        Some(Collected {
            cell,
            number,
            committed,
            snapshot_index,
            removed: false,
            deferred_only: false,
        })
    }

    /// A snapshot this replica could not restore: nothing of the ready that
    /// carried it is kept (its entries, hard state and messages are
    /// dropped, as a crash before its write would). The group's Raft state
    /// starts over from its log as stored, which the snapshot never
    /// replaced, so the replica still needs one: its leader sends it again
    /// once the leader's retry window passes. The state machine may hold
    /// part of the failed restore; the next restore replaces the whole
    /// unit, and until then this replica is behind its leader, so no read
    /// is served from it.
    fn refuse_snapshot(&self, g: &mut Group) {
        if lock(&self.inner.writer.tx).is_some() {
            // Writes of this group's earlier readies finish first: the new
            // Raft state takes every entry its log holds as written.
            self.wait_persisted(self.inner.writer.next.load(Ordering::Acquire));
        }
        let storage = g.raw.store().clone();
        match RawNode::new(
            &self.raft_config(g.applied),
            storage,
            &crate::logger::for_group(&self.inner.logger, g.id),
        ) {
            Ok(mut raw) => {
                self.reseed_timeout(&mut raw);
                g.raw = raw;
            }
            Err(e) => {
                tracing::error!(group = g.id, error = %e, "raft: the group's state could not be rebuilt after a refused snapshot");
                return;
            }
        }
        // The new Raft state hands out again what this replica committed and
        // didn't apply; whatever an apply thread had of it was dropped with
        // the snapshot's ready (SE1091).
        g.held_persist = None;
        g.queued_to = g.applied;
        fail_pending(g, 0, &RaftError::Unknown);
        fail_reads(
            g,
            &RaftError::NotLeader {
                leader: known(g.raw.raft.leader_id),
            },
        );
        g.lease.reset(0);
        g.unpublish_lease();
        g.role = (g.raw.raft.term, g.raw.raft.state);
        g.snap_wait.clear();
        self.wake_group(g);
    }

    /// Once the log store holds this replica's removal from `gid`, the
    /// group's state machine drops what it kept of the group
    /// ([`crate::StateMachine::removed`]). Not before: a crash in between
    /// would bring the group back from its log over a state already
    /// dropped. Not when a new replica of the group started here meanwhile
    /// (it was added again).
    fn drop_state_when_durable(&self, gid: GroupId, cell: Arc<Cell>) {
        let slot = Slot::new();
        lock(&self.inner.inbox).created.push(slot.clone());
        self.mark_dirty(gid);
        let node = self.clone();
        // The answer, or none: within 120 s, and within a second of the
        // node closing (its writer finishes what it was handed; a slot the
        // closing driver took but never handed on gets no answer, and the
        // node, its machines and their engine must not be held for the rest
        // of the 120 s: SE1135).
        let wait = move |node: &Node| {
            let deadline = Instant::now() + Duration::from_secs(120);
            let mut closed_at = None;
            loop {
                if let Some(r) = slot.wait_timeout(Duration::from_millis(100)) {
                    return Some(r);
                }
                let now = Instant::now();
                if now >= deadline {
                    return None;
                }
                if node.is_closed()
                    && now.duration_since(*closed_at.get_or_insert(now)) >= Duration::from_secs(1)
                {
                    return None;
                }
            }
        };
        let spawned = std::thread::Builder::new()
            .name(format!("sprig-raft-drop-{gid}"))
            .spawn(move || match wait(&node) {
                Some(Ok(())) => {
                    // No new replica starts here while the old one's state
                    // goes: the group is marked as dropping (checked against
                    // the groups map under the same mutex a new replica's
                    // insert takes). No lock of the node is held while the
                    // state machine drops its state: that calls back into
                    // the node (a stream or change log's flush reads
                    // `Node::committed`, which takes `groups` for reading),
                    // and a read lock taken twice on one thread deadlocks
                    // once a writer (`drop_group`, a new group) queues
                    // between the two.
                    {
                        let mut dropping = lock(&node.inner.dropping);
                        if node.read_groups().contains_key(&gid) {
                            return;
                        }
                        dropping.insert(gid);
                    }
                    // A restore of this replica that is still running
                    // finishes first: its import would otherwise write the
                    // unit back after the state went.
                    let gate = lock(&cell.restore_gate);
                    {
                        let mut m = lock(&cell.m);
                        m.gone = true;
                        m.sm.removed();
                    }
                    drop(gate);
                    lock(&node.inner.dropping).remove(&gid);
                }
                other => {
                    tracing::warn!(group = gid, outcome = ?other.map(Result::err), "raft: a departed replica's state was kept (its removal wasn't confirmed durable)");
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(group = gid, error = %e, "raft: a departed replica's state was kept");
        }
    }

    /// Tests: every snapshot restore from a file first waits `d` (a large
    /// unit's ingest, without the disk).
    #[doc(hidden)]
    pub fn set_restore_delay(&self, d: Duration) {
        self.inner.restore_delay_ms.store(
            u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// Tests: this node's snapshot receive thread waits `d` before writing
    /// each chunk, as a disk slower than the leader's send rate would.
    #[doc(hidden)]
    pub fn set_snapshot_write_delay(&self, d: Duration) {
        self.inner.snaps.write_delay_ms.store(
            u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// Tests: the driver's next turn holds its thread for `d` at its end,
    /// as a long apply or a CPU-starved host would hold it.
    #[doc(hidden)]
    pub fn stall_next_turn(&self, d: Duration) {
        self.inner.turn_stall_ms.store(
            u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.inner.wake.notify_one();
    }

    /// Tests: holds back (`on`) or lets go of (`!on`) the apply of
    /// `group`'s committed entries on this replica, as a copy whose apply is
    /// cut off: entries still arrive, are stored and acknowledged, and wait
    /// in the group's apply queue, so its applied index stands still while
    /// the group goes on committing (SE2569's live test of a stale
    /// reference copy). Holds nest with a snapshot build's. Only with apply
    /// threads ([`RaftConfig::apply_off_driver`]); false when they are off,
    /// the group isn't here, or there is no hold to let go of.
    #[doc(hidden)]
    #[must_use]
    pub fn hold_apply(&self, group: GroupId, on: bool) -> bool {
        if !self.apply_off() {
            return false;
        }
        let Some(cell) = self.cell(group) else {
            return false;
        };
        let resume = {
            let mut q = lock(&cell.aq);
            if on {
                q.hold += 1;
                false
            } else if q.hold == 0 {
                return false;
            } else {
                q.hold -= 1;
                let r = q.hold == 0 && !q.entries.is_empty() && !q.scheduled && !q.closed;
                if r {
                    q.scheduled = true;
                }
                r
            }
        };
        if resume {
            self.schedule(&cell);
        }
        true
    }

    /// Tests: every snapshot built off the driver waits `d` after its
    /// file is written, before it is offered (a slow host after a large
    /// export, while the driver goes on turning).
    #[doc(hidden)]
    pub fn set_snapshot_offer_delay(&self, d: Duration) {
        self.inner.offer_delay_ms.store(
            u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    fn offer_delay(&self) {
        let ms = self.inner.offer_delay_ms.load(Ordering::Relaxed);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }

    fn restore_delay(&self) {
        let ms = self.inner.restore_delay_ms.load(Ordering::Relaxed);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }

    /// Whether raft-rs, in the group's state now, would install snapshot
    /// message `m` rather than ignore it: from a term it takes, above what
    /// this replica committed, not already in its log, with this replica in
    /// the snapshot's membership. Also: nothing committed here waits to be
    /// applied (the restore replaces the state those entries would change).
    /// Whether snapshot message `m` is refused because it predates this
    /// replica's removal from the group (SE1104). A replica created again
    /// after this node removed it at index `t` (its tombstone) takes no
    /// snapshot at or below `t`: one from before the removal carries a
    /// membership this node has since left (perhaps as a voter), and its
    /// state is older than what the earlier replica acknowledged. One
    /// between the removal and the re-add doesn't list this node, and
    /// raft-rs refuses it itself. The leader sends such snapshots no more
    /// (SE1103); this catches ones already on their way (a slow link,
    /// a deposed leader's) and ones from nodes that run an older build.
    ///
    /// The message is dropped, as a lost one would be (or one whose file
    /// didn't arrive): the leader goes on probing this replica, or sends
    /// its snapshot again after its retry window, and the snapshots it
    /// offers are at or above its last membership change, so past `t`.
    /// The file of the refused one, if any, goes now.
    fn refuses_stale_snapshot(&self, g: &Group, m: &Message) -> bool {
        let index = m.get_snapshot().get_metadata().index;
        if g.removed_at == 0 || index > g.removed_at {
            return false;
        }
        bump(&self.inner.counters.stale_snapshots_refused, 1);
        tracing::warn!(
            group = g.id,
            from = m.from,
            term = m.term,
            index,
            removed_at = g.removed_at,
            "raft: a snapshot from before this replica's removal was refused; its leader sends a newer one"
        );
        self.inner
            .observer
            .on_stale_snapshot_refused(g.id, index, g.removed_at);
        if let Some((id, len)) = crate::snapfile::parse_token(&m.get_snapshot().data)
            && let Some(file) = self.inner.snaps.take(g.id, id, len, Some(m.from))
        {
            crate::snapfile::retire(vec![file]);
        }
        true
    }

    fn would_install(&self, g: &Group, m: &Message) -> bool {
        let r = &g.raw.raft;
        let meta = m.get_snapshot().get_metadata();
        let cs = meta.get_conf_state();
        r.state != StateRole::Leader
            && m.term >= r.term
            && meta.index > r.raft_log.committed
            && r.raft_log.term(meta.index).ok() != Some(meta.term)
            && g.applied >= r.raft_log.committed
            && cs
                .get_voters()
                .iter()
                .chain(cs.get_learners())
                .chain(cs.get_voters_outgoing())
                .any(|id| *id == self.inner.id)
    }

    /// Starts restoring the state of snapshot message `m` (its file arrived
    /// whole) on a thread of its own, so the driver goes on with the node's
    /// other groups while a large unit is ingested. Until the restore ends
    /// the group is frozen (see [`Group::restoring`]); then the driver
    /// steps `m` and installs the snapshot without restoring it again
    /// ([`Node::on_restored`]). Returns false when the snapshot isn't one to
    /// restore that way (not a file, no off-driver restore for this state,
    /// or raft-rs wouldn't take it now): the driver steps `m` as before.
    fn start_restore(&self, cell: &Arc<Cell>, g: &mut Group, m: &Message) -> bool {
        if !self.inner.cfg.restore_off_driver {
            return false;
        }
        let Some((id, len)) = crate::snapfile::parse_token(&m.get_snapshot().data) else {
            return false;
        };
        if !self.would_install(g, m) {
            return false;
        }
        let Some(imp) = g.importer.clone() else {
            return false;
        };
        // Held from taking the received file to noting it as restored: an
        // offer of the same file answered on the receive thread meanwhile
        // finds it in neither place and starts it over (SE2135).
        let mut restoring = lock(&self.inner.snaps.restoring);
        let Some(mut inc) = self.inner.snaps.take(g.id, id, len, Some(m.from)) else {
            return false;
        };
        // A path of its own: the leader may send the same snapshot again
        // while it is restored, and its chunks go to the receiving path.
        let own = self
            .inner
            .snaps
            .dir
            .join(format!("in-restoring-{}-{id}.snap", g.id));
        if std::fs::rename(&inc.path, &own).is_err() {
            return false;
        }
        inc.path = own;
        let index = m.get_snapshot().get_metadata().index;
        g.restoring = Some((id, index));
        // An offer of this same file while it is restored is answered as
        // all here (SE1521): a long restore outlasts the leader's retry
        // window, and the leader's next try then sends nothing again.
        if let Some((snap, hash)) = inc.resume {
            restoring.insert(g.id, (inc.from, snap, hash));
        }
        drop(restoring);
        let (node, cell, msg, gid) = (self.clone(), Arc::clone(cell), m.clone(), g.id);
        let spawned = std::thread::Builder::new()
            .name(format!("sprig-raft-restore-{gid}"))
            .spawn(move || {
                // Held for the whole import: a departure meanwhile drops the
                // unit's state only after it.
                let gate = lock(&cell.restore_gate);
                let started = Instant::now();
                node.restore_delay();
                let outcome = node
                    .inner
                    .snaps
                    .open_file(&inc.path)
                    .map_err(|e| RaftError::Storage(format!("open a snapshot file: {e}")))
                    .and_then(|f| {
                        let mut r = std::io::BufReader::with_capacity(crate::snapfile::CHUNK, f);
                        imp.import(index, &mut r)
                    });
                tracing::info!(
                    group = gid,
                    index,
                    bytes = len,
                    ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    ok = outcome.is_ok(),
                    "raft: snapshot restored from its file off the driver"
                );
                drop(inc);
                drop(gate);
                lock(&node.inner.inbox).restored.push(Restored {
                    cell,
                    msg,
                    id,
                    index,
                    outcome,
                });
                node.inner.wake.notify_one();
            });
        if let Err(e) = spawned {
            tracing::warn!(group = gid, error = %e, "raft: a snapshot restore thread didn't start; the leader sends it again");
            g.restoring = None;
            lock(&self.inner.snaps.restoring).remove(&gid);
        }
        true
    }

    /// On the driver, after a restore thread finished: a failed restore is
    /// refused (nothing of it was stepped, so the group still needs the
    /// snapshot and its leader sends it again); a restored one has its
    /// message stepped now, and the ready that follows installs it.
    fn on_restored(&self, r: Restored, dirty: &mut BTreeSet<GroupId>) {
        let mut g = lock(&r.cell.g);
        let gid = g.id;
        let same = self.cell(gid).is_some_and(|c| Arc::ptr_eq(&c, &r.cell));
        if g.restoring != Some((r.id, r.index)) || !same {
            if r.outcome.is_ok() {
                tracing::warn!(
                    group = gid,
                    index = r.index,
                    "raft: a snapshot restored off the driver belongs to a replica that is gone"
                );
            }
            return;
        }
        g.restoring = None;
        // A restored file stays noted. The leader may still take this
        // replica for one that needs the snapshot (its retry window ran out
        // during the restore, and an answer this replica gave from its log
        // before the install reached it after the restore), and offer the
        // same file again just after the restore. Answered as all here,
        // nothing is sent again; before, that offer started the whole file
        // over (SE2135; engine_repl `a_long_restore_keeps_the_log_its_snapshot_needs`
        // under load). The group's next restore replaces the note; a failed
        // restore drops it, as the group needs the file again.
        if r.outcome.is_err() {
            lock(&self.inner.snaps.restoring).remove(&gid);
        }
        if let Err(e) = r.outcome {
            bump(&self.inner.counters.snapshot_restore_failures, 1);
            tracing::error!(
                group = gid,
                index = r.index,
                error = %e,
                "raft: snapshot restore failed; the replica keeps its log and waits for the snapshot again"
            );
            self.wake_group(&mut g);
            dirty.insert(gid);
            return;
        }
        if !self.would_install(&g, &r.msg) {
            // Nothing moved the group meanwhile, so this can't happen; the
            // state holds the snapshot while Raft doesn't know it, so the
            // leader's next snapshot (which replaces the whole unit) is
            // what puts them back in step.
            bump(&self.inner.counters.snapshot_restore_failures, 1);
            tracing::error!(
                group = gid,
                index = r.index,
                "raft: a snapshot restored off the driver no longer fits the group; waiting for another"
            );
            self.wake_group(&mut g);
            dirty.insert(gid);
            return;
        }
        // A copy the leader sent again meanwhile isn't needed any more.
        if let Some((_, len)) = crate::snapfile::parse_token(&r.msg.get_snapshot().data)
            && let Some(again) = self.inner.snaps.take(gid, r.id, len, Some(r.msg.from))
        {
            crate::snapfile::retire(vec![again]);
        }
        g.prerestored = Some((r.id, r.index));
        let _ = g.raw.step(r.msg);
        self.note_timer_restart(&mut g);
        self.check_role(&mut g);
        self.wake_group(&mut g);
        dirty.insert(gid);
    }

    /// Restores `g` from the complete snapshot file `id` (`len` bytes); the
    /// file goes afterwards, whatever the outcome.
    fn restore_file(
        &self,
        cell: &Cell,
        gid: GroupId,
        index: u64,
        id: u64,
        len: u64,
    ) -> Result<(), RaftError> {
        let Some(inc) = self.inner.snaps.take(gid, id, len, None) else {
            return Err(RaftError::Storage(
                "the snapshot's file is not here (any more)".into(),
            ));
        };
        let f = self
            .inner
            .snaps
            .open_file(&inc.path)
            .map_err(|e| RaftError::Storage(format!("open a snapshot file: {e}")))?;
        let mut r = std::io::BufReader::with_capacity(crate::snapfile::CHUNK, f);
        let started = Instant::now();
        self.restore_delay();
        let out = lock(&cell.m).sm.restore_from(index, &mut r);
        tracing::info!(
            group = gid,
            index,
            bytes = len,
            ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            ok = out.is_ok(),
            "raft: snapshot restored from its file"
        );
        out
    }

    /// Starts building `gid`'s snapshot off the driver thread, unless one
    /// is being built (or too many are: then it is asked for again later).
    fn start_build(
        &self,
        gid: GroupId,
        g: &Group,
        cell: &Arc<Cell>,
        ex: Arc<dyn crate::sm::SnapshotExporter>,
    ) {
        {
            let mut b = lock(&self.inner.snaps.building);
            if b.contains(&gid) {
                return;
            }
            if b.len() >= MAX_SNAPSHOT_BUILDS {
                g.raw.store().want();
                return;
            }
            b.insert(gid);
        }
        let node = self.clone();
        let cell = Arc::clone(cell);
        let id = self.inner.next_snapshot.fetch_add(1, Ordering::Relaxed);
        if self.files_on_driver() {
            // Built at the end of the turn, on the driver (the simulator).
            lock(&self.inner.driver_builds).push((gid, cell, ex, id));
            return;
        }
        let spawned = std::thread::Builder::new()
            .name(format!("sprig-raft-snap-{gid}"))
            .spawn(move || node.build_snapshot(gid, &cell, ex.as_ref(), id));
        if let Err(e) = spawned {
            lock(&self.inner.snaps.building).remove(&gid);
            g.raw.store().want();
            tracing::warn!(group = gid, error = %e, "raft: a snapshot build thread didn't start");
        }
    }

    /// The builder thread: the state's point is fixed under the group's
    /// lock, the state is written to a file, and the group offers it.
    fn build_snapshot(
        &self,
        gid: GroupId,
        cell: &Arc<Cell>,
        ex: &dyn crate::sm::SnapshotExporter,
        id: u64,
    ) {
        let started = Instant::now();
        let path = self.inner.snaps.out_path(gid, id);
        let built = self.write_snapshot_file(cell, ex, &path);
        self.offer_delay();
        // The group stays marked as building until the snapshot is offered
        // (or given up) under its lock below: cleared before, a driver turn
        // in between that found raft-rs's asks (made while this one was
        // built) started a second build of the whole unit at once, which
        // then replaced this one and trimmed the log past it while the
        // target was still restoring it (SE999's second 3.2 GB snapshot,
        // SE1140).
        let done_building = |g: &mut Group| {
            g.building_at = None;
            lock(&self.inner.snaps.building).remove(&gid);
        };
        let (meta, len, hash) = match built {
            Ok(x) => x,
            Err(e) => {
                crate::snapfile::remove(&path);
                tracing::warn!(group = gid, error = %e, "raft: a snapshot build failed; it is asked for again");
                if let Some(c) = self.cell(gid) {
                    let mut g = lock(&c.g);
                    done_building(&mut g);
                    g.raw.store().want();
                    drop(g);
                    self.mark_dirty(gid);
                } else {
                    lock(&self.inner.snaps.building).remove(&gid);
                }
                return;
            }
        };
        let file = Arc::new(crate::snapfile::SnapFile { path, len, hash });
        let same = self.cell(gid).is_some_and(|c| Arc::ptr_eq(&c, cell));
        if !same || self.is_closed() {
            done_building(&mut lock(&cell.g));
            return;
        }
        bump(&self.inner.counters.snapshots_built, 1);
        tracing::info!(
            group = gid,
            index = meta.index,
            bytes = len,
            ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "raft: snapshot built off the driver"
        );
        let mut snap = Snapshot::default();
        snap.data = crate::snapfile::token(id, len).into();
        snap.set_metadata(meta);
        let mut g = lock(&cell.g);
        // The snapshot held to send pins the log from now on. If the log
        // was trimmed past it meanwhile (the pin was let go, or this
        // replica stopped leading), it is stale: a replica couldn't catch
        // up from it, so it isn't offered.
        done_building(&mut g);
        if g.raw.store().snapshot_index() > snap.get_metadata().index {
            g.raw.store().want();
            drop(g);
            drop(file);
            self.mark_dirty(gid);
            return;
        }
        lock(&self.inner.snaps.outgoing).insert(gid, (id, file));
        g.snap_bytes = len;
        g.raw.mut_store().set_cached(snap);
        // raft-rs asked again each time it tried to send while the build
        // ran: those asks are answered by this snapshot. Left set, the next
        // apply started a second build of the whole unit right away (OCI:
        // a 28.9 GB build began the moment the previous one ended, while
        // that one was being sent). If this one doesn't do, raft-rs asks
        // again.
        let _ = g.raw.store().take_wanted();
        self.wake_group(&mut g);
        drop(g);
        self.mark_dirty(gid);
    }

    /// Writes `cell`'s state to `path` through `ex`, from a point fixed under
    /// the group's and the machine's locks (no batch is being applied, and
    /// none starts until the point is fixed, SE1091): the snapshot's
    /// metadata (the machine's applied index and term, the membership) and
    /// the file's length.
    fn write_snapshot_file(
        &self,
        cell: &Arc<Cell>,
        ex: &dyn crate::sm::SnapshotExporter,
        path: &std::path::Path,
    ) -> Result<(SnapshotMetadata, u64, u64), RaftError> {
        let io = |e: std::io::Error| RaftError::Storage(format!("a snapshot file: {e}"));
        // Sealed with the unit's tenant key when the node encrypts (SE2027).
        let (f, cipher) = self.inner.snaps.create_file(path, cell.id).map_err(io)?;
        // Paced and polite to the log's syncs (SE1522); counts its bytes for
        // the log pin (SE1520).
        let mut w = std::io::BufWriter::with_capacity(
            crate::snapfile::CHUNK,
            crate::snapfile::BuildWriter::new(
                crate::snapfile::SyncedFile::hashed(f).sealed(cipher),
                Arc::clone(&self.inner.log_syncs),
                Arc::clone(&cell.building_bytes),
                self.inner.snapshot_rate.load(Ordering::Relaxed),
            ),
        );
        let mut guard = Some(self.lock_both(cell));
        let mut meta = None;
        let r = ex.export(
            &mut || {
                if let Some((mut g, m)) = guard.take() {
                    let mut md = SnapshotMetadata::default();
                    md.index = m.applied;
                    md.term = m.applied_term;
                    md.set_conf_state(g.applied_conf.clone());
                    // Trims keep the log above this point from now on.
                    g.building_at = Some(m.applied);
                    meta = Some(md);
                }
            },
            &mut w,
        );
        drop(guard);
        r?;
        std::io::Write::flush(&mut w).map_err(io)?;
        w.get_mut().finish().map_err(io)?;
        let b = w.get_ref();
        let len = b.get_ref().plain_len().map_err(io)?;
        let hash = b.get_ref().fingerprint().unwrap_or(0);
        tracing::info!(
            bytes = len,
            yielded_ms = u64::try_from(b.pacer.yielded.as_millis()).unwrap_or(u64::MAX),
            slowed = b.pacer.slowed,
            rate_at_end = b.rate(),
            slowest_step_ms = u64::try_from(b.pacer.slowest_step.as_millis()).unwrap_or(u64::MAX),
            worst_log_delay_ms = u64::try_from(b.pacer.worst_delay.as_millis()).unwrap_or(u64::MAX),
            flush_waited_ms = u64::try_from(b.pacer.flush_waited.as_millis()).unwrap_or(u64::MAX),
            budget_held_bytes = b.pacer.budget_held,
            "raft: a snapshot build's pacing"
        );
        let meta =
            meta.ok_or_else(|| RaftError::Storage("the export never fixed its point".into()))?;
        Ok((meta, len, hash))
    }

    /// Queues the file of snapshot message `m` (a token) for the sender
    /// thread, which sends the file's chunks and then `m` to `to`.
    fn queue_transfer(&self, to: NodeId, gid: GroupId, applied: u64, m: Message) {
        let Some((id, _)) = crate::snapfile::parse_token(&m.get_snapshot().data) else {
            return;
        };
        let file = lock(&self.inner.snaps.outgoing)
            .get(&gid)
            .filter(|(i, _)| *i == id)
            .map(|(_, f)| Arc::clone(f));
        let Some(file) = file else {
            tracing::debug!(
                group = gid,
                id,
                to,
                "raft: a snapshot's file is gone; the leader asks again"
            );
            return;
        };
        let t = crate::snapfile::Transfer {
            to,
            group: gid,
            id,
            applied,
            msg: m,
            file,
        };
        // A peer with a pace of its own (another DC's, SE2102) gets the far
        // sender thread, unless the driver sends the files.
        if !self.files_on_driver() && self.peer_rate(to).is_some() {
            {
                let mut q = lock(&self.inner.snaps.queue);
                q.0.retain(|t| !(t.to == to && t.group == gid));
                q.1.insert((to, gid));
                let mut far = lock(&self.inner.snaps.far);
                far.retain(|t| !(t.to == to && t.group == gid));
                far.push_back(t);
            }
            self.inner.snaps.far_cv.notify_all();
            let mut s = lock(&self.inner.snaps.far_sender);
            if s.is_none() {
                let node = self.clone();
                match std::thread::Builder::new()
                    .name(format!("sprig-raft-snap-far-{}", self.inner.id))
                    .spawn(move || node.far_send_loop())
                {
                    Ok(h) => *s = Some(h),
                    Err(e) => {
                        tracing::warn!(error = %e, "raft: the far snapshot sender didn't start");
                    }
                }
            }
            return;
        }
        {
            let mut q = lock(&self.inner.snaps.queue);
            // A newer message for the same follower replaces one waiting.
            q.0.retain(|t| !(t.to == to && t.group == gid));
            lock(&self.inner.snaps.far).retain(|t| !(t.to == to && t.group == gid));
            q.0.push_back(t);
            q.1.insert((to, gid));
        }
        self.inner.snaps.cv.notify_all();
        if self.files_on_driver() {
            // Sent by the driver, a few chunks a turn.
            return;
        }
        let mut s = lock(&self.inner.snaps.sender);
        if s.is_none() {
            let node = self.clone();
            match std::thread::Builder::new()
                .name(format!("sprig-raft-snap-send-{}", self.inner.id))
                .spawn(move || node.send_loop())
            {
                Ok(h) => *s = Some(h),
                Err(e) => tracing::warn!(error = %e, "raft: the snapshot sender didn't start"),
            }
        }
    }

    /// Lets go of the snapshot file `g` offers once no follower waits for
    /// it and no transfer of it is queued: a large unit's file doesn't stay
    /// on disk after its copies caught up (a later need builds a new one).
    fn release_snapshot_file(&self, g: &mut Group) {
        let Some(id) = lock(&self.inner.snaps.outgoing).get(&g.id).map(|(i, _)| *i) else {
            return;
        };
        if lock(&self.inner.snaps.queue)
            .1
            .iter()
            .any(|(_, gr)| *gr == g.id)
        {
            return;
        }
        // The file goes off the driver (a large one's removal takes long).
        if let Some(file) = lock(&self.inner.snaps.outgoing).remove(&g.id) {
            crate::snapfile::drop_later(file);
        }
        if g.raw
            .store()
            .cached_data()
            .and_then(|(d, _)| crate::snapfile::parse_token(d))
            .is_some_and(|(i, _)| i == id)
        {
            g.raw.mut_store().clear_cached();
        }
    }

    /// Changes how many snapshot bytes a second this node sends at most,
    /// over all its transfers (0: no limit).
    pub fn set_snapshot_rate(&self, bytes_per_second: u64) {
        self.inner
            .snapshot_rate
            .store(bytes_per_second, Ordering::Relaxed);
    }

    /// Gives snapshots to some peers a pace of their own (SE2102): `f(p)`
    /// is `Some(bytes a second)` for a peer in another DC (0: no cap but
    /// the node's), `None` for the rest. Transfers to such peers go on a
    /// sender thread of their own, one at a time at that pace (and never
    /// above the node's rate), so a slow transfer to another DC never
    /// holds up re-replication within the DC. `None` (the default): every
    /// transfer on the one sender thread, as before.
    pub fn set_snapshot_peer_rate(&self, f: Option<PeerRate>) {
        *self
            .inner
            .snapshot_peer_rate
            .write()
            .unwrap_or_else(PoisonError::into_inner) = f;
    }

    /// Peer `to`'s own snapshot pace, if it has one.
    fn peer_rate(&self, to: NodeId) -> Option<u64> {
        self.inner
            .snapshot_peer_rate
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|f| f(to))
    }

    /// Whether a newer transfer for `to`'s copy of `group` waits, on
    /// either queue (the one being sent then stops).
    fn newer_transfer_waits(&self, to: NodeId, group: GroupId) -> bool {
        lock(&self.inner.snaps.queue)
            .0
            .iter()
            .any(|x| x.to == to && x.group == group)
            || lock(&self.inner.snaps.far)
                .iter()
                .any(|x| x.to == to && x.group == group)
    }

    /// The snapshot sender thread: one transfer at a time, paced.
    /// Starts the thread that writes received snapshot chunks, once.
    /// Whether it runs.
    fn start_receiver(&self) -> bool {
        let mut r = lock(&self.inner.snaps.receiver);
        if r.is_some() {
            return true;
        }
        let node = self.clone();
        match std::thread::Builder::new()
            .name(format!("sprig-raft-snap-recv-{}", self.inner.id))
            .spawn(move || {
                let now = || node.inner.clock.now();
                let reply = |to, it| node.send_items(to, vec![it]);
                node.inner.snaps.receive_loop(&now, &reply);
            }) {
            Ok(h) => {
                *r = Some(h);
                true
            }
            Err(e) => {
                tracing::warn!(error = %e, "raft: the snapshot receive thread didn't start; chunks are written on the driver");
                false
            }
        }
    }

    /// The far sender thread (SE2102): transfers to peers with a pace of
    /// their own, one at a time, each at its peer's pace.
    fn far_send_loop(&self) {
        loop {
            let t = {
                let mut q = lock(&self.inner.snaps.far);
                loop {
                    if self.is_closed() {
                        return;
                    }
                    if let Some(t) = q.pop_front() {
                        break t;
                    }
                    q = self
                        .inner
                        .snaps
                        .far_cv
                        .wait_timeout(q, Duration::from_millis(200))
                        .unwrap_or_else(PoisonError::into_inner)
                        .0;
                }
            };
            let mut pace = crate::snapfile::Pace::capped(self.peer_rate(t.to).unwrap_or(0));
            self.send_one(t, &mut pace);
        }
    }

    /// Sends transfer `t` to its end (sent, superseded or given up).
    fn send_one(&self, t: crate::snapfile::Transfer, pace: &mut crate::snapfile::Pace) {
        let mut s = self.new_sending(t);
        let sent = loop {
            match self.step_transfer(&mut s, usize::MAX, pace) {
                crate::snapfile::Stepped::Done(sent) => break sent,
                crate::snapfile::Stepped::Waiting => {
                    let a = lock(&self.inner.snaps.answers);
                    if !a.contains_key(&(s.t.to, s.t.group, s.t.id)) {
                        let _ = self
                            .inner
                            .snaps
                            .answers_cv
                            .wait_timeout(a, Duration::from_millis(20));
                    }
                }
                crate::snapfile::Stepped::Full => {
                    bump(&self.inner.counters.snapshot_window_waits, 1);
                    let a = lock(&self.inner.snaps.answers);
                    let _ = self
                        .inner
                        .snaps
                        .answers_cv
                        .wait_timeout(a, Duration::from_millis(5));
                }
                crate::snapfile::Stepped::Budget => {}
            }
        };
        self.end_sending(&mut s, sent);
    }

    fn send_loop(&self) {
        let mut pace = crate::snapfile::Pace::new();
        loop {
            let t = {
                let mut q = lock(&self.inner.snaps.queue);
                loop {
                    if self.is_closed() {
                        return;
                    }
                    if let Some(t) = q.0.pop_front() {
                        break t;
                    }
                    q = self
                        .inner
                        .snaps
                        .cv
                        .wait_timeout(q, Duration::from_millis(200))
                        .unwrap_or_else(PoisonError::into_inner)
                        .0;
                }
            };
            let mut s = self.new_sending(t);
            let sent = loop {
                match self.step_transfer(&mut s, usize::MAX, &mut pace) {
                    crate::snapfile::Stepped::Done(sent) => break sent,
                    crate::snapfile::Stepped::Waiting => {
                        // Until an answer comes (or a moment passes: the
                        // wait has a deadline, and the node may close).
                        let a = lock(&self.inner.snaps.answers);
                        if !a.contains_key(&(s.t.to, s.t.group, s.t.id)) {
                            let _ = self
                                .inner
                                .snaps
                                .answers_cv
                                .wait_timeout(a, Duration::from_millis(20));
                        }
                    }
                    crate::snapfile::Stepped::Full => {
                        // Its follower confirms what it wrote, or the
                        // transport sends what it queued (SE1528).
                        bump(&self.inner.counters.snapshot_window_waits, 1);
                        let a = lock(&self.inner.snaps.answers);
                        let _ = self
                            .inner
                            .snaps
                            .answers_cv
                            .wait_timeout(a, Duration::from_millis(5));
                    }
                    crate::snapfile::Stepped::Budget => {}
                }
            };
            self.end_sending(&mut s, sent);
        }
    }

    /// Whether the driver itself builds, sends and receives snapshot files
    /// ([`RaftConfig::snapshot_files_on_driver`]).
    fn files_on_driver(&self) -> bool {
        self.inner.cfg.snapshot_off_driver && self.inner.cfg.snapshot_files_on_driver
    }

    /// Whether received chunks (and offers) go to the receive thread.
    fn chunks_threaded(&self) -> bool {
        self.inner.cfg.snapshot_off_driver
            && !self.inner.cfg.snapshot_files_on_driver
            && self.start_receiver()
    }

    /// With [`RaftConfig::snapshot_files_on_driver`], at the end of a turn:
    /// the snapshots asked for are built, and the transfer being sent
    /// takes a few more chunks (or waits for its follower's answer).
    fn snapshots_on_driver(&self) {
        let builds = std::mem::take(&mut *lock(&self.inner.driver_builds));
        for (gid, cell, ex, id) in builds {
            self.build_snapshot(gid, &cell, ex.as_ref(), id);
        }
        let mut cur = lock(&self.inner.snaps.on_driver);
        let chunk = self.inner.cfg.snapshot_chunk_bytes.max(1) as u64;
        let mut budget = DRIVER_CHUNKS_PER_TURN;
        while budget > 0 {
            if cur.is_none() {
                let Some(t) = lock(&self.inner.snaps.queue).0.pop_front() else {
                    return;
                };
                *cur = Some((self.new_sending(t), crate::snapfile::Pace::new()));
            }
            let Some((s, pace)) = cur.as_mut() else {
                return;
            };
            let before = s.sent;
            let stepped = self.step_transfer(s, budget, pace);
            let used = usize::try_from((s.sent - before).div_ceil(chunk)).unwrap_or(budget);
            budget = budget.saturating_sub(used.max(1));
            let crate::snapfile::Stepped::Done(sent) = stepped else {
                if stepped == crate::snapfile::Stepped::Full {
                    bump(&self.inner.counters.snapshot_window_waits, 1);
                }
                return;
            };
            self.end_sending(s, sent);
            *cur = None;
        }
    }

    /// A transfer about to be sent.
    fn new_sending(&self, t: crate::snapfile::Transfer) -> crate::snapfile::Sending {
        let peer_epoch = lock(&self.inner.peers)
            .get(&t.to)
            .map_or(0, |p| p.epoch_seen);
        crate::snapfile::Sending::new(t, peer_epoch, self.inner.clock.now())
    }

    /// A transfer ended: logged, its memory given back, and its follower no
    /// longer counts as being sent to unless another transfer to it waits.
    fn end_sending(&self, s: &mut crate::snapfile::Sending, sent: bool) {
        Self::hold_snapshot_bytes(s, 0);
        let t = &s.t;
        tracing::info!(
            group = t.group,
            to = t.to,
            bytes = t.file.len,
            sent_bytes = s.sent,
            resumed = s.resumes,
            saved_bytes = s.saved,
            ms = u64::try_from(
                self.inner
                    .clock
                    .now()
                    .saturating_duration_since(s.started)
                    .as_millis()
            )
            .unwrap_or(u64::MAX),
            complete = sent,
            follower_confirms = s.confirms,
            confirmed_bytes = s.confirmed,
            peak_on_the_way_bytes = s.peak,
            window_waits = s.waits,
            probes = s.probes,
            "raft: snapshot sent in chunks"
        );
        lock(&self.inner.snaps.answers).remove(&(t.to, t.group, t.id));
        lock(&self.inner.snaps.written).remove(&(t.to, t.group, t.id));
        let mut q = lock(&self.inner.snaps.queue);
        if !q.0.iter().any(|x| x.to == t.to && x.group == t.group)
            && !lock(&self.inner.snaps.far)
                .iter()
                .any(|x| x.to == t.to && x.group == t.group)
        {
            q.1.remove(&(t.to, t.group));
        }
    }

    /// Whether this replica still leads `group` in the term of the
    /// snapshot message `m`.
    fn leads_for(&self, group: GroupId, m: &Message) -> bool {
        self.cell(group).is_some_and(|c| {
            let g = lock(&c.g);
            g.raw.raft.state == StateRole::Leader && g.raw.raft.term == m.term
        })
    }

    /// Moves transfer `s` on: its offer, then chunks (at most `budget`),
    /// then the check that every byte arrived and its message. Waits for
    /// nothing itself: [`crate::snapfile::Stepped::Waiting`] says it waits
    /// for its follower's answer (SE1308).
    #[allow(clippy::too_many_lines)]
    fn step_transfer(
        &self,
        s: &mut crate::snapfile::Sending,
        budget: usize,
        pace: &mut crate::snapfile::Pace,
    ) -> crate::snapfile::Stepped {
        use crate::snapfile::{Phase, Stepped};
        use std::io::{Read as _, Seek as _};
        let (to, group, len) = (s.t.to, s.t.group, s.t.file.len);
        if self.is_closed() || self.cell(group).is_none() {
            return Stepped::Done(false);
        }
        // A newer message for the same follower waits: this one stops.
        if self.newer_transfer_waits(to, group) {
            return Stepped::Done(false);
        }
        if s.phase == Phase::New {
            if lock(&self.inner.whole_peers).contains(&to) {
                return Stepped::Done(self.send_whole(&s.t, pace));
            }
            match self.inner.snaps.open_file(&s.t.file.path) {
                Ok(f) => s.file = Some(f),
                Err(_) => return Stepped::Done(false),
            }
            let now = self.inner.clock.now();
            if self.inner.cfg.snapshot_resume && self.inner.snaps.wants_offer(to, now) {
                self.offer_file(s, true);
                s.phase = Phase::Offered(now);
            } else {
                s.phase = Phase::Chunks;
            }
        }
        let snap = s.snap(self.inner.epoch);
        let now = self.inner.clock.now();
        // The follower's answers, oldest first: where its file stands.
        let mut at = None;
        for (who, offset, kind) in self.inner.snaps.take_answers(to, group, s.t.id) {
            if who == snap && offset <= len {
                at = Some(offset);
                if kind == crate::wire::HaveKind::Confirming {
                    s.confirms = true;
                }
            }
        }
        // What it holds: an answer says exactly; a confirmation says how
        // far it wrote of what was sent (SE1528).
        if let Some(offset) = at {
            if offset > s.confirmed {
                s.progressed = now;
                s.probes = 0;
            }
            // An answer to an ask that found nothing lost leaves what was
            // confirmed since; any other says exactly what is there.
            if s.probed_at.is_some_and(|x| offset >= x) {
                s.confirmed = s.confirmed.max(offset);
            } else {
                s.confirmed = offset;
            }
        }
        if let Some((who, offset)) = self.inner.snaps.take_written(to, group, s.t.id)
            && who == snap
            && offset > s.confirmed
            && offset <= s.off.max(at.unwrap_or(0))
        {
            s.confirmed = offset;
            s.progressed = now;
            s.probes = 0;
        }
        // A restarted follower holds nothing: offer the file again.
        let epoch_now = lock(&self.inner.peers).get(&to).map_or(0, |p| p.epoch_seen);
        if s.peer_epoch == 0 {
            s.peer_epoch = epoch_now;
        } else if epoch_now != 0 && epoch_now != s.peer_epoch {
            s.peer_epoch = epoch_now;
            if s.resumable {
                if !self.again(s, 0) {
                    return Stepped::Done(false);
                }
                return Stepped::Waiting;
            }
        }
        match s.phase {
            Phase::New => {}
            Phase::Offered(asked) => match at {
                Some(offset) => {
                    self.inner.snaps.offer_answered(to, true, now);
                    s.resumable = true;
                    s.phase = Phase::Chunks;
                    if offset > 0 {
                        self.resumed(s, offset);
                    }
                    s.off = offset;
                }
                None if now.saturating_duration_since(asked) < crate::snapfile::OFFER_WAIT => {
                    return Stepped::Waiting;
                }
                None => {
                    // No answer: a follower of an older build (it drops
                    // the offer), or one too busy. The whole file goes.
                    bump(&self.inner.counters.snapshot_offers_unanswered, 1);
                    self.inner.snaps.offer_answered(to, false, now);
                    tracing::info!(
                        group,
                        to,
                        bytes = len,
                        "raft: a snapshot offer went unanswered; the whole file goes"
                    );
                    s.phase = Phase::Chunks;
                    s.off = 0;
                }
            },
            Phase::Chunks => {
                if let Some(offset) = at {
                    // It answers (its answer to the offer came late, or it
                    // lost chunks): it keeps what it gets.
                    if !s.resumable {
                        s.resumable = true;
                        self.inner.snaps.offer_answered(to, true, now);
                    }
                    // The answer to an ask while the window was full
                    // (SE1528) that covers what was sent before the ask:
                    // nothing was lost, the chunks since are on their way.
                    let caught_up = s.probed_at.take().is_some_and(|x| offset >= x);
                    if !caught_up && offset != s.off && !self.again(s, offset) {
                        return Stepped::Done(false);
                    }
                }
            }
            Phase::Confirming(asked) => match at {
                Some(offset) if offset == len => {
                    self.send_bulk_items(to, vec![Item::Raft(group, s.t.applied, s.t.msg.clone())]);
                    return Stepped::Done(true);
                }
                Some(offset) => {
                    if !self.again(s, offset) {
                        return Stepped::Done(false);
                    }
                    if offset == 0 {
                        return Stepped::Waiting;
                    }
                }
                None if now.saturating_duration_since(asked) < crate::snapfile::CONFIRM_WAIT => {
                    return Stepped::Waiting;
                }
                None => {
                    // No word: the message goes; if the file isn't whole
                    // there, the follower drops it and the leader sends
                    // again after its retry window.
                    self.send_bulk_items(to, vec![Item::Raft(group, s.t.applied, s.t.msg.clone())]);
                    return Stepped::Done(true);
                }
            },
        }
        if matches!(s.phase, Phase::Offered(_)) {
            return Stepped::Waiting;
        }
        let chunk = self.inner.cfg.snapshot_chunk_bytes.max(1);
        let mut buf = vec![0u8; chunk.min(usize::try_from(len).unwrap_or(chunk)).max(1)];
        let off = s.off;
        if s.file
            .as_mut()
            .is_none_or(|f| f.seek(std::io::SeekFrom::Start(off)).is_err())
        {
            return Stepped::Done(false);
        }
        let mut left = budget;
        let window = self.inner.cfg.snapshot_window_bytes.max(chunk) as u64;
        while s.off < len {
            if left == 0 {
                return Stepped::Budget;
            }
            let n = usize::try_from((len - s.off).min(buf.len() as u64)).unwrap_or(0);
            // SE1528: at most the window on its way: sent and not confirmed
            // written by the follower, or queued in the transport unsent.
            let unconfirmed = if s.confirms {
                s.off.saturating_sub(s.confirmed)
            } else {
                0
            };
            let on_the_way = unconfirmed.max(self.inner.transport.bulk_queued(to) as u64);
            if on_the_way > 0 && on_the_way + n as u64 > window {
                return self.window_full(s, now);
            }
            if !Self::hold_snapshot_bytes(s, on_the_way + n as u64) {
                s.waits += 1;
                return Stepped::Full;
            }
            s.peak = s.peak.max(on_the_way + n as u64);
            self.inner
                .counters
                .snapshot_on_the_way_peak
                .fetch_max(s.peak, Ordering::Relaxed);
            left -= 1;
            if s.file
                .as_mut()
                .is_none_or(|f| f.read_exact(&mut buf[..n]).is_err())
            {
                return Stepped::Done(false);
            }
            pace.wait(n, self.inner.snapshot_rate.load(Ordering::Relaxed));
            self.send_bulk_items(
                to,
                vec![Item::SnapChunk {
                    group,
                    id: s.t.id,
                    offset: s.off,
                    total: len,
                    data: buf[..n].to_vec(),
                }],
            );
            bump(&self.inner.counters.snapshot_bytes_sent, n as u64);
            // The window had room: not stalled.
            s.progressed = self.inner.clock.now();
            s.probes = 0;
            s.off += n as u64;
            s.sent += n as u64;
            // A follower that lost chunks says where it stands: go back.
            if lock(&self.inner.snaps.answers).contains_key(&(to, group, s.t.id)) {
                return Stepped::Budget;
            }
            if self.is_closed() {
                return Stepped::Done(false);
            }
            if left > 0 && self.newer_transfer_waits(to, group) {
                return Stepped::Done(false);
            }
        }
        if s.resumable {
            // Every byte went: does the follower hold them all?
            self.offer_file(s, false);
            s.phase = Phase::Confirming(self.inner.clock.now());
            return Stepped::Waiting;
        }
        self.send_bulk_items(to, vec![Item::Raft(group, s.t.applied, s.t.msg.clone())]);
        Stepped::Done(true)
    }

    /// Transfer `s` has its window on the way (SE1528): it waits for its
    /// follower to confirm more, or for the transport to send what it
    /// queued. A follower that confirmed nothing for
    /// [`crate::snapfile::PROBE_AFTER`] is asked where it stands (the
    /// answer comes after the chunks before it are written: a chunk lost
    /// on the way makes the sender go back). After
    /// [`crate::snapfile::MAX_PROBES`] such seconds without room the
    /// transfer stops (its sender thread serves the others), and the leader
    /// sends it again after its retry window.
    fn window_full(
        &self,
        s: &mut crate::snapfile::Sending,
        now: Instant,
    ) -> crate::snapfile::Stepped {
        s.waits += 1;
        if now.saturating_duration_since(s.progressed) < crate::snapfile::PROBE_AFTER {
            return crate::snapfile::Stepped::Full;
        }
        if s.probes >= crate::snapfile::MAX_PROBES {
            tracing::info!(
                group = s.t.group,
                to = s.t.to,
                confirmed = s.confirmed,
                sent = s.off,
                queued = self.inner.transport.bulk_queued(s.t.to),
                "raft: a snapshot transfer's window stayed full (its follower confirms nothing, or takes nothing); its leader sends it again later"
            );
            return crate::snapfile::Stepped::Done(false);
        }
        s.probes += 1;
        s.progressed = now;
        if s.confirms {
            s.probed_at = Some(s.off);
            self.offer_file(s, false);
        }
        crate::snapfile::Stepped::Full
    }

    /// Charges the memory governor (class `raft_tail`) with `want` bytes for
    /// transfer `s`, what it has on its way plus the chunk it sends (SE1528;
    /// 0 gives everything back). False when the governor has no room: the
    /// sender waits for room, unless it holds nothing yet (the first chunk
    /// always goes, so a transfer moves on under pressure, a chunk at a
    /// time).
    fn hold_snapshot_bytes(s: &mut crate::snapfile::Sending, want: u64) -> bool {
        let Some(g) = sprig_common::memgov::global() else {
            return true;
        };
        let class = sprig_common::memgov::Class::RaftTail;
        if want > s.charged {
            let must = s.charged == 0;
            if !g.charge(class, want - s.charged, must) && !must {
                return false;
            }
            s.charged = want;
        } else if want < s.charged {
            g.discharge(class, s.charged - want);
            s.charged = want;
        }
        true
    }

    /// Sends transfer `s`'s offer (`start`: begin or resume the file; not:
    /// ask what arrived).
    fn offer_file(&self, s: &crate::snapfile::Sending, start: bool) {
        self.send_bulk_items(
            s.t.to,
            vec![Item::SnapOffer {
                group: s.t.group,
                snap: s.snap(self.inner.epoch),
                hash: s.t.file.hash,
                start,
                window: self
                    .inner
                    .cfg
                    .snapshot_window_bytes
                    .max(self.inner.cfg.snapshot_chunk_bytes) as u64,
            }],
        );
    }

    /// Transfer `s` goes on from `offset`, where its follower stands: back
    /// after lost chunks, ahead past what it holds, or (0) from the start,
    /// offered again so the follower begins the file anew. False when it
    /// went on that way too often or this replica no longer leads.
    fn again(&self, s: &mut crate::snapfile::Sending, offset: u64) -> bool {
        s.resumes += 1;
        if s.resumes > crate::snapfile::MAX_RESUMES {
            tracing::info!(
                group = s.t.group,
                to = s.t.to,
                "raft: a snapshot transfer went back too often; its leader sends it again later"
            );
            return false;
        }
        if offset == 0 {
            if !self.leads_for(s.t.group, &s.t.msg) {
                return false;
            }
            self.offer_file(s, true);
            s.phase = crate::snapfile::Phase::Offered(self.inner.clock.now());
            s.off = 0;
            s.confirmed = 0;
            return true;
        }
        if offset < s.off {
            self.resumed(s, offset);
        }
        s.off = offset;
        s.confirmed = offset;
        s.phase = crate::snapfile::Phase::Chunks;
        true
    }

    /// Counts and logs a transfer going on from the `offset` bytes its
    /// follower holds.
    fn resumed(&self, s: &mut crate::snapfile::Sending, offset: u64) {
        s.saved += offset;
        bump(&self.inner.counters.snapshot_transfers_resumed, 1);
        bump(&self.inner.counters.snapshot_bytes_resumed, offset);
        self.inner
            .observer
            .on_snapshot_resumed(s.t.group, s.t.to, offset, s.t.file.len);
        tracing::info!(
            group = s.t.group,
            to = s.t.to,
            offset,
            bytes = s.t.file.len,
            "raft: a snapshot transfer goes on from the bytes its follower holds"
        );
    }

    /// The peers that get snapshots whole, inside their message (nodes of
    /// an older build that can't take chunks); every other peer gets them
    /// in chunks. Set by whoever knows the peers' builds (the gateway, from
    /// the node registry) and changed whenever they change.
    pub fn set_whole_snapshot_peers(&self, peers: impl IntoIterator<Item = NodeId>) {
        let new: BTreeSet<NodeId> = peers.into_iter().collect();
        let mut cur = lock(&self.inner.whole_peers);
        if *cur != new {
            tracing::info!(node = self.inner.id, peers = ?new, "raft: peers that get snapshots whole, not in chunks");
            *cur = new;
        }
    }

    /// Sends `t`'s file inside its message, as builds before chunked
    /// snapshots took them (see [`Node::set_whole_snapshot_peers`]): one
    /// frame, so at most the transport's frame size. False when the file
    /// can't be read or is too large for one frame.
    fn send_whole(&self, t: &crate::snapfile::Transfer, pace: &mut crate::snapfile::Pace) -> bool {
        let len = usize::try_from(t.file.len).unwrap_or(usize::MAX);
        // The message's other fields and the frame's header fit in 1 MiB.
        if len > crate::transport::tcp::MAX_FRAME - crate::snapfile::CHUNK {
            tracing::warn!(
                group = t.group,
                to = t.to,
                bytes = t.file.len,
                "raft: a snapshot too large for one frame can't go to a node of an older build; it catches up once upgraded"
            );
            return false;
        }
        let mut data = Vec::with_capacity(len);
        if self
            .inner
            .snaps
            .open_file(&t.file.path)
            .and_then(|mut f| std::io::Read::read_to_end(&mut f, &mut data))
            .is_err()
        {
            return false;
        }
        if data.len() != len {
            return false;
        }
        pace.wait(len, self.inner.snapshot_rate.load(Ordering::Relaxed));
        let mut msg = t.msg.clone();
        msg.mut_snapshot().data = data.into();
        self.send_bulk_items(t.to, vec![Item::Raft(t.group, t.applied, msg)]);
        bump(&self.inner.counters.snapshot_bytes_sent, len as u64);
        true
    }

    /// Sends `items` to `to` in a frame of their own (sequence 0: nothing
    /// in it renews a lease).
    fn send_items(&self, to: NodeId, items: Vec<Item>) {
        let ack_epoch = lock(&self.inner.peers).get(&to).map_or(0, |p| p.epoch_seen);
        let frame = Frame {
            from: self.inner.id,
            to,
            epoch: self.inner.epoch,
            seq: 0,
            ack_epoch,
            acks: Vec::new(),
            stamp: Some(self.frame_stamp()),
            items,
        };
        bump(&self.inner.counters.frames_sent, 1);
        self.inner.transport.send_frame(to, frame.encode_parts());
    }

    /// [`Node::send_items`] for a snapshot transfer's frames (its offers,
    /// chunks and message): the transport's bulk queue, which never holds
    /// up the group's Raft messages (SE1528).
    fn send_bulk_items(&self, to: NodeId, items: Vec<Item>) {
        let ack_epoch = lock(&self.inner.peers).get(&to).map_or(0, |p| p.epoch_seen);
        let frame = Frame {
            from: self.inner.id,
            to,
            epoch: self.inner.epoch,
            seq: 0,
            ack_epoch,
            acks: Vec::new(),
            stamp: Some(self.frame_stamp()),
            items,
        };
        bump(&self.inner.counters.frames_sent, 1);
        self.inner.transport.send_bulk(to, frame.encode_parts());
    }

    /// Step 4 for one group: after the write, the ready is persisted; a
    /// snapshot's group applies its committed entries only now.
    fn finish(
        &self,
        mut c: Collected,
        writes: &mut Vec<GroupWrite>,
        dirty: &mut BTreeSet<GroupId>,
    ) -> Result<(), RaftError> {
        // The group left this node while this write was in flight (a later
        // write's finish applied its removal, SE2705): nothing of it is
        // left to mark persisted. raft-rs would look up a removed leader's
        // own progress, gone with the change, and panic the driver.
        if lock(&c.cell.g).gone {
            return Ok(());
        }
        if c.snapshot_index.is_some() {
            {
                let mut g = lock(&c.cell.g);
                g.held_persist = None;
                g.raw.on_persist_ready(c.number);
                if let Some(i) = c.snapshot_index
                    && g.raw.raft.raft_log.applied < i
                {
                    g.raw.advance_apply_to(i);
                }
            }
            self.apply_committed(&mut c, writes)?;
        } else if !c.removed && !c.deferred_only {
            let mut g = lock(&c.cell.g);
            let behind = self.behind(&c.cell);
            let n = g.held_persist.map_or(c.number, |h| h.max(c.number));
            if behind {
                // The apply thread is far behind: raft-rs hands out no newer
                // committed entries until it catches up, so the entries
                // waiting in memory stay bounded (SE1092). Messages and ticks
                // go on.
                if g.held_persist.is_none() {
                    bump(&self.inner.counters.persist_holds, 1);
                }
                g.held_persist = Some(n);
                lock(&self.inner.held).insert(g.id);
                // Holding the persisted mark stops only entries not yet
                // persisted: a restarted node's log is persisted to its end,
                // so raft-rs would go on handing out its whole unapplied
                // stretch, a ready (64 MiB) per turn, into the apply queue
                // (1 GB and more at a gateway's start). Its readies carry at
                // most one committed entry until the queue is back under the
                // bound (SE1114).
                g.raw.raft.set_max_committed_size_per_ready(0);
            } else {
                g.held_persist = None;
                g.raw.on_persist_ready(n);
                g.raw
                    .raft
                    .set_max_committed_size_per_ready(self.inner.cfg.max_apply_bytes.max(1));
            }
        }
        if !c.removed {
            // Written entries past the tail leave memory (SE890).
            let tail = self.tail_bytes();
            let mut g = lock(&c.cell.g);
            let persisted = g.raw.raft.raft_log.persisted;
            let st = g.raw.mut_store();
            st.set_tail_bytes(tail);
            st.set_written(persisted);
        }
        if c.removed {
            return Ok(());
        }
        let g = lock(&c.cell.g);
        if g.wants_ready() || (!g.deferred.is_empty() && !g.barrier_wait) {
            dirty.insert(g.id);
        }
        Ok(())
    }

    /// Applies a ready's committed entries (they are durable here), answers
    /// reads waiting on them and handles this replica's removal. With apply
    /// threads (SE1090) the entries are handed to the group's thread
    /// instead; a membership change is a barrier: it applies here once the
    /// thread has applied everything before it (until then it and what
    /// follows wait in [`Group::deferred`]).
    #[allow(clippy::too_many_lines)] // the entries in order, kind by kind
    fn apply_committed(
        &self,
        c: &mut Collected,
        writes: &mut Vec<GroupWrite>,
    ) -> Result<(), RaftError> {
        let off = self.apply_off();
        let cell = Arc::clone(&c.cell);
        let mut g = lock(&cell.g);
        let gid = g.id;
        self.inner.watch.mark(Step::Apply, gid);
        let mut run: Vec<Entry> = Vec::new();
        let mut run_bytes = 0usize;
        let mut handoff: Vec<Entry> = Vec::new();
        let mut removed = None;
        let mut entries = std::mem::take(&mut g.deferred);
        entries.append(&mut c.committed);
        g.barrier_wait = false;
        let deadline = *lock(&self.inner.apply_deadline);
        let mut left = entries.into_iter();
        while let Some(e) = left.next() {
            if e.index <= g.applied.max(g.queued_to) {
                continue;
            }
            if is_conf(&e) {
                self.apply_run(&cell, &mut g, &mut run)?;
                if off {
                    self.enqueue(&cell, &mut g, &mut handoff);
                    if !Self::queue_idle(&cell) {
                        // raft-rs's `apply_conf_change` must see every entry
                        // before the change applied: it waits for the apply
                        // thread, whose last batch marks the group dirty.
                        bump(&self.inner.counters.apply_barrier_waits, 1);
                        g.deferred = std::iter::once(e).chain(left).collect();
                        g.barrier_wait = true;
                        break;
                    }
                }
                let cs = if e.get_entry_type() == EntryType::EntryConfChange {
                    ConfChange::parse_from_bytes(&e.data)
                        .map_err(|x| RaftError::Raft(x.to_string()))
                        .and_then(|cc| g.raw.apply_conf_change(&cc).map_err(RaftError::from))
                } else {
                    ConfChangeV2::parse_from_bytes(&e.data)
                        .map_err(|x| RaftError::Raft(x.to_string()))
                        .and_then(|cc| g.raw.apply_conf_change(&cc).map_err(RaftError::from))
                };
                match cs {
                    Ok(cs) => {
                        self.note_peers(&cs);
                        // Judged on the last change of the batch: a removal
                        // and a re-add can apply together.
                        removed = (!cs.voters.is_empty() && !in_conf(&cs, self.inner.id))
                            .then_some(e.index);
                        g.applied_conf = cs;
                        g.conf_index = e.index;
                        g.raw.mut_store().set_conf_floor(e.index);
                        // The next lease is judged on the new members.
                        g.unpublish_lease();
                    }
                    Err(x) => {
                        tracing::warn!(group = gid, error = %x, "raft: membership change not applied");
                    }
                }
                {
                    let mut m = lock(&cell.m);
                    if e.index > m.applied {
                        m.applied = e.index;
                        m.applied_term = e.term;
                    }
                }
                g.applied = e.index;
                g.applied_term = e.term;
                g.queued_to = g.queued_to.max(e.index);
                self.inner.observer.on_apply(gid, e.index, e.term);
                resolve(&mut g, e.index, e.term, true);
            } else if off && removed.is_none() {
                handoff.push(e);
            } else {
                // On the driver (no apply threads, or after this replica's
                // removal, whose batch applies whole here as before).
                run_bytes += e.data.len();
                run.push(e);
                if run_bytes >= APPLY_CHUNK {
                    self.apply_run(&cell, &mut g, &mut run)?;
                    run_bytes = 0;
                    // Out of time: the rest waits for the next turn.
                    if !off && removed.is_none() && self.inner.clock.now() >= deadline {
                        g.deferred = left.collect();
                        if !g.deferred.is_empty() {
                            bump(&self.inner.counters.applies_deferred, 1);
                        }
                        break;
                    }
                }
            }
        }
        self.apply_run(&cell, &mut g, &mut run)?;
        self.enqueue(&cell, &mut g, &mut handoff);
        if let Some(at) = removed {
            let applied = g.applied;
            if g.raw.raft.raft_log.applied < applied {
                g.raw.advance_apply_to(applied);
            }
            answer_waiting(&cell, &mut g);
            cell.progress.set(g.raw.raft.raft_log.committed, applied);
            lock(&cell.aq).closed = true;
            g.gone = true;
            self.drop_state_when_durable(gid, Arc::clone(&cell));
            self.inner.snaps.forget(gid);
            fail_pending(&mut g, 0, &RaftError::Unknown);
            fail_reads(&mut g, &RaftError::NoGroup(gid));
            for (_, r) in g.waiting.drain(..) {
                r.slot.set(Err(RaftError::NoGroup(gid)));
            }
            drop(g);
            self.write_groups().remove(&gid);
            lock(&self.inner.active).remove(&gid);
            lock(&self.inner.tombstones).insert(gid, at);
            writes.push(GroupWrite {
                group: gid,
                remove: Some(at),
                ..GroupWrite::default()
            });
            cell.progress.close();
            c.removed = true;
            return Ok(());
        }
        // With apply threads busy, what follows an apply (reads, snapshots)
        // is the thread's to do after its batch.
        let free = !off || Self::queue_idle(&cell);
        self.settle(&cell, &mut g, free, writes)
    }

    /// Applies `run` (committed entries in order) to the machine on the
    /// caller's thread and publishes them.
    fn apply_run(&self, cell: &Cell, g: &mut Group, run: &mut Vec<Entry>) -> Result<(), RaftError> {
        if run.is_empty() {
            return Ok(());
        }
        {
            let mut m = lock(&cell.m);
            let skip = m.skip_until.max(m.applied);
            let data: Vec<Entry> = run
                .iter()
                .filter(|e| !e.data.is_empty() && e.index > skip)
                .cloned()
                .collect();
            if !data.is_empty() {
                self.inner.watch.applied(data.len(), payload_bytes(&data));
                m.sm.apply_owned(data)?;
            }
            if let Some(e) = run.last()
                && e.index > m.applied
            {
                m.applied = e.index;
                m.applied_term = e.term;
            }
        }
        let mut applied = Vec::with_capacity(run.len());
        for e in run.drain(..) {
            g.applied = e.index;
            g.applied_term = e.term;
            g.queued_to = g.queued_to.max(e.index);
            self.inner.observer.on_apply(g.id, e.index, e.term);
            applied.push((e.index, e.term));
        }
        resolve_run(g, &applied);
        Ok(())
    }

    /// Step 3's sends: one frame per destination node.
    fn flush(
        &self,
        out: &mut BTreeMap<NodeId, Vec<Item>>,
        ctrl: &mut BTreeMap<NodeId, Vec<Item>>,
        now: Instant,
    ) {
        if out.is_empty() && ctrl.is_empty() {
            return;
        }
        let mut all = std::mem::take(out);
        // Quiesce notices go after the messages of the same turn, so a
        // follower sees the last heartbeat (and its commit index) first.
        for (to, items) in std::mem::take(ctrl) {
            all.entry(to).or_default().extend(items);
        }
        let heard = self.heard_snapshot();
        self.repeat_quiesce_notices(&mut all, &heard, now);
        let stale = self.stale_leads(&all, &heard, now);
        for (to, items) in all {
            if to == self.inner.id || to == raft::INVALID_ID {
                continue;
            }
            // No items at all: a liveness frame (`ping_peers`), which goes
            // out empty with this node's acknowledgements. Emptied below (a
            // snapshot handed to the sender thread, repeated appends): none.
            let ping = items.is_empty();
            // Lag marks (SE2103): a frame with a leader message or quiesce
            // notice of a group whose voters this node hasn't heard from
            // lately goes without acks, so it proves nothing to a learner.
            // A frame with a Raft response keeps them (leases read those).
            let marks = carries_response(&items)
                || !items.iter().any(|it| match it {
                    Item::Raft(g, _, m) => leader_msg(m.get_msg_type()) && stale.contains(g),
                    Item::Quiesce { group, .. } => stale.contains(group),
                    _ => false,
                });
            // A snapshot that is a file goes to the sender thread: its
            // chunks first, then the message.
            let items: Vec<Item> = items
                .into_iter()
                .filter_map(|it| match it {
                    Item::Raft(g, applied, m)
                        if m.get_msg_type() == MessageType::MsgSnapshot
                            && crate::snapfile::parse_token(&m.get_snapshot().data).is_some() =>
                    {
                        self.queue_transfer(to, g, applied, m);
                        None
                    }
                    other => Some(other),
                })
                .collect();
            let (items, dropped) = drop_repeated_appends(items);
            if dropped > 0 {
                bump(&self.inner.counters.appends_deduplicated, dropped as u64);
            }
            if items.is_empty() && !ping {
                continue;
            }
            if ping {
                self.send_frame(to, items, now, true);
                continue;
            }
            for batch in split_items(items, self.inner.cfg.max_frame_bytes) {
                self.send_frame(to, batch, now, marks);
            }
        }
    }

    /// Once per liveness interval per peer, on a frame that goes to it
    /// anyway (a ping at least): the quiesce notice again of each group
    /// this node leads quiesced with the peer as a learner. A learner's lag
    /// is anchored on them while the unit is idle (SE2103). No frame is
    /// added for them. Only while this node heard from a majority of the
    /// group's voters' nodes within two liveness intervals (their pings):
    /// a leader cut off from them may have been replaced without hearing
    /// of it, and its learner's lag must then rise. A new leader needs
    /// those voters to have heard nothing from here for the liveness
    /// timeout first, so the repeats stop before it can acknowledge a
    /// write.
    fn repeat_quiesce_notices(
        &self,
        all: &mut BTreeMap<NodeId, Vec<Item>>,
        heard: &BTreeMap<NodeId, Instant>,
        now: Instant,
    ) {
        let every = self.inner.cfg.liveness_interval;
        let due: Vec<NodeId> = {
            let mut peers = lock(&self.inner.peers);

            all.keys()
                .copied()
                .filter(|id| {
                    peers.get_mut(id).is_some_and(|p| {
                        let due = p
                            .repeated_at
                            .is_none_or(|t| now.saturating_duration_since(t) >= every);
                        if due {
                            p.repeated_at = Some(now);
                        }
                        due
                    })
                })
                .collect()
        };
        if due.is_empty() {
            return;
        }
        let cells: Vec<Arc<Cell>> = self.read_groups().values().cloned().collect();
        for c in cells {
            let g = lock(&c.g);
            let r = &g.raw.raft;
            if !g.quiesced || r.state != StateRole::Leader {
                continue;
            }
            if !self.marks_hold(&g, heard, now) {
                continue;
            }
            let (term, index) = (r.term, r.raft_log.last_index());
            for l in &g.applied_conf.learners {
                if due.contains(l)
                    && let Some(items) = all.get_mut(l)
                {
                    items.push(Item::Quiesce {
                        group: g.id,
                        term,
                        index,
                    });
                }
            }
        }
    }

    /// When each peer's node was last heard from here.
    fn heard_snapshot(&self) -> BTreeMap<NodeId, Instant> {
        lock(&self.inner.peers)
            .iter()
            .filter_map(|(id, p)| p.last_heard.map(|t| (*id, t)))
            .collect()
    }

    /// Whether this node heard from a majority of `voters`' nodes (itself
    /// counted) within two liveness intervals, as every node pings every
    /// other at least once per interval (SE2103). A leader that hasn't may
    /// have been replaced without hearing of it: a new leader needs those
    /// voters to have heard nothing from here for the liveness timeout.
    fn quorum_heard(
        &self,
        voters: &[NodeId],
        heard: &BTreeMap<NodeId, Instant>,
        now: Instant,
    ) -> bool {
        let fresh = self.inner.cfg.liveness_interval.saturating_mul(2);
        let me = self.inner.id;
        let current = voters
            .iter()
            .filter(|v| {
                **v == me
                    || heard
                        .get(v)
                        .is_some_and(|t| now.saturating_duration_since(*t) < fresh)
            })
            .count();
        current * 2 > voters.len()
    }

    /// The groups this turn's frames carry leader messages or quiesce
    /// notices of whose marks would prove nothing ([`Node::marks_hold`]):
    /// their frames go without lag marks.
    fn stale_leads(
        &self,
        all: &BTreeMap<NodeId, Vec<Item>>,
        heard: &BTreeMap<NodeId, Instant>,
        now: Instant,
    ) -> BTreeSet<GroupId> {
        let mut led = BTreeSet::new();
        for items in all.values() {
            for it in items {
                match it {
                    Item::Raft(g, _, m) if leader_msg(m.get_msg_type()) => {
                        led.insert(*g);
                    }
                    Item::Quiesce { group, .. } => {
                        led.insert(*group);
                    }
                    _ => {}
                }
            }
        }
        led.into_iter()
            .filter(|gid| {
                self.cell(*gid)
                    .is_some_and(|c| !self.marks_hold(&lock(&c.g), heard, now))
            })
            .collect()
    }

    /// Whether this node's messages of group `g` may carry lag marks
    /// (SE2103): it leads, has heard a quorum lately
    /// ([`Node::quorum_heard`]), and has applied an entry of its own term.
    /// Until then its applied index may sit below writes an earlier leader
    /// acknowledged (a new leader, or a restarted one, still applying its
    /// log): a mark would read low.
    fn marks_hold(&self, g: &Group, heard: &BTreeMap<NodeId, Instant>, now: Instant) -> bool {
        let r = &g.raw.raft;
        r.state == StateRole::Leader
            && r.raft_log.term(g.applied).ok() == Some(r.term)
            && self.quorum_heard(&g.applied_conf.voters, heard, now)
    }

    /// Sends `items` to `to` in one frame (the next of its sequence),
    /// starting the lease clock of every group it carries leader messages
    /// of. Without `marks`, its acks are left out (SE2103: it carries no
    /// Raft response, and proves no lag mark).
    fn send_frame(&self, to: NodeId, items: Vec<Item>, now: Instant, marks: bool) {
        {
            let (seq, ack_epoch, acks) = {
                let mut peers = lock(&self.inner.peers);
                let p = peers.entry(to).or_insert_with(|| Peer {
                    alive: true,
                    ..Peer::default()
                });
                p.next_seq += 1;
                p.last_sent = Some(now);
                if p.sent_at.len() >= SENT_RING {
                    p.sent_at.pop_front();
                }
                let seq = p.next_seq;
                p.sent_at.push_back((seq, now));
                let acks = match p.processed {
                    _ if !marks => Vec::new(),
                    Some(a) if p.acks.is_empty() && !carries_response(&items) => vec![a],
                    _ => p.acks.clone(),
                };
                (p.next_seq, p.epoch_seen, acks)
            };
            let mut led: Vec<GroupId> = items
                .iter()
                .filter_map(|it| match it {
                    Item::Raft(g, _, m) if leader_msg(m.get_msg_type()) => Some(*g),
                    _ => None,
                })
                .collect();
            led.dedup();
            for gid in led {
                if let Some(cell) = self.cell(gid) {
                    let mut g = lock(&cell.g);
                    if g.raw.raft.state == StateRole::Leader && g.lease.term() == g.raw.raft.term {
                        g.lease.on_send(to, seq, now);
                    }
                }
            }
            let n = items
                .iter()
                .filter(|it| matches!(it, Item::Raft(..)))
                .count();
            let frame = Frame {
                from: self.inner.id,
                to,
                epoch: self.inner.epoch,
                seq,
                ack_epoch,
                acks,
                stamp: Some(self.frame_stamp()),
                items,
            };
            bump(&self.inner.counters.frames_sent, 1);
            bump(&self.inner.counters.messages_sent, n as u64);
            self.inner.transport.send_frame(to, frame.encode_parts());
        }
    }
}

/// About how many bytes `it` takes in a frame.
fn item_bytes(it: &Item) -> usize {
    match it {
        Item::Raft(_, _, m) => {
            64 + m.get_snapshot().data.len()
                + m.get_entries()
                    .iter()
                    .map(|e| 32 + e.data.len() + e.context.len())
                    .sum::<usize>()
        }
        Item::Quiesce { .. } => 32,
        Item::SnapChunk { data, .. } => 64 + data.len(),
        Item::SnapOffer { .. } | Item::SnapHave { .. } => 80,
        Item::CloseWant { .. } => 24,
    }
}

/// `items` in order, cut into runs of at most `cap` bytes each (a single
/// larger item makes a run of its own; 0: one run).
fn split_items(items: Vec<Item>, cap: usize) -> Vec<Vec<Item>> {
    if cap == 0 {
        return vec![items];
    }
    let mut out = Vec::new();
    let mut cur = Vec::new();
    let mut bytes = 0usize;
    for it in items {
        let n = item_bytes(&it);
        if !cur.is_empty() && bytes + n > cap {
            out.push(std::mem::take(&mut cur));
            bytes = 0;
        }
        bytes += n;
        cur.push(it);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Heartbeats (and their responses) that a later one of the same pass
/// supersedes: same sender, group, kind and term. A replica whose driver
/// was held up finds one per heartbeat interval waiting (a 65 s snapshot
/// restore left over 300); answering each made its leader send an append
/// per response (a probing peer's resends the same entries every time),
/// hundreds of megabytes in one turn. Only the newest of each counts: it
/// carries the newest commit index and read context, and dropping a
/// message is always safe in Raft. Returns how many were dropped.
fn coalesce_heartbeats(frames: &mut [Frame]) -> usize {
    let mut seen: std::collections::HashSet<(NodeId, GroupId, i32, u64)> =
        std::collections::HashSet::new();
    let mut dropped = 0;
    for f in frames.iter_mut().rev() {
        let from = f.from;
        let before = f.items.len();
        let mut keep: Vec<Item> = Vec::with_capacity(before);
        for it in std::mem::take(&mut f.items).into_iter().rev() {
            if let Item::Raft(g, _, m) = &it {
                let t = m.get_msg_type();
                if (t == MessageType::MsgHeartbeat || t == MessageType::MsgHeartbeatResponse)
                    && m.from == from
                    && !seen.insert((from, *g, t as i32, m.term))
                {
                    continue;
                }
            }
            keep.push(it);
        }
        keep.reverse();
        dropped += before - keep.len();
        f.items = keep;
    }
    dropped
}

/// A peer's appends that repeat an earlier one of the same pass (same group,
/// term, previous index and term, and entries): a probing leader resends
/// the same entries for every heartbeat response it handles. The first of
/// each is kept where it was, with the newest commit index of its repeats.
/// Returns the items left and how many were dropped.
fn drop_repeated_appends(items: Vec<Item>) -> (Vec<Item>, usize) {
    let appends = items
        .iter()
        .filter(
            |it| matches!(it, Item::Raft(_, _, m) if m.get_msg_type() == MessageType::MsgAppend),
        )
        .count();
    if appends < 2 {
        return (items, 0);
    }
    let before = items.len();
    let mut first: std::collections::HashMap<(GroupId, u64, u64, u64, u64), usize> =
        std::collections::HashMap::new();
    let mut keep: Vec<Item> = Vec::with_capacity(before);
    for it in items {
        if let Item::Raft(g, _, m) = &it
            && m.get_msg_type() == MessageType::MsgAppend
            && !m.entries.is_empty()
        {
            let last = m.entries.last().map_or(0, |e| e.index);
            let key = (*g, m.term, m.index, m.log_term, last);
            if let Some(&at) = first.get(&key) {
                let commit = m.commit;
                if let Some(Item::Raft(_, _, kept)) = keep.get_mut(at) {
                    kept.commit = kept.commit.max(commit);
                }
                continue;
            }
            first.insert(key, keep.len());
        }
        keep.push(it);
    }
    let dropped = before - keep.len();
    (keep, dropped)
}

/// The machine's state as a snapshot at the entry it last applied (the
/// caller holds the group's lock, so the membership is the one there).
fn make_snapshot(g: &Group, m: &Machine) -> Result<Snapshot, RaftError> {
    let mut snap = Snapshot::default();
    snap.data = m.sm.snapshot()?.into();
    let mut meta = SnapshotMetadata::default();
    meta.index = m.applied;
    meta.term = m.applied_term;
    meta.set_conf_state(g.applied_conf.clone());
    snap.set_metadata(meta);
    Ok(snap)
}

/// Answers `req` from the machine.
fn answer(m: &Machine, req: &ReadReq, group: GroupId) {
    if m.gone {
        req.slot.set(Err(RaftError::NoGroup(group)));
    } else {
        req.slot.set(Ok(m.sm.query(&req.query)));
    }
}

/// Answers the reads waiting on an index the group has applied (the
/// caller knows no apply thread holds the machine).
fn answer_waiting(cell: &Cell, g: &mut Group) {
    let applied = g.applied;
    if !g.waiting.iter().any(|(i, _)| *i <= applied) {
        return;
    }
    let m = lock(&cell.m);
    let mut i = 0;
    while i < g.waiting.len() {
        if g.waiting[i].0 <= applied {
            let (_, r) = g.waiting.swap_remove(i);
            answer(&m, &r, g.id);
        } else {
            i += 1;
        }
    }
}

/// Resolves the proposals at or below `index` once the entry there (with
/// `term`) is applied.
fn resolve(g: &mut Group, index: u64, term: u64, conf: bool) {
    while g.pending.front().is_some_and(|p| p.index <= index) {
        let Some(mut p) = g.pending.pop_front() else {
            break;
        };
        if p.index < index || p.term != term {
            p.waiter.failed(p.index, RaftError::Dropped);
        } else if p.conf != conf {
            // raft-rs turns a membership change it can't take (another is
            // pending) into an empty entry.
            p.waiter
                .failed(p.index, RaftError::Busy("a membership change is pending"));
        } else {
            p.waiter.applied(index);
        }
    }
}

/// Resolves the proposals of a run of applied (non-membership) entries,
/// given as (index, term) in log order, as [`resolve`] would entry by entry,
/// but newest first: proposals that share one progress (a replicated
/// unit's, per term) then learn the run's last index first, and the others'
/// reports change nothing (and wake no one).
fn resolve_run(g: &mut Group, run: &[(u64, u64)]) {
    let Some(&(last, _)) = run.last() else {
        return;
    };
    let mut done = Vec::new();
    while g.pending.front().is_some_and(|p| p.index <= last) {
        let Some(p) = g.pending.pop_front() else {
            break;
        };
        done.push(p);
    }
    for mut p in done.into_iter().rev() {
        match run.binary_search_by_key(&p.index, |e| e.0) {
            Ok(i) if run[i].1 == p.term && !p.conf => p.waiter.applied(p.index),
            // raft-rs turns a membership change it can't take (another is
            // pending) into an empty entry.
            Ok(i) if run[i].1 == p.term => p
                .waiter
                .failed(p.index, RaftError::Busy("a membership change is pending")),
            _ => p.waiter.failed(p.index, RaftError::Dropped),
        }
    }
}

/// Fails every pending proposal from `index` on (0: all).
fn fail_pending(g: &mut Group, index: u64, err: &RaftError) {
    let keep = g.pending.iter().take_while(|p| p.index < index).count();
    for mut p in g.pending.drain(keep..) {
        p.waiter.failed(p.index, err.clone());
    }
}

fn fail_reads(g: &mut Group, err: &RaftError) {
    for (_, r) in std::mem::take(&mut g.reads) {
        r.slot.set(Err(err.clone()));
    }
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// How long a turn may wait at most (for tests that drive turns by hand).
#[must_use]
pub fn max_turn_wait(cfg: &RaftConfig) -> Duration {
    cfg.tick.min(cfg.liveness_interval)
}

mod stretch;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod restart_tests;
