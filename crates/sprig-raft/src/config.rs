//! Driver settings.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::NodeId;

/// How a node runs its groups. The defaults are the production values:
/// 100 ms ticks, elections after 1 to 2 s of silence, heartbeats every
/// 200 ms, a 900 ms lease used with a 100 ms margin.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)] // independent switches, each documented
pub struct RaftConfig {
    /// One Raft tick.
    pub tick: Duration,
    /// Ticks without a leader before a follower campaigns, at least; the
    /// randomized timeout is drawn from this to twice this. Followers also
    /// refuse votes for this long after hearing from their leader.
    pub election_ticks: usize,
    /// Ticks between a leader's heartbeats.
    pub heartbeat_ticks: usize,
    /// How long after a quorum accepted a frame a leader may lease reads.
    pub lease: Duration,
    /// Taken off the lease for clock rate error.
    pub lease_margin: Duration,
    /// Leaders answer reads under their lease (on by default). Off: every
    /// read confirms leadership with a quorum first (`ReadIndex`), the
    /// lock-free check included: no read then depends on this node's
    /// clock, for hosts that stop or live-migrate their VMs, whose guests'
    /// monotonic clocks don't count the stop (SE1821).
    /// [`crate::Node::set_lease_reads`] changes it while the node runs.
    pub lease_reads: bool,
    /// The longest a leader uses its lease while no counting second clock
    /// watches this node's clock (no steady x86 TSC: arm64 hosts, for one),
    /// below [`RaftConfig::usable_lease`]: a VM stopped and resumed that no
    /// peer's frame reaches then answers from a lapsed lease for this long
    /// at most (`replication.lease_ms_uncounted`, SE1821). `None`: the
    /// usable lease. [`crate::Node::set_lease_uncounted`] changes it while
    /// the node runs.
    pub lease_uncounted: Option<Duration>,
    /// The largest rate difference between two nodes' monotonic clocks
    /// allowed for when a peer's frame stamps are compared with this
    /// node's clock, in parts per million (SE1822). Clocks under NTP slew
    /// by at most 500; the default allows for two at once.
    pub max_clock_drift_ppm: u32,
    /// Ticks a leader's group must be idle and fully replicated before it
    /// quiesces.
    pub quiesce_ticks: u32,
    /// Store liveness: a frame goes to every peer node at least this often.
    pub liveness_interval: Duration,
    /// Store liveness: a peer node silent this long is taken as down, and
    /// the quiesced groups it leads wake up. Never less than the longest
    /// election timeout ([`RaftConfig::peer_timeout`]), and only once this
    /// node's own driver has also counted that many ticks since the peer's
    /// last frame: a node whose driver was held up (a CPU-starved host, a
    /// long turn) does not take its peers for dead.
    pub liveness_timeout: Duration,
    /// The most entry bytes in one append message.
    pub max_size_per_msg: u64,
    /// The most append messages in flight to one follower. With
    /// [`RaftConfig::max_size_per_msg`] this bounds what a leader builds
    /// and queues for a follower that fell behind: 32 x 1 MiB. At 256 a
    /// capped leader built 256 MiB of appends per lagging follower in one
    /// turn (and as much again in frames) and was OOM-killed (SE905).
    pub max_inflight_msgs: usize,
    /// For state machines that don't keep their own state across a
    /// restart: once this many entries are applied past the last snapshot,
    /// the driver stores a new snapshot in the log store and trims the log
    /// below it.
    pub compact_after: u64,
    /// Ticks a follower may stay waiting for a snapshot before the leader
    /// sends it again (the first one was lost).
    pub snapshot_retry_ticks: u32,
    /// Create a group on the first message from its leader (a replica
    /// being added). Off: groups exist only through
    /// [`crate::Node::create_group`].
    pub auto_create: bool,
    /// The voters every group starts with on a cluster whose members are
    /// fixed (every node holds every unit, until placement decides per
    /// unit). Not empty: a member that hears about a group it doesn't hold
    /// (a candidate's vote request, a leader's append) creates it with
    /// these voters, exactly as [`crate::Node::create_group`] would, so a
    /// unit needs creating on one member only. A node not listed creates
    /// nothing this way.
    pub static_voters: Vec<crate::NodeId>,
    /// Placement per unit: where it is set, it decides which nodes a unit's
    /// group starts on, and `static_voters` serve only the units it answers
    /// [`UnitPlacement::Static`] for. A member the lookup lists creates the
    /// group with exactly those voters when it first hears of it (or on its
    /// first write), as every listed member would; a node it doesn't list
    /// creates nothing that way.
    pub placement: Option<PlacementLookup>,
    /// Which units this node may hold a replica of, asked only when a
    /// message (or the placement) would create one here (N3, SE2101: a
    /// tenant's residency). `false`: nothing is created and the message is
    /// dropped (its leader sends again). `None`: every unit. Called on the
    /// driver's thread, so it answers from memory.
    pub admit: Option<AdmitLookup>,
    /// Log writes and syncs run on a thread of their own, started by
    /// [`crate::Node::spawn`]: the loop keeps stepping groups (and sending
    /// what doesn't wait for durability) while a sync runs, and writes
    /// queued meanwhile share the next sync. Off: the loop writes itself
    /// (a driver run with [`crate::Node::run`] always does).
    pub log_writer_thread: bool,
    /// Snapshots of state machines that can write them off the driver
    /// ([`crate::StateMachine::exporter`]: the engine's units) are built
    /// into a file on a thread of their own, and sent in chunks of 1 MiB
    /// that a follower writes to a file before it restores from it, paced
    /// by [`RaftConfig::snapshot_bytes_per_second`]. Off: built on the
    /// driver and sent in one message (the simulator, which steps every
    /// thread itself).
    pub snapshot_off_driver: bool,
    /// Where those snapshots' files are kept while they are built, sent or
    /// received (cleared when the node opens). `None`: a folder of its own
    /// under the system's temporary directory.
    pub snapshot_dir: Option<PathBuf>,
    /// Seals those files with each unit's tenant key (SE2027): the node's
    /// keyring ([`sprig_engine::Engine::keyring`]). `None`: plaintext.
    pub snapshot_keyring: Option<std::sync::Arc<sprig_engine::crypt::Keyring>>,
    /// The most snapshot bytes per second this node sends, over all its
    /// transfers together (0: no limit). [`crate::Node::set_snapshot_rate`]
    /// changes it while the node runs.
    pub snapshot_bytes_per_second: u64,
    /// A follower restores a snapshot that came as a file on a thread of
    /// its own ([`crate::StateMachine::importer`]: the engine's units), so
    /// a large unit's ingest doesn't hold up the driver: the node's other
    /// groups, its heartbeats and its own replies go on, and the group
    /// itself takes no message until the restore ends (nothing piles up
    /// for it). On by default (SE1134); off: restored on the driver. The
    /// restored state is durable before the Raft log records the install,
    /// so a node stopped in between restarts with its stream log's floor
    /// above the log's commit index: the stream log keeps the snapshot's
    /// index in its manifest and counts that floor as durable (SE1133).
    pub restore_off_driver: bool,
    /// The peers that can't take a snapshot in chunks (a node of an older
    /// build, during a rolling upgrade): this node sends them the file's
    /// bytes inside the snapshot message, as older builds do.
    /// [`crate::Node::set_whole_snapshot_peers`] changes it while the node
    /// runs.
    pub whole_snapshot_peers: Vec<NodeId>,
    /// A snapshot transfer that breaks (a dropped connection, lost chunks)
    /// goes on from the bytes the follower already holds of the same file,
    /// instead of starting over: the leader offers the file before its
    /// chunks and the follower answers with what it holds (SE1308). A
    /// follower of an older build doesn't answer; it gets the whole file,
    /// as before. Off: every transfer starts from the first byte.
    pub snapshot_resume: bool,
    /// An unfinished snapshot file a follower received is dropped once it
    /// has taken no chunk or offer for this long (its leader gave up on the
    /// transfer). Unfinished files also go when a newer file of their group
    /// starts, and when the node opens.
    pub snapshot_partial_ttl: Duration,
    /// The bytes per snapshot chunk (1 MiB). Smaller only in tests and the
    /// simulator, so small snapshots still take many chunks.
    pub snapshot_chunk_bytes: usize,
    /// The most snapshot bytes a transfer has on its way to a follower at
    /// once (8 MiB): sent and not yet confirmed written by the follower
    /// (it confirms every quarter of this), and queued in the transport
    /// unsent. A follower whose disk writes slower than the leader sends
    /// holds the sender back instead of the chunks waiting in the leader's
    /// memory (SE1528). Below the follower's own receive queue (16 MiB), so
    /// its connection never stops reading for chunks and the group's Raft
    /// messages behind them pass at once.
    pub snapshot_window_bytes: usize,
    /// With [`RaftConfig::snapshot_off_driver`]: the driver itself builds,
    /// sends (a few chunks per turn), receives and restores the snapshot
    /// files, instead of threads of their own. For the simulator, which
    /// steps every task itself: chunked transfers then run there
    /// deterministically. Off in production.
    pub snapshot_files_on_driver: bool,
    /// The most bytes of messages one frame to a peer carries: a turn's
    /// messages to a peer that come to more go in several frames, in
    /// order (a follower catching up after a large snapshot gets up to
    /// `max_inflight_msgs` appends in one turn, each up to an entry of
    /// 16 MiB). A single message larger than this goes in a frame of its
    /// own. Far below the transport's frame limit (1 GiB).
    pub max_frame_bytes: usize,
    /// The most bytes of committed entries one ready hands the apply step
    /// (raft-rs's `max_committed_size_per_ready`; at least one entry):
    /// a replica far behind its commit index applies in steps of this
    /// size instead of loading the whole gap at once.
    pub max_apply_bytes: u64,
    /// Read once, when the node opens: the highest index of each group's
    /// log that observers of the state machine no longer need (their log
    /// floors). A durable state machine's group is trimmed at open to what
    /// its store holds, but never above this ([`RecoveryCap`]). `None`: no
    /// observer holds any floor.
    pub recovery_cap: Option<RecoveryCap>,
    /// The most bytes of log a group keeps below where it could trim, for
    /// replicas a little behind: a leader keeps what its slowest replica
    /// lacks up to this much (beyond it, that replica gets a snapshot), and
    /// a group trimmed at open keeps this much below the store's applied
    /// index (it may lead next).
    pub retain_log_bytes: u64,
    /// The approximate bytes each group's state holds (what a snapshot of
    /// it would weigh), asked only when a lagging replica lacks more log
    /// than `retain_log_bytes` and the newest snapshot's size: a leader
    /// then keeps up to this much too, since the log costs disk only and
    /// a replica catches up from it for less than a whole snapshot (a log
    /// trimmed as a range's log is trimmed only past the range's size).
    /// A follower that falls a few hundred MB behind during a bulk load
    /// otherwise needed a snapshot of the whole unit, which a load writing
    /// faster than the snapshot is built never lets it catch up from
    /// (OCI 11 Dec: 2.6, 10.7 and 23.4 GB snapshots, SE2171). `None`: no
    /// estimate.
    pub unit_bytes: Option<UnitBytes>,
    /// The most bytes of log a leader keeps above a snapshot it is building
    /// or sending to a replica, so the replica can catch up from the log
    /// once the snapshot is installed. Trims stop at the snapshot's index
    /// while the entries above it come to at most this or the snapshot's own
    /// size, whichever is larger (SE1520: a large unit's snapshot takes long
    /// to send and restore, and a fixed bound let it go meanwhile); past it
    /// the leader trims anyway and builds a newer snapshot when the replica
    /// asks.
    pub snapshot_pin_bytes: u64,
    /// The most bytes of written log entries a group holds in memory (the
    /// newest: what a leader sends next). Older ones are read back from the
    /// log store when needed (SE890). The node's memory governor may lower
    /// it (`raft_tail`). Zero keeps every entry in memory, as before.
    pub memory_tail_bytes: u64,
    /// Committed entries are applied to the state machines on threads of
    /// their own ([`RaftConfig::apply_threads`], started by
    /// [`crate::Node::spawn`]), so a slow apply (a store write held up by
    /// the disk) doesn't hold up the driver's heartbeats, votes and replies
    /// nor the group's proposals and reads (SE1090). Off: the driver
    /// applies, within its per-turn budget (a driver run with
    /// [`crate::Node::run`] always does: the simulator).
    pub apply_off_driver: bool,
    /// Apply threads per node; a group's entries always go to the same one,
    /// in order.
    pub apply_threads: usize,
    /// The most bytes of committed entries the node's groups together may
    /// have handed to the apply threads and not yet applied: past it, each
    /// group with some of them stops taking new committed entries from its
    /// log (its own writes count as persisted only later) until the apply
    /// threads are back under it (SE1092).
    pub apply_queue_bytes: u64,
}

/// [`RaftConfig::unit_bytes`]: a group's approximate state size in bytes.
#[derive(Clone)]
pub struct UnitBytes(pub Arc<dyn Fn(crate::GroupId) -> u64 + Send + Sync>);

impl UnitBytes {
    /// An estimate from `f`.
    pub fn new(f: impl Fn(crate::GroupId) -> u64 + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    /// `group`'s approximate state size.
    #[must_use]
    pub fn of(&self, group: crate::GroupId) -> u64 {
        (self.0)(group)
    }
}

impl std::fmt::Debug for UnitBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnitBytes")
    }
}

/// [`RaftConfig::recovery_cap`]: `None` for a group means no cap.
#[derive(Clone)]
pub struct RecoveryCap(pub Arc<dyn Fn(crate::GroupId) -> Option<u64> + Send + Sync>);

impl RecoveryCap {
    /// A cap from `f`.
    pub fn new(f: impl Fn(crate::GroupId) -> Option<u64> + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    /// The cap on `group`'s trim at open.
    #[must_use]
    pub fn of(&self, group: crate::GroupId) -> Option<u64> {
        (self.0)(group)
    }
}

impl std::fmt::Debug for RecoveryCap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecoveryCap")
    }
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            tick: Duration::from_millis(100),
            election_ticks: 10,
            heartbeat_ticks: 2,
            lease: Duration::from_millis(900),
            lease_margin: Duration::from_millis(100),
            lease_reads: true,
            lease_uncounted: None,
            max_clock_drift_ppm: 1_000,
            quiesce_ticks: 20,
            liveness_interval: Duration::from_millis(300),
            liveness_timeout: Duration::from_millis(1500),
            max_size_per_msg: 1 << 20,
            max_inflight_msgs: 32,
            compact_after: 1024,
            snapshot_retry_ticks: 30,
            auto_create: true,
            static_voters: Vec::new(),
            placement: None,
            admit: None,
            log_writer_thread: false,
            snapshot_off_driver: true,
            snapshot_dir: None,
            snapshot_keyring: None,
            snapshot_bytes_per_second: 0,
            restore_off_driver: true,
            whole_snapshot_peers: Vec::new(),
            snapshot_resume: true,
            snapshot_partial_ttl: Duration::from_secs(600),
            snapshot_chunk_bytes: 1 << 20,
            snapshot_window_bytes: 8 << 20,
            snapshot_files_on_driver: false,
            max_frame_bytes: 64 << 20,
            max_apply_bytes: 64 << 20,
            recovery_cap: None,
            retain_log_bytes: 64 << 20,
            unit_bytes: None,
            snapshot_pin_bytes: 256 << 20,
            memory_tail_bytes: 4 << 20,
            apply_off_driver: true,
            apply_threads: 4,
            apply_queue_bytes: 128 << 20,
        }
    }
}

/// Where a unit's group starts, as the placement lookup knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitPlacement {
    /// The unit is placed on these voters (its descriptor's first
    /// membership).
    Voters(Vec<crate::NodeId>),
    /// Not placed per unit: the cluster's fixed voters
    /// ([`RaftConfig::static_voters`]) hold it.
    Static,
    /// Not known here (yet): nothing creates the group from a message or a
    /// write until it is; a leader may still add this node as a replica.
    Unknown,
}

/// The placement lookup of [`RaftConfig::placement`]: called on the
/// driver's thread, so it must answer from memory.
#[derive(Clone)]
pub struct PlacementLookup(pub Arc<dyn Fn(crate::GroupId) -> UnitPlacement + Send + Sync>);

impl PlacementLookup {
    /// A lookup from `f`.
    pub fn new(f: impl Fn(crate::GroupId) -> UnitPlacement + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    /// Where `group` starts.
    #[must_use]
    pub fn of(&self, group: crate::GroupId) -> UnitPlacement {
        (self.0)(group)
    }
}

impl std::fmt::Debug for PlacementLookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PlacementLookup")
    }
}

/// The admission lookup of [`RaftConfig::admit`]: called on the driver's
/// thread, so it must answer from memory.
#[derive(Clone)]
pub struct AdmitLookup(pub Arc<dyn Fn(crate::GroupId) -> bool + Send + Sync>);

impl AdmitLookup {
    /// A lookup from `f`.
    pub fn new(f: impl Fn(crate::GroupId) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    /// Whether this node may create a replica of `group`.
    #[must_use]
    pub fn allows(&self, group: crate::GroupId) -> bool {
        (self.0)(group)
    }
}

impl std::fmt::Debug for AdmitLookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AdmitLookup")
    }
}

impl RaftConfig {
    /// The voters node `me` starts `group` with when it doesn't hold it
    /// yet: `None` when `me` isn't one of them or the unit's placement isn't
    /// known here.
    #[must_use]
    pub fn start_voters(
        &self,
        me: crate::NodeId,
        group: crate::GroupId,
    ) -> Option<Vec<crate::NodeId>> {
        let placed = match &self.placement {
            None => UnitPlacement::Static,
            Some(p) => p.of(group),
        };
        let voters = match placed {
            UnitPlacement::Voters(v) => v,
            UnitPlacement::Static => self.static_voters.clone(),
            UnitPlacement::Unknown => return None,
        };
        voters.contains(&me).then_some(voters)
    }
}

impl RaftConfig {
    /// The shortest election timeout: what a follower that heard from its
    /// leader waits before it votes for anyone else.
    #[must_use]
    pub fn min_election(&self) -> Duration {
        self.tick * u32::try_from(self.election_ticks).unwrap_or(u32::MAX)
    }

    /// The part of a lease a leader uses.
    #[must_use]
    pub fn usable_lease(&self) -> Duration {
        self.lease.saturating_sub(self.lease_margin)
    }

    /// The longest election timeout (twice the shortest): a live leader is
    /// heard from at least this often, whatever timeout its followers drew.
    #[must_use]
    pub fn max_election(&self) -> Duration {
        self.min_election() * 2
    }

    /// How long a peer node must be silent before store liveness takes it
    /// as down: [`RaftConfig::liveness_timeout`], but never less than the
    /// longest election timeout, so a peer slowed down by a busy host is
    /// not taken as down before an election would replace it.
    #[must_use]
    pub fn peer_timeout(&self) -> Duration {
        self.liveness_timeout.max(self.max_election())
    }

    /// The most ticks one driver turn counts. A driver held up for longer
    /// (a long turn, a CPU-starved host) counts at most this many, the
    /// rest are dropped: the frames that waited meanwhile are stepped first,
    /// and counting the whole wait after them would make a follower that
    /// just heard from its leader campaign, and a leader run its quorum
    /// check twice with no responses stepped in between. Half the shortest
    /// election timeout: one turn never starts an election or a step-down
    /// by itself, and a leader slowed to a turn per few ticks still sends
    /// a heartbeat every turn. A replica whose election timer those frames
    /// restarted (its leader's message, a vote it granted) counts none of
    /// the turn's ticks: they passed before it heard (SE1580).
    #[must_use]
    pub fn max_turn_ticks(&self) -> u32 {
        u32::try_from(self.election_ticks / 2)
            .unwrap_or(u32::MAX)
            .max(1)
    }
}
