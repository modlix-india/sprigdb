//! Streams stored on the node's engine: one segment log per partition,
//! fed by the engine's commit log.
//!
//! ```text
//! <dir>/manifest.json                       what is durable, and the log floor
//! <dir>/t<tenant>/s<stream>-p<partition>/   one partition
//!     <base offset, 20 digits>.log          record batches v2, as received
//! ```
//!
//! **Produce.** A batch is proposed through the engine's log as a payload
//! note ([`note`]); one fsync of the log's group commit covers every
//! partition's batches. The apply step ([`Applier`]) checks idempotence,
//! takes the partition's next offset, writes it and the leader epoch into
//! the head (the CRC stays valid) and appends the bytes to the active
//! segment, unsynced. The producer is answered from the apply's outcome.
//!
//! **Durability.** The flusher syncs the segments written since its last
//! pass, writes the manifest (offsets, segment lengths, epochs, producer
//! state, at one applied index) and then raises the engine's log floor to
//! that index, so the log keeps every entry the files may lack. After a
//! crash the segments are cut back to the manifest's lengths and the log
//! is replayed from the floor: the same batches get the same offsets.
//!
//! **Fetch** reads whole stored batches from the batch holding the
//! offset, up to the high watermark (the apply step's next offset), and
//! waits for the apply step's signal when there is nothing new.
//!
//! **Retention** drops whole segments; **compaction** ([`compact`])
//! rewrites rolled segments of compacted streams keeping each key's
//! newest record.
//!
//! Consumer offsets and groups are engine records ([`records`]), so an
//! offset commit can be part of a SQL transaction.
//!
//! **Written once** ([`SegConfig::blobs`]). On a replicated node the log
//! store keeps each append's batch in a note blob file and only a
//! reference in the Raft log. The apply step then appends the batch to a
//! blob segment ([`segment`]): its patched head and where the blob file
//! holds the rest, so the batch's bytes reach the disk once per node. The
//! stream log tells the blobs which files its segments still refer to
//! ([`BlobHolder`]); compaction and snapshots read through the references
//! and write plain segments.
//!
//! **Encryption at rest** (SE2071). On an encrypted engine a partition's
//! segment files are sealed with its tenant's key from the engine's
//! keyring ([`segment`]); the manifest holds no record bytes and stays
//! plain.

pub mod batch;
pub mod compact;
pub mod kafka;
pub mod note;
pub mod part;
pub mod records;
pub mod segment;
pub mod sql;
pub mod testing;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, Weak};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::crypt::Sealer;
use sprig_engine::log::blobs::{BlobHolder, NoteBlobs};
use sprig_engine::log::{LogEntry, Payload};
use sprig_engine::{ApplyObserver, Durability, Engine};

use self::part::{Outcome, PartKey, PartState, ProducedBatch, Producer};
use self::segment::{BlobBatch, Segment};

pub use self::part::PartKey as Key;

/// The engine's name for this log's floor.
pub const FLOOR: &str = "streams";
const MANIFEST: &str = "manifest.json";
/// How often the writer moves pending segment batches into their files.
const WRITE_EVERY: Duration = Duration::from_millis(20);

/// Settings.
#[derive(Debug, Clone)]
pub struct SegConfig {
    /// A segment rolls past this many bytes (`segment.bytes`).
    pub segment_bytes: u64,
    /// Bytes between sparse index entries (`index.interval.bytes`).
    pub index_interval: u64,
    /// How often the flusher runs.
    pub flush_every: Duration,
    /// How often retention and compaction run.
    pub maintain_every: Duration,
    /// The commit log's durability for appends.
    pub durability: Durability,
    /// Idle producers' state is dropped after this (ms).
    pub producer_expiry_ms: i64,
    /// Partition groups per tenant: 0 keeps every partition's appends in
    /// its tenant's unit; `n` puts partition `p` in the tenant's group unit
    /// `p % n` ([`group_unit`]), a unit of its own whose leader can sit on
    /// any replica (replicated engines spread them). A stream log keeps
    /// the value it first ran with while it holds partitions.
    pub groups: u32,
    /// The log store's note blobs, where a replicated node's log store
    /// already wrote each append's batch: segments then refer to those
    /// bytes instead of writing them again. Needed to open segments that
    /// refer to them.
    pub blobs: Option<Arc<NoteBlobs>>,
    /// Batches that arrive uncompressed go into the log LZ4-compressed when
    /// that makes them an eighth smaller ([`batch::lz4`]); batches a client
    /// compressed are stored as they arrive either way.
    pub compress: bool,
    /// On a replicated node, whether this node holds a replica of a unit.
    /// At open, floors kept for units it no longer holds (their replica
    /// left while the log was closed) are dropped, so the log never waits
    /// for a commit log the node doesn't have. `None`: every unit is held.
    pub held: Option<HeldUnits>,
}

/// See [`SegConfig::held`].
#[derive(Clone)]
pub struct HeldUnits(pub Arc<dyn Fn(u64) -> bool + Send + Sync>);

impl std::fmt::Debug for HeldUnits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldUnits")
    }
}

impl Default for SegConfig {
    fn default() -> Self {
        Self {
            segment_bytes: 256 << 20,
            index_interval: 4096,
            flush_every: Duration::from_secs(1),
            maintain_every: Duration::from_secs(30),
            durability: Durability::Local,
            producer_expiry_ms: 7 * 24 * 3_600_000,
            groups: 0,
            blobs: None,
            compress: false,
            held: None,
        }
    }
}

/// A stream's storage policy, set by whoever owns its definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    /// Rolled segments older than this go (ms; negative: never).
    pub retention_ms: i64,
    /// The partition's bytes are cut to this by dropping whole segments
    /// (negative: no limit).
    pub retention_bytes: i64,
    /// `cleanup.policy=compact`.
    pub compact: bool,
    /// Tombstones are kept this long after compaction reaches them (ms).
    pub delete_retention_ms: i64,
    /// Stamp the broker's time (`message.timestamp.type=LogAppendTime`).
    pub log_append_time: bool,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            retention_ms: 168 * 3_600_000,
            retention_bytes: -1,
            compact: false,
            delete_retention_ms: 24 * 3_600_000,
            log_append_time: false,
        }
    }
}

/// A partition's bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Bounds {
    /// The first offset served.
    pub log_start: i64,
    /// The next offset.
    pub high_watermark: i64,
    /// The current leader epoch.
    pub epoch: i32,
}

/// A proposed append, to wait for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pending {
    /// The unit whose log holds the entry: the stream's tenant's.
    pub unit: u64,
    /// The log entry.
    pub index: u64,
    /// The note's position in it.
    pub slot: u32,
}

/// A read outside `[log start, high watermark]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfRange(pub Bounds);

/// What the manifest keeps of one segment: its file's length (a blob
/// segment's records).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SegMeta {
    base: i64,
    len: u64,
    created_ms: i64,
    /// A blob segment (`<base>.ref`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    refs: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProdMeta {
    id: i64,
    epoch: i16,
    last_ms: i64,
    batches: Vec<ProducedBatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartMeta {
    key: PartKey,
    next_offset: i64,
    log_start: i64,
    cleaned_to: i64,
    epochs: Vec<(i32, i64)>,
    segments: Vec<SegMeta>,
    producers: Vec<ProdMeta>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Manifest {
    version: u32,
    /// The node unit's floor (where stream appends rode before each
    /// tenant's unit carried its own).
    floor: u64,
    /// Each tenant unit's floor: (unit, index).
    #[serde(default)]
    floors: Vec<(u64, u64)>,
    epoch: i32,
    dropped: Vec<(u64, u64)>,
    parts: Vec<PartMeta>,
    /// The partition groups the partitions were written with (absent in
    /// manifests written before groups: 0).
    #[serde(default)]
    groups: Option<u32>,
    /// Per unit, the index through which a unit snapshot brought its
    /// partitions here ([`ApplyState::ingested`]): kept across a restart,
    /// so a floor a snapshot set counts as durable while this node's Raft
    /// log of the unit is behind it (SE1133).
    #[serde(default)]
    ingested: Vec<(u64, u64)>,
}

/// One partition.
#[derive(Debug)]
pub struct Part {
    st: Mutex<PartState>,
}

impl Part {
    fn lock(&self) -> MutexGuard<'_, PartState> {
        self.st.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The apply step's own state.
#[derive(Debug, Default)]
struct ApplyState {
    /// The last log index handed to the applier, per unit.
    applied: BTreeMap<u64, u64>,
    /// Units whose log keeps entries for this log (a floor is set on them):
    /// the units of every tenant that ever appended.
    floored: BTreeSet<u64>,
    /// The newest leader epoch handed out: each start of the log takes a
    /// new one, and so does each unit this node takes the leadership of.
    epoch: i32,
    /// The epoch of a unit whose leadership this node took since the
    /// start (others use the start's epoch).
    unit_epochs: HashMap<u64, i32>,
    /// Per replicated unit, the newest Raft term among its applied
    /// entries: a replicated unit's leader epoch is its term, the same on
    /// every replica.
    unit_terms: HashMap<u64, i32>,
    /// The epoch this start of the log took.
    epoch_at_start: i32,
    /// Per unit, the index through which a unit snapshot brought the
    /// unit's partitions here: durable in their files, whatever this
    /// node's log holds. In the manifest too: a snapshot's state is made
    /// durable before the Raft log records its install (restored off the
    /// driver, well before), so a node stopped in between restarts with a
    /// floor above its log's commit index; the floor is the snapshot's,
    /// committed on the leader, and it holds (SE1133).
    ingested: HashMap<u64, u64>,
    /// Dropped streams (ids are never reused).
    dropped: BTreeSet<(u64, u64)>,
    /// Changed since the last manifest, beyond partition state.
    dirty: bool,
    /// A segment write failed: appends are refused until a restart.
    broken: Option<String>,
}

struct Inner {
    engine: Engine,
    dir: PathBuf,
    cfg: SegConfig,
    /// The partition groups in force (see [`SegConfig::groups`]).
    groups: u32,
    apply: Mutex<ApplyState>,
    parts: RwLock<HashMap<PartKey, Arc<Part>>>,
    /// Outcomes by (unit, index, slot).
    results: Mutex<Results>,
    changed: tokio::sync::watch::Sender<u64>,
    flushing: Mutex<()>,
    /// One background write pass at a time.
    writing: Mutex<()>,
    /// Appends happened since the last write pass began.
    unwritten: AtomicBool,
    policies: Mutex<HashMap<(u64, u64), Policy>>,
    /// What the note blobs ask about this log's references (kept alive
    /// with the log; the blobs hold it weakly).
    holder: std::sync::OnceLock<Arc<dyn BlobHolder>>,
}

/// The node's stream log. Cheap to clone.
#[derive(Clone)]
pub struct SegLog {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for SegLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegLog")
            .field("dir", &self.inner.dir)
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn io_err(what: &str, e: &io::Error) -> SprigError {
    SprigError::internal(format!("stream log: {what}: {e}"))
}

/// Milliseconds since the Unix epoch.
#[must_use]
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Results kept for producers that stopped waiting.
const RESULTS_KEPT: usize = 100_000;

/// Append outcomes waiting for their proposers, dropped oldest-applied
/// first past a cap. Every replica records the outcome of every append it
/// applies, and nobody waits for the ones other nodes proposed, so the cap
/// must drop by age: dropping by key would drop the lowest unit's fresh
/// outcomes (a partition group led here) while other units' unclaimed ones
/// pile up, and its producers would hear "append lost".
struct Results {
    by_key: HashMap<(u64, u64, u32), Outcome>,
    /// Keys in the order they were applied (some already taken).
    order: std::collections::VecDeque<(u64, u64, u32)>,
    kept: usize,
}

impl Results {
    fn new(kept: usize) -> Results {
        Results {
            by_key: HashMap::new(),
            order: std::collections::VecDeque::new(),
            kept,
        }
    }

    fn extend(&mut self, outs: Vec<((u64, u64, u32), Outcome)>) {
        for (k, o) in outs {
            self.by_key.insert(k, o);
            self.order.push_back(k);
        }
        while self.order.len() > self.kept {
            if let Some(k) = self.order.pop_front() {
                self.by_key.remove(&k);
            }
        }
    }

    fn take(&mut self, k: &(u64, u64, u32)) -> Option<Outcome> {
        let o = self.by_key.remove(k);
        // Taken in apply order (the usual case): forget the key too.
        if o.is_some() && self.order.front() == Some(k) {
            self.order.pop_front();
        }
        o
    }
}

/// The apply observer the engine calls.
struct Applier(Weak<Inner>);

impl ApplyObserver for Applier {
    fn applied(&self, unit: sprig_engine::UnitId, entries: &[LogEntry]) {
        if let Some(i) = self.0.upgrade() {
            // A stream append rides on its tenant's unit (older ones on
            // the node unit): every unit's index sequence is tracked.
            i.apply(unit.0, entries);
        }
    }
}

/// Tells the note blobs which blob files the segments refer to.
struct Holder(Weak<Inner>);

impl BlobHolder for Holder {
    fn in_use(&self) -> BTreeSet<u64> {
        let Some(inner) = self.0.upgrade() else {
            return BTreeSet::new();
        };
        let parts: Vec<Arc<Part>> = inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        let mut ids = BTreeSet::new();
        for p in parts {
            for s in &p.lock().segments {
                ids.extend(s.blob_ids().iter().copied());
            }
        }
        ids
    }
}

/// Registers the log with its note blobs as the holder of the files its
/// segments refer to.
fn hold_blobs(inner: &Arc<Inner>) {
    if let Some(b) = &inner.cfg.blobs {
        let h: Arc<dyn BlobHolder> = Arc::new(Holder(Arc::downgrade(inner)));
        b.set_holder(Arc::downgrade(&h));
        let _ = inner.holder.set(h);
    }
}

/// Takes a new leader epoch for a unit this node starts to lead.
struct Leadership(Weak<Inner>);

impl sprig_engine::leader::LeaderListener for Leadership {
    fn leader_changed(&self, unit: sprig_engine::UnitId, epoch: u64) {
        let Some(inner) = self.0.upgrade() else {
            return;
        };
        if epoch == 0 {
            return;
        }
        if inner.engine.is_replicated_unit(unit) {
            // The Raft term: every replica agrees on it, and it only grows,
            // so a client never sees a new leader's epoch below the old
            // one's (Kafka clients drop such Metadata as stale).
            let mut a = lock(&inner.apply);
            let t = term_epoch(epoch);
            let e = a.unit_epochs.entry(unit.0).or_insert(t);
            *e = (*e).max(t);
            return;
        }
        {
            let mut a = lock(&inner.apply);
            a.epoch += 1;
            let e = a.epoch;
            a.unit_epochs.insert(unit.0, e);
            a.dirty = true;
        }
        // Recorded before any append uses it: a restart starts above it.
        if let Err(e) = (SegLog { inner }).flush() {
            tracing::warn!(error = %e, unit = unit.0, "stream log: recording a new leader epoch failed");
        }
    }
}

/// The stream log's part of a unit snapshot: the partitions of the unit's
/// tenant, with their segment files.
struct SnapshotPart(Weak<Inner>);

/// What a snapshot's stream part holds before the segment bytes (each
/// partition's segments in order, `len` bytes each).
#[derive(Debug, Serialize, Deserialize)]
struct UnitStreams {
    /// The unit's index the partitions are at (the snapshot's or later).
    applied: u64,
    dropped: Vec<(u64, u64)>,
    parts: Vec<PartMeta>,
}

impl sprig_engine::snapshot::UnitSnapshotPart for SnapshotPart {
    fn name(&self) -> &'static str {
        "streams"
    }

    fn export(&self, unit: sprig_engine::UnitId, index: u64, out: &mut dyn Write) -> Result<()> {
        let inner = self
            .0
            .upgrade()
            .ok_or_else(|| SprigError::internal("stream log: closed"))?;
        inner.export_unit(unit.0, index, out)
    }

    fn ingest(
        &self,
        unit: sprig_engine::UnitId,
        index: u64,
        input: &mut dyn io::Read,
    ) -> Result<()> {
        let inner = self
            .0
            .upgrade()
            .ok_or_else(|| SprigError::internal("stream log: closed"))?;
        SegLog { inner }.ingest_unit(unit.0, index, input)
    }

    fn retenant(&self, bytes: &[u8], from: u64, to: u64) -> Result<Option<Vec<u8>>> {
        retenant_unit_streams(bytes, from, to).map(Some)
    }

    fn carry(&self, bytes: &[u8], unit: sprig_engine::UnitId) -> Result<bool> {
        let inner = self
            .0
            .upgrade()
            .ok_or_else(|| SprigError::internal("stream log: closed"))?;
        SegLog { inner }.carry_unit(bytes, unit.0)?;
        Ok(true)
    }

    fn can_carry(&self) -> bool {
        true
    }

    fn check_carry_target(&self, bytes: Option<&[u8]>, unit: sprig_engine::UnitId) -> Result<()> {
        let inner = self
            .0
            .upgrade()
            .ok_or_else(|| SprigError::internal("stream log: closed"))?;
        SegLog { inner }.check_carry_target(bytes, unit.0)
    }

    fn holds_records(&self, bytes: &[u8]) -> bool {
        unit_streams_head(bytes).is_ok_and(|(h, _)| {
            h.parts
                .iter()
                .any(|p| p.next_offset > p.log_start || p.segments.iter().any(|s| s.len > 0))
        })
    }

    fn forget(&self, unit: sprig_engine::UnitId) {
        if let Some(inner) = self.0.upgrade() {
            let n = SegLog { inner }.forget_unit(unit.0);
            if n > 0 {
                tracing::info!(
                    unit = unit.0,
                    partitions = n,
                    "stream log: dropped a departed unit's partitions"
                );
            }
        }
    }
}

/// A unit's snapshot holds only its own tenant's partitions: one naming
/// another tenant would overwrite that tenant's files (a restore into
/// another tenant that didn't move its parts, SE1675). The node unit (where
/// appends rode before tenant units) is not checked.
fn own_tenant_only(unit: u64, head: &UnitStreams) -> Result<()> {
    if unit == sprig_engine::NODE_UNIT.0 {
        return Ok(());
    }
    match head
        .parts
        .iter()
        .find(|pm| !holds_tenant(unit, pm.key.tenant))
    {
        None => Ok(()),
        Some(pm) => Err(SprigError::internal(format!(
            "stream log: a snapshot of unit {unit} holds stream {} partition {} of tenant {}; \
             refused (it would write another tenant's partitions)",
            pm.key.stream, pm.key.partition, pm.key.tenant
        ))),
    }
}

/// A unit's stream part (what [`Inner::export_unit`] wrote): its head and
/// where the segment bytes start.
fn unit_streams_head(bytes: &[u8]) -> Result<(UnitStreams, usize)> {
    let bad = || SprigError::internal("stream log: snapshot is corrupt");
    let n = bytes
        .get(..4)
        .and_then(|b| b.try_into().ok())
        .map(u32::from_be_bytes)
        .ok_or_else(bad)? as usize;
    let body = bytes.get(4..4 + n).ok_or_else(bad)?;
    let head: UnitStreams = serde_json::from_slice(body)
        .map_err(|e| SprigError::internal(format!("stream log: snapshot is corrupt: {e}")))?;
    Ok((head, 4 + n))
}

/// Each partition of a unit's stream part (head `head`, segment bytes
/// from `at`) with its batches: (base offset, bytes).
fn part_batches<'a>(
    bytes: &'a [u8],
    head: &'a UnitStreams,
    mut at: usize,
) -> Result<Vec<(&'a PartMeta, Vec<(i64, &'a [u8])>)>> {
    let bad = || SprigError::internal("stream log: a restored part is malformed");
    let mut out = Vec::with_capacity(head.parts.len());
    for pm in &head.parts {
        let body: usize = pm
            .segments
            .iter()
            .map(|s| usize::try_from(s.len).unwrap_or(usize::MAX))
            .sum();
        let end = at.checked_add(body).ok_or_else(bad)?;
        let seg = bytes.get(at..end).ok_or_else(bad)?;
        at = end;
        let mut batches = Vec::new();
        let mut i = 0usize;
        while i < seg.len() {
            let h = batch::Head::parse(&seg[i..]).ok_or_else(bad)?;
            let b = seg.get(i..i + h.total).ok_or_else(bad)?;
            batches.push((h.base_offset, b));
            i += h.total;
        }
        out.push((pm, batches));
    }
    Ok(out)
}

/// Whether two batches are the same records at the same offsets: equal
/// but for the leader epoch (bytes 12..16), which an append stamps
/// outside the CRC.
fn same_batch(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.len() >= 16 && a[..12] == b[..12] && a[16..] == b[16..]
}

/// A unit's stream part moved from tenant `from` to tenant `to`, for a
/// restore into another tenant (SE1675): every partition's key and the
/// dropped streams name the new tenant; the segment bytes (Kafka batches)
/// name none and are kept as they are.
///
/// # Errors
/// The bytes are malformed, or a partition belongs to a tenant other than
/// `from`.
fn retenant_unit_streams(bytes: &[u8], from: u64, to: u64) -> Result<Vec<u8>> {
    let (mut head, at) = unit_streams_head(bytes)?;
    for pm in &mut head.parts {
        if pm.key.tenant != from {
            return Err(SprigError::internal(format!(
                "stream log: a backup of tenant {from} holds a partition of tenant {}",
                pm.key.tenant
            )));
        }
        pm.key.tenant = to;
    }
    for d in &mut head.dropped {
        if d.0 == from {
            d.0 = to;
        }
    }
    let body = serde_json::to_vec(&head)
        .map_err(|e| SprigError::internal(format!("stream log: snapshot: {e}")))?;
    let mut out = Vec::with_capacity(bytes.len() + 16);
    out.extend_from_slice(&u32::try_from(body.len()).unwrap_or(u32::MAX).to_be_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&bytes[at..]);
    Ok(out)
}

impl Inner {
    /// The unit carrying `key`'s appends.
    fn unit_of_part(&self, key: &PartKey) -> u64 {
        part_unit(self.groups, key)
    }

    /// Writes `unit`'s partitions as of its index `index` or later.
    fn export_unit(&self, unit: u64, index: u64, out: &mut dyn Write) -> Result<()> {
        self.export_unit_within(unit, index, out, EXPORT_WAIT)
    }

    /// [`Inner::export_unit`], waiting up to `wait` for the log to catch up.
    fn export_unit_within(
        &self,
        unit: u64,
        index: u64,
        out: &mut dyn Write,
        wait: Duration,
    ) -> Result<()> {
        // The stream log applies after the store: wait until it has
        // applied through the snapshot's index (a unit that never had an
        // append here has nothing to wait for). Past the wait the export is
        // refused as retryable (a backup or restore asked again goes on).
        let deadline = std::time::Instant::now() + wait;
        loop {
            let a = lock(&self.apply);
            if !a.floored.contains(&unit) || a.applied.get(&unit).is_some_and(|x| *x >= index) {
                break;
            }
            drop(a);
            if std::time::Instant::now() >= deadline {
                let a = lock(&self.apply);
                let msg = format!(
                    "stream log: not caught up with unit {unit}'s snapshot index {index} (applied here: {:?}, ingested: {:?}, the store's: {})",
                    a.applied.get(&unit),
                    a.ingested.get(&unit),
                    self.engine.last_applied_of(sprig_engine::UnitId(unit)),
                );
                drop(a);
                tracing::warn!("{msg}");
                return Err(SprigError::new(
                    SprigCode::ShardBusy,
                    format!("{msg}; retry"),
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        // One point: no append applies while the partitions are read. Blob
        // segments go out as plain ones (their batches' bytes).
        let (head, segs) = {
            let a = lock(&self.apply);
            let applied = a.applied.get(&unit).copied().unwrap_or(index).max(index);
            let parts: Vec<(PartKey, Arc<Part>)> = self
                .parts
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .filter(|(k, _)| self.unit_of_part(k) == unit)
                .map(|(k, p)| (*k, Arc::clone(p)))
                .collect();
            let mut metas = Vec::with_capacity(parts.len());
            let mut segs: Vec<Segment> = Vec::new();
            for (k, p) in parts {
                let mut st = p.lock();
                // The snapshot reads the files: pending batches go in first.
                for s in &mut st.segments {
                    s.write_out()
                        .map_err(|e| io_err("snapshot: write segment", &e))?;
                }
                let mut m = meta_of(k, &st);
                for (sm, s) in m.segments.iter_mut().zip(&st.segments) {
                    sm.len = s.len;
                    sm.refs = false;
                }
                metas.push(m);
                // A copy reads what the segment held now, even if a
                // compaction or retention replaces or removes the file.
                segs.extend(st.segments.iter().map(Segment::read_copy));
            }
            let head = UnitStreams {
                applied,
                dropped: a
                    .dropped
                    .iter()
                    .filter(|(t, _)| holds_tenant(unit, *t))
                    .copied()
                    .collect(),
                parts: metas,
            };
            (head, segs)
        };
        let body = serde_json::to_vec(&head)
            .map_err(|e| SprigError::internal(format!("stream log: snapshot: {e}")))?;
        let w =
            |out: &mut dyn Write, b: &[u8]| out.write_all(b).map_err(|e| io_err("snapshot", &e));
        w(
            out,
            &u32::try_from(body.len()).unwrap_or(u32::MAX).to_be_bytes(),
        )?;
        w(out, &body)?;
        let mut buf = vec![0u8; 1 << 20];
        for s in segs {
            let mut at = 0u64;
            while at < s.len {
                let n = usize::try_from((s.len - at).min(buf.len() as u64)).unwrap_or(buf.len());
                s.read_bytes(&mut buf[..n], at)
                    .map_err(|e| io_err("snapshot: read segment", &e))?;
                w(out, &buf[..n])?;
                at += n as u64;
            }
        }
        Ok(())
    }
}

/// How long a unit's export waits for the stream log to apply through the
/// snapshot's index.
const EXPORT_WAIT: Duration = Duration::from_secs(30);

/// The most bytes of restored batches one log entry carries.
const CARRY_ENTRY_BYTES: usize = 4 << 20;

impl SegLog {
    /// Writes a unit's stream part (what [`Inner::export_unit`] wrote, for
    /// this unit's tenant) into `unit` through its log (SE1678): per
    /// partition a mark where it starts, every stored batch at the offset it
    /// had (its key, value, headers, timestamps and producer fields as
    /// stored), and a mark that sets the log start as the source had it. A
    /// batch already there (a restore run again after a crash) is skipped,
    /// so nothing is written twice. Then waits until this node applied them
    /// and checks every partition's offsets.
    ///
    /// # Errors
    /// The part is malformed or names another tenant, the log refused a
    /// proposal (this node doesn't lead `unit`), or a partition's offsets
    /// differ from the source's afterwards.
    #[allow(clippy::too_many_lines)] // the walk over partitions and batches
    fn carry_unit(&self, bytes: &[u8], unit: u64) -> Result<()> {
        let (head, at) = unit_streams_head(bytes)?;
        own_tenant_only(unit, &head)?;
        let now = now_ms();
        let mut entry = Payload::with_capacity(CARRY_ENTRY_BYTES + 64);
        let mut tickets = Vec::new();
        let send = |p: Payload, tickets: &mut Vec<sprig_engine::log::Ticket>| -> Result<()> {
            if p.is_empty() {
                return Ok(());
            }
            let t = self.inner.engine.consensus().propose(
                sprig_engine::UnitId(unit),
                p.into_bytes(),
                self.inner.cfg.durability,
            )?;
            tickets.push(t);
            if tickets.len() >= 8 {
                for t in tickets.drain(..) {
                    t.wait_applied()?;
                }
            }
            Ok(())
        };
        for (pm, batches) in part_batches(bytes, &head, at)? {
            let first = batches.first().map_or(pm.next_offset, |(b, _)| *b);
            let mut notes = vec![note::encode_restore(pm.key, now, first, first, &[])];
            notes.extend(
                batches
                    .iter()
                    .map(|(base, b)| note::encode_restore(pm.key, now, *base, 0, b)),
            );
            notes.push(note::encode_restore(
                pm.key,
                now,
                pm.next_offset,
                pm.log_start,
                &[],
            ));
            for n in notes {
                if entry.len() + n.len() > CARRY_ENTRY_BYTES && !entry.is_empty() {
                    let full = std::mem::replace(
                        &mut entry,
                        Payload::with_capacity(CARRY_ENTRY_BYTES + 64),
                    );
                    send(full, &mut tickets)?;
                }
                entry.note(&n);
            }
        }
        send(entry, &mut tickets)?;
        let last = tickets.last().map(sprig_engine::log::Ticket::index);
        for t in tickets.drain(..) {
            t.wait_applied()?;
        }
        // The stream log applies after the store: wait for it, then check.
        if let Some(last) = last {
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while lock(&self.inner.apply)
                .applied
                .get(&unit)
                .is_none_or(|a| *a < last)
            {
                if std::time::Instant::now() >= deadline {
                    return Err(SprigError::internal(
                        "stream log: a restore's records weren't applied in time",
                    ));
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        for pm in &head.parts {
            let b = self.bounds(pm.key);
            if b.high_watermark != pm.next_offset || b.log_start != pm.log_start {
                return Err(SprigError::internal(format!(
                    "stream log: restored stream {} partition {} stands at [{}, {}), the backup at \
                     [{}, {})",
                    pm.key.stream,
                    pm.key.partition,
                    b.log_start,
                    b.high_watermark,
                    pm.log_start,
                    pm.next_offset
                )));
            }
        }
        Ok(())
    }

    /// Before a restore writes anything (SE1684): carrying `bytes` (the
    /// backup's part of the unit, moved to the target tenant; none if it
    /// has no streams there) into `unit` must give exactly the backup's
    /// partitions. A carry skips a batch below a partition's next offset,
    /// so a partition here must be empty below the backup's first batch,
    /// or hold the backup's very batches (a restore that stopped half-way:
    /// the retry resumes, never duplicating), and nothing past them. A
    /// partition the backup lacks must hold no records; a stream dropped
    /// here can't take records again.
    fn check_carry_target(&self, bytes: Option<&[u8]>, unit: u64) -> Result<()> {
        let refuse = |k: &PartKey, why: &str| {
            SprigError::new(
                sprig_common::SprigCode::AdminRequestInvalid,
                format!(
                    "stream {} partition {} of the restore's target {why}: a restore carries a \
                     stream's records only into a partition that is empty or holds the same \
                     records (left by a restore that stopped half-way); restore into a new tenant",
                    k.stream, k.partition
                ),
            )
        };
        let bhead = bytes.map(unit_streams_head).transpose()?;
        let backup = match (&bhead, bytes) {
            (Some((h, at)), Some(b)) => part_batches(b, h, *at)?,
            _ => Vec::new(),
        };
        {
            let a = lock(&self.inner.apply);
            if let Some((pm, _)) = backup
                .iter()
                .find(|(pm, _)| a.dropped.contains(&(pm.key.tenant, pm.key.stream)))
            {
                return Err(refuse(&pm.key, "was dropped here"));
            }
        }
        let held = self
            .inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .any(|k| self.inner.unit_of_part(k) == unit);
        if !held {
            return Ok(());
        }
        let mut mine = Vec::new();
        self.inner.export_unit(unit, 0, &mut mine)?;
        let (th, tat) = unit_streams_head(&mine)?;
        for (t, tb) in part_batches(&mine, &th, tat)? {
            let Some((b, bb)) = backup.iter().find(|(b, _)| b.key == t.key) else {
                if tb.is_empty() {
                    continue;
                }
                return Err(refuse(&t.key, "holds records the backup doesn't have"));
            };
            if t.next_offset > b.next_offset {
                return Err(refuse(&t.key, "stands past the backup's last offset"));
            }
            if t.log_start > b.log_start {
                return Err(refuse(&t.key, "starts after the backup's log start"));
            }
            let skipped: Vec<&(i64, &[u8])> =
                bb.iter().filter(|(o, _)| *o < t.next_offset).collect();
            let same = skipped.len() == tb.len()
                && skipped
                    .iter()
                    .zip(&tb)
                    .all(|((bo, bx), (to, tx))| bo == to && same_batch(bx, tx));
            if !same {
                return Err(refuse(
                    &t.key,
                    "holds records that differ from the backup's",
                ));
            }
        }
        Ok(())
    }

    /// Replaces `unit`'s partitions with a snapshot's (see
    /// [`SnapshotPart`]): files written and synced, then the partitions
    /// taken over, the manifest written.
    #[allow(clippy::too_many_lines)] // the checks, the files, the takeover
    fn ingest_unit(&self, unit: u64, index: u64, input: &mut dyn io::Read) -> Result<()> {
        let r = |input: &mut dyn io::Read, b: &mut [u8]| {
            input
                .read_exact(b)
                .map_err(|e| io_err("snapshot: read", &e))
        };
        let mut n = [0u8; 4];
        r(input, &mut n)?;
        let mut body = vec![0u8; u32::from_be_bytes(n) as usize];
        r(input, &mut body)?;
        let head: UnitStreams = serde_json::from_slice(&body)
            .map_err(|e| SprigError::internal(format!("stream log: snapshot is corrupt: {e}")))?;
        own_tenant_only(unit, &head)?;
        let applied = head.applied.max(index);
        {
            // A snapshot older than what this log already holds of the unit
            // (one handed over late, when the log registered after the
            // engine restored it): the partitions here are newer; keep them.
            let a = lock(&self.inner.apply);
            if a.floored.contains(&unit) && a.applied.get(&unit).is_some_and(|x| *x > applied) {
                tracing::info!(
                    unit,
                    snapshot = applied,
                    held = a.applied.get(&unit).copied().unwrap_or(0),
                    "stream log: a unit snapshot older than the partitions held here; kept them"
                );
                return Ok(());
            }
        }
        // What the unit had here goes first (a follower restoring).
        let old: Vec<PartKey> = self
            .inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .filter(|k| self.inner.unit_of_part(k) == unit)
            .copied()
            .collect();
        for k in &old {
            let _ = fs::remove_dir_all(part_dir(&self.inner.dir, k));
        }
        let mut buf = vec![0u8; 1 << 20];
        for pm in &head.parts {
            let dir = part_dir(&self.inner.dir, &pm.key);
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).map_err(|e| io_err("snapshot: create", &e))?;
            for sm in &pm.segments {
                let path = dir.join(segment::file_name(sm.base));
                let mut f = self
                    .inner
                    .seal(pm.key.tenant)
                    .create(&path)
                    .map_err(|e| io_err("snapshot: create", &e))?
                    .into_cursor(0);
                let mut left = sm.len;
                while left > 0 {
                    let k = usize::try_from(left.min(buf.len() as u64)).unwrap_or(buf.len());
                    r(input, &mut buf[..k])?;
                    f.write_all(&buf[..k])
                        .map_err(|e| io_err("snapshot: write", &e))?;
                    left -= k as u64;
                }
                f.get_ref()
                    .sync_all()
                    .map_err(|e| io_err("snapshot: sync", &e))?;
            }
            sync_dir(&dir);
            if let Some(t) = dir.parent() {
                sync_dir(t);
            }
        }
        sync_dir(&self.inner.dir);
        let mut restored = Vec::with_capacity(head.parts.len());
        for pm in &head.parts {
            restored.push((
                pm.key,
                Arc::new(Part {
                    st: Mutex::new(restore_part(&self.inner, pm)?),
                }),
            ));
        }
        {
            let mut a = lock(&self.inner.apply);
            let mut w = self
                .inner
                .parts
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            for k in &old {
                w.remove(k);
            }
            for (k, p) in restored {
                w.insert(k, p);
            }
            drop(w);
            a.applied.insert(unit, applied);
            a.floored.insert(unit);
            a.ingested.insert(unit, applied);
            if group_of_unit(unit).is_none() {
                a.dropped.retain(|(t, _)| unit_of(*t) != unit);
            }
            a.dropped.extend(head.dropped.iter().copied());
            a.dirty = true;
        }
        self.inner.changed.send_modify(|g| *g += 1);
        self.flush()
    }
}

/// The engine unit holding `tenant`'s keys, and its stream appends.
fn unit_of(tenant: u64) -> u64 {
    Engine::unit_of_tenant(tenant).0
}

/// A Raft term as a Kafka leader epoch.
fn term_epoch(term: u64) -> i32 {
    i32::try_from(term).unwrap_or(i32::MAX)
}

/// Marks a partition group's unit: no tenant id or engine unit has it.
const GROUP_UNIT: u64 = 1 << 62;

/// The unit of `tenant`'s partition group `group` (see
/// [`SegConfig::groups`]). It holds no keys: its log entries carry only
/// stream appends.
#[must_use]
pub fn group_unit(tenant: u64, group: u32) -> u64 {
    GROUP_UNIT | (tenant << 8) | u64::from(group & 0xff)
}

/// The tenant and group of a partition group's unit; `None` for any other
/// unit.
#[must_use]
pub fn group_of_unit(unit: u64) -> Option<(u64, u32)> {
    (unit & GROUP_UNIT != 0 && unit < (1 << 63)).then(|| {
        (
            (unit & !GROUP_UNIT) >> 8,
            u32::try_from(unit & 0xff).unwrap_or(0),
        )
    })
}

/// Whether `unit` carries appends of `tenant`'s streams (its tenant unit or
/// one of its partition groups).
fn holds_tenant(unit: u64, tenant: u64) -> bool {
    group_of_unit(unit).map_or_else(|| unit_of(tenant) == unit, |(t, _)| t == tenant)
}

/// The unit carrying `key`'s appends with `groups` partition groups.
fn part_unit(groups: u32, key: &PartKey) -> u64 {
    if groups == 0 {
        unit_of(key.tenant)
    } else {
        group_unit(key.tenant, key.partition % groups)
    }
}

fn part_dir(root: &Path, k: &PartKey) -> PathBuf {
    root.join(format!("t{}", k.tenant))
        .join(format!("s{}-p{}", k.stream, k.partition))
}

fn sync_dir(p: &Path) {
    if let Ok(f) = fs::File::open(p) {
        let _ = f.sync_all();
    }
}

/// Syncs a directory's entries (a directory that is gone is fine: a dropped
/// stream's).
fn sync_dir_checked(p: &Path) -> io::Result<()> {
    match fs::File::open(p) {
        Ok(f) => f.sync_all(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

impl Inner {
    /// How `tenant`'s segment files are sealed (SE2071); read through the
    /// plaintext cache (SE2077).
    fn seal(&self, tenant: u64) -> Sealer {
        sprig_engine::crypt::sealer_for_tenant(self.engine.keyring(), tenant).cached()
    }

    fn part(&self, k: PartKey) -> Arc<Part> {
        if let Some(p) = self
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&k)
        {
            return Arc::clone(p);
        }
        let mut w = self.parts.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(w.entry(k).or_insert_with(|| {
            Arc::new(Part {
                st: Mutex::new(PartState::new(part_dir(&self.dir, &k), self.seal(k.tenant))),
            })
        }))
    }

    fn existing(&self, k: &PartKey) -> Option<Arc<Part>> {
        self.parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(k)
            .cloned()
    }

    fn policy(&self, tenant: u64, stream: u64) -> Option<Policy> {
        lock(&self.policies).get(&(tenant, stream)).copied()
    }

    /// The apply step for a group of committed entries of `unit`.
    fn apply(&self, unit: u64, entries: &[LogEntry]) {
        let Some(last) = entries.last() else {
            return;
        };
        let mut a = lock(&self.apply);
        let done = a.applied.get(&unit).copied().unwrap_or(0);
        let replicated = self.engine.is_replicated_unit(sprig_engine::UnitId(unit));
        let mut outs = Vec::new();
        for e in entries {
            if e.index <= done {
                continue;
            }
            if replicated {
                let t = term_epoch(e.term);
                let held = a.unit_terms.entry(unit).or_insert(t);
                *held = (*held).max(t);
            }
            let Ok(notes) = sprig_engine::log::payload::notes(&e.data) else {
                continue;
            };
            // Where this node's log store keeps the entry's appends.
            let located = self
                .cfg
                .blobs
                .as_ref()
                .map(|b| (b, b.take_located(unit, e.index, e.term)))
                .filter(|(_, l)| !l.is_empty());
            for (slot, n) in notes.iter().enumerate() {
                let Some(op) = note::decode(n) else {
                    continue;
                };
                let slot = u32::try_from(slot).unwrap_or(u32::MAX);
                let (key, now_ms, log_append_time, batch) = match op {
                    note::Op::Append {
                        key,
                        now_ms,
                        log_append_time,
                        batch,
                    } => (key, now_ms, log_append_time, batch),
                    note::Op::Restore {
                        key,
                        now_ms,
                        base,
                        log_start,
                        batch,
                    } => {
                        let out =
                            self.apply_restore(&mut a, unit, key, now_ms, base, log_start, batch);
                        outs.push(((unit, e.index, slot), out));
                        continue;
                    }
                };
                let blob = located.as_ref().and_then(|(b, l)| {
                    let (_, loc) = l.iter().find(|(s, _)| *s == slot)?;
                    (loc.len as usize == n.len()).then_some(())?;
                    Some(BlobBatch {
                        file: b.file(loc.file)?,
                        at: loc.at + (n.len() - batch.len()) as u64,
                    })
                });
                let out =
                    self.apply_append(&mut a, unit, key, now_ms, log_append_time, batch, blob);
                outs.push(((unit, e.index, slot), out));
            }
        }
        // The outcomes go in before the applied index moves: a waiter that
        // sees the index past its entry must find the entry's outcome, or it
        // reports the append lost though it was appended.
        let appended = !outs.is_empty();
        // A unit this replica never proposed to (it follows the unit's
        // leader) gets a floor before its first append here, as a proposer
        // sets one: the log keeps the unit's entries until a flush has
        // them in files, and a restart catches up from the floor instead
        // of missing what wasn't flushed yet.
        let new_floor = (appended && a.floored.insert(unit)).then(|| {
            a.applied.entry(unit).or_insert(done);
            a.dirty = true;
            entries
                .iter()
                .find(|e| e.index > done)
                .map_or(done, |e| e.index - 1)
        });
        if appended {
            lock(&self.results).extend(outs);
            self.unwritten.store(true, Ordering::Release);
        }
        a.applied.insert(unit, done.max(last.index));
        drop(a);
        if let Some(f) = new_floor {
            let u = sprig_engine::UnitId(unit);
            if self.engine.log_floor_of(u, FLOOR).is_none()
                && let Err(e) = self.engine.set_log_floors(FLOOR, &[(u, f)])
            {
                tracing::warn!(unit, error = %e, "stream log: setting a followed unit's log floor failed");
            }
        }
        // Only appends change what waiters look at (high watermarks and
        // outcomes); other entries of the unit (SQL commits) don't wake them.
        if appended {
            self.changed.send_modify(|g| *g += 1);
        }
    }

    /// The leader epoch appends of `unit` get: on a replicated unit the
    /// newest Raft term this replica knows (its entries' or, where it
    /// leads, its own), never this node's own counter; elsewhere the epoch
    /// this node took when it started or took the unit.
    fn unit_epoch(&self, a: &ApplyState, unit: u64) -> i32 {
        if self.engine.is_replicated_unit(sprig_engine::UnitId(unit)) {
            return a
                .unit_terms
                .get(&unit)
                .copied()
                .max(a.unit_epochs.get(&unit).copied())
                .unwrap_or(0);
        }
        a.unit_epochs
            .get(&unit)
            .copied()
            .unwrap_or(a.epoch_at_start)
    }

    /// A restore's note (SE1678): a stored batch at the offset it had, or a
    /// mark ([`PartState::restore_append`], [`PartState::restore_mark`]).
    #[allow(clippy::too_many_arguments)]
    fn apply_restore(
        &self,
        a: &mut ApplyState,
        unit: u64,
        key: PartKey,
        now_ms: i64,
        base: i64,
        log_start: i64,
        batch: &[u8],
    ) -> Outcome {
        if a.dropped.contains(&(key.tenant, key.stream)) {
            return Outcome::Refused {
                code: part::UNKNOWN_TOPIC_OR_PARTITION,
                message: "the stream was dropped".into(),
            };
        }
        if let Some(why) = &a.broken {
            return Outcome::Refused {
                code: part::STORAGE_ERROR,
                message: why.clone(),
            };
        }
        let p = self.part(key);
        let mut st = p.lock();
        if batch.is_empty() {
            return st.restore_mark(base, log_start);
        }
        let epoch = st.epoch(self.unit_epoch(a, unit));
        let mut bytes = batch.to_vec();
        match st.restore_append(
            &mut bytes,
            base,
            epoch,
            now_ms,
            self.cfg.segment_bytes,
            self.cfg.index_interval,
        ) {
            Ok(o) => o,
            Err(e) => {
                let why = format!("stream segment write failed: {e}");
                tracing::error!(tenant = key.tenant, stream = key.stream, partition = key.partition, error = %e, "stream segment write failed; appends refused until restart");
                a.broken = Some(why.clone());
                Outcome::Refused {
                    code: part::STORAGE_ERROR,
                    message: why,
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_append(
        &self,
        a: &mut ApplyState,
        unit: u64,
        key: PartKey,
        now_ms: i64,
        log_append_time: bool,
        batch: &[u8],
        blob: Option<BlobBatch>,
    ) -> Outcome {
        if a.dropped.contains(&(key.tenant, key.stream)) {
            return Outcome::Refused {
                code: part::UNKNOWN_TOPIC_OR_PARTITION,
                message: "the stream was dropped".into(),
            };
        }
        if let Some(why) = &a.broken {
            return Outcome::Refused {
                code: part::STORAGE_ERROR,
                message: why.clone(),
            };
        }
        let p = self.part(key);
        let mut st = p.lock();
        let epoch = st.epoch(self.unit_epoch(a, unit));
        let mut bytes = batch.to_vec();
        match st.append(
            &mut bytes,
            epoch,
            now_ms,
            log_append_time,
            self.cfg.segment_bytes,
            self.cfg.index_interval,
            blob,
        ) {
            Ok(o) => o,
            Err(e) => {
                let why = format!("stream segment write failed: {e}");
                tracing::error!(tenant = key.tenant, stream = key.stream, partition = key.partition, error = %e, "stream segment write failed; appends refused until restart");
                a.broken = Some(why.clone());
                Outcome::Refused {
                    code: part::STORAGE_ERROR,
                    message: why,
                }
            }
        }
    }
}

impl SegLog {
    /// Opens the stream log in `dir` on `engine`: reads the manifest, cuts
    /// segments back to what it knows, registers with the engine (which
    /// replays the log from the floor), then starts a new leader epoch.
    /// Background work starts with [`SegLog::spawn_background`].
    ///
    /// # Errors
    /// The files or the engine's log can't be read.
    #[allow(clippy::too_many_lines)] // the manifest, the registrations, the replay
    pub fn open(engine: &Engine, dir: impl Into<PathBuf>, cfg: SegConfig) -> Result<SegLog> {
        // A restore into another tenant replays archived appends under the
        // new tenant (SE1679).
        sprig_engine::log::payload::set_note_retenant(note::retenant);
        // A restore to a moment replays an entry of stream notes when they
        // were proposed at or before it (SE2351).
        sprig_engine::log::payload::set_note_time(note::time_ms);
        let dir = dir.into();
        fs::create_dir_all(&dir).map_err(|e| io_err("create dir", &e))?;
        let manifest = read_manifest(&dir)?;
        // Partitions stay in the units they were written through: a log
        // holding partitions keeps its groups whatever the setting says.
        let groups = match &manifest {
            Some(m) if !m.parts.is_empty() => {
                let had = m.groups.unwrap_or(0);
                if had != cfg.groups {
                    tracing::warn!(
                        configured = cfg.groups,
                        kept = had,
                        "stream log: partition groups can't change while the log holds \
                         partitions; keeping the groups it was written with"
                    );
                }
                had
            }
            _ => cfg.groups,
        };
        let (tx, _) = tokio::sync::watch::channel(0u64);
        let inner = Arc::new(Inner {
            engine: engine.clone(),
            dir: dir.clone(),
            groups,
            cfg,
            apply: Mutex::new(ApplyState::default()),
            parts: RwLock::new(HashMap::new()),
            results: Mutex::new(Results::new(RESULTS_KEPT)),
            changed: tx,
            flushing: Mutex::new(()),
            writing: Mutex::new(()),
            unwritten: AtomicBool::new(false),
            policies: Mutex::new(HashMap::new()),
            holder: std::sync::OnceLock::new(),
        });
        // Where each unit's catch-up starts: the manifest's floors, raised
        // to the engine's (a floor set after the manifest was written).
        let node = engine.notes_unit();
        let mut from: BTreeMap<u64, u64> = BTreeMap::new();
        if let Some(m) = &manifest {
            restore(&inner, m)?;
            from.insert(node.0, m.floor);
            for (u, f) in &m.floors {
                from.insert(*u, *f);
            }
            for (u, f) in engine.log_floors(FLOOR) {
                let e = from.entry(u.0).or_insert(f);
                *e = (*e).max(f);
            }
        } else {
            clear_parts(&dir);
            from.insert(node.0, engine.consensus().applied_index(node));
        }
        for (u, f) in &mut from {
            let unit = sprig_engine::UnitId(*u);
            if let Some(held) = catch_up_start(
                *f,
                engine.log_first_index_of(unit),
                engine.last_applied_of(unit),
            ) {
                // The commit log was trimmed past the floor: a binary that
                // didn't keep observer floors ran on this directory. Catch
                // up from what the log still holds; appends in the gap
                // (only a crash before a floor flush leaves any) are gone.
                tracing::warn!(
                    unit = *u,
                    floor = *f,
                    resumed_at = held,
                    parts = manifest.as_ref().map_or(0, |m| m.parts.len()),
                    "stream log: the commit log no longer holds entries above the stream log's \
                     floor (trimmed by a binary that didn't keep it); catching up from the \
                     oldest entry it holds"
                );
                *f = held;
            }
        }
        drop_unheld(&mut from, inner.cfg.held.as_ref(), node.0);
        {
            let mut a = lock(&inner.apply);
            a.applied.clone_from(&from);
            a.floored = from.keys().copied().collect();
            a.ingested.retain(|u, _| from.contains_key(u));
        }
        let listed: Vec<(sprig_engine::UnitId, u64)> = from
            .iter()
            .map(|(u, f)| (sprig_engine::UnitId(*u), *f))
            .collect();
        let tops = engine.observe_units(
            Arc::new(Applier(Arc::downgrade(&inner))) as Arc<dyn ApplyObserver>,
            &listed,
        )?;
        engine.on_leader_change(Arc::new(Leadership(Arc::downgrade(&inner))));
        engine.add_snapshot_part(Arc::new(SnapshotPart(Arc::downgrade(&inner))));
        // After the restore above: the blobs may now remove files these
        // segments don't refer to.
        hold_blobs(&inner);
        let log = SegLog { inner };
        {
            let mut a = lock(&log.inner.apply);
            for (u, top) in tops {
                let e = a.applied.entry(u.0).or_insert(top);
                *e = (*e).max(top);
            }
            a.epoch += 1;
            a.epoch_at_start = a.epoch;
            a.dirty = true;
        }
        log.flush()?;
        Ok(log)
    }

    /// The engine.
    #[must_use]
    pub fn engine(&self) -> &Engine {
        &self.inner.engine
    }

    /// Sets a stream's policy (retention, compaction, timestamps).
    pub fn set_policy(&self, tenant: u64, stream: u64, p: Policy) {
        lock(&self.inner.policies).insert((tenant, stream), p);
    }

    /// The newest leader epoch on this node.
    #[must_use]
    pub fn epoch(&self) -> i32 {
        lock(&self.inner.apply).epoch
    }

    /// The leader epoch of `tenant`'s partitions in its own unit on this
    /// node.
    #[must_use]
    pub fn epoch_of(&self, tenant: u64) -> i32 {
        self.inner
            .unit_epoch(&lock(&self.inner.apply), unit_of(tenant))
    }

    /// The leader epoch of `key`'s partition on this node.
    #[must_use]
    pub fn epoch_of_part(&self, key: PartKey) -> i32 {
        self.inner
            .unit_epoch(&lock(&self.inner.apply), self.inner.unit_of_part(&key))
    }

    /// The engine unit carrying `key`'s appends: its tenant's unit, or with
    /// partition groups its group's unit ([`group_unit`]).
    #[must_use]
    pub fn unit_of_part(&self, key: PartKey) -> u64 {
        self.inner.unit_of_part(&key)
    }

    /// The units whose floors this log keeps (every unit that ever
    /// appended here and wasn't forgotten).
    #[must_use]
    pub fn floored_units(&self) -> Vec<u64> {
        lock(&self.inner.apply).floored.iter().copied().collect()
    }

    /// Forgets `unit` on this node: its replica left the node (its tenant
    /// was deleted, or its copy moved to another node). Its partitions'
    /// files go and its floor is no longer kept, so later manifest writes
    /// don't wait for a commit log this node no longer has for it. Returns
    /// how many partitions it held.
    pub fn forget_unit(&self, unit: u64) -> usize {
        let gone: Vec<PartKey> = {
            let mut a = lock(&self.inner.apply);
            let mut w = self
                .inner
                .parts
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let gone: Vec<PartKey> = w
                .keys()
                .filter(|k| self.inner.unit_of_part(k) == unit)
                .copied()
                .collect();
            for k in &gone {
                w.remove(k);
            }
            drop(w);
            a.applied.remove(&unit);
            a.floored.remove(&unit);
            a.ingested.remove(&unit);
            a.unit_terms.remove(&unit);
            a.unit_epochs.remove(&unit);
            // A tenant's unit takes its dropped-stream markers along, as an
            // ingest replaces them: stream ids are numbered in the unit's
            // records, so markers kept past the unit refused a later
            // stream given the same id (a tenant created again over this
            // node's engine, SE1257).
            if group_of_unit(unit).is_none() {
                a.dropped.retain(|(t, _)| unit_of(*t) != unit);
            }
            a.dirty = true;
            gone
        };
        // The manifest without them first (a restart must not find them
        // listed with their files gone), then the files.
        if let Err(e) = self.flush() {
            tracing::warn!(unit, error = %e, "stream log: the manifest wasn't written after a unit left; the next flush writes it");
        }
        for k in &gone {
            let _ = fs::remove_dir_all(part_dir(&self.inner.dir, k));
        }
        self.inner.changed.send_modify(|g| *g += 1);
        gone.len()
    }

    /// [`SegLog::forget_unit`] for every unit that holds partitions of
    /// `tenant` (a dropped tenant, SE2227). Returns how many partitions
    /// went.
    pub fn forget_tenant(&self, tenant: u64) -> usize {
        let units: std::collections::BTreeSet<u64> = self
            .inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .filter(|k| k.tenant == tenant)
            .map(|k| self.inner.unit_of_part(k))
            .collect();
        let n = units.into_iter().map(|u| self.forget_unit(u)).sum();
        // The tenant's folder goes too once the manifest lists none of its
        // partitions (leftovers in it are files nothing reads).
        let none_left = !self
            .inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .any(|k| k.tenant == tenant);
        if none_left {
            let _ = fs::remove_dir_all(self.inner.dir.join(format!("t{tenant}")));
            sync_dir(&self.inner.dir);
        }
        n
    }

    /// The partition groups in force (see [`SegConfig::groups`]).
    #[must_use]
    pub fn groups(&self) -> u32 {
        self.inner.groups
    }

    /// Makes sure `unit`'s log keeps entries for this log before an append
    /// rides on it: a floor at its applied index, set once.
    fn ensure_floor(&self, unit: u64) -> Result<()> {
        if lock(&self.inner.apply).floored.contains(&unit) {
            return Ok(());
        }
        let e = &self.inner.engine;
        let u = sprig_engine::UnitId(unit);
        let at = e.consensus().applied_index(u);
        if e.log_floor_of(u, FLOOR).is_none() {
            e.set_log_floors(FLOOR, &[(u, at)])?;
        }
        let mut a = lock(&self.inner.apply);
        a.floored.insert(unit);
        a.applied.entry(unit).or_insert(at);
        Ok(())
    }

    /// The batch as it goes into the log (see [`SegConfig::compress`]).
    fn stored<'a>(&self, batch: &'a [u8]) -> std::borrow::Cow<'a, [u8]> {
        match self.inner.cfg.compress.then(|| batch::lz4(batch)).flatten() {
            Some(z) => std::borrow::Cow::Owned(z),
            None => std::borrow::Cow::Borrowed(batch),
        }
    }

    /// Proposes one batch (a whole, checked magic-2 batch) for `key`.
    ///
    /// # Errors
    /// The log refused it (closed).
    pub fn propose(&self, key: PartKey, batch: &[u8]) -> Result<Pending> {
        let lat = self
            .inner
            .policy(key.tenant, key.stream)
            .is_some_and(|p| p.log_append_time);
        let unit = self.inner.unit_of_part(&key);
        self.ensure_floor(unit)?;
        let mut p = Payload::with_capacity(batch.len() + 48);
        p.note(&note::encode_append(
            key,
            now_ms(),
            lat,
            &self.stored(batch),
        ));
        let t = self.inner.engine.consensus().propose(
            sprig_engine::UnitId(unit),
            p.into_bytes(),
            self.inner.cfg.durability,
        )?;
        Ok(Pending {
            unit,
            index: t.index(),
            slot: 0,
        })
    }

    /// Proposes several batches in one log entry: they are in the log
    /// together or not at all (a multi-row SQL publish over several
    /// partitions). One pending append per batch, in order. Batches of
    /// several tenants commit together through an engine transaction
    /// across their units.
    ///
    /// # Errors
    /// The log refused the entry.
    pub fn propose_many(&self, batches: &[(PartKey, Vec<u8>)]) -> Result<Vec<Pending>> {
        let mut tenants: Vec<u64> = batches
            .iter()
            .map(|(k, _)| self.inner.unit_of_part(k))
            .collect();
        tenants.sort_unstable();
        tenants.dedup();
        if tenants.len() > 1 {
            return self.propose_across(batches);
        }
        let now = now_ms();
        // One payload for the statement's unit.
        let mut units: Vec<(u64, Payload, u32)> = Vec::new();
        let mut at: Vec<(usize, u32)> = Vec::with_capacity(batches.len());
        for (key, batch) in batches {
            let unit = self.inner.unit_of_part(key);
            self.ensure_floor(unit)?;
            let lat = self
                .inner
                .policy(key.tenant, key.stream)
                .is_some_and(|p| p.log_append_time);
            let i = if let Some(i) = units.iter().position(|(u, ..)| *u == unit) {
                i
            } else {
                units.push((unit, Payload::with_capacity(batch.len() + 48), 0));
                units.len() - 1
            };
            let part = &mut units[i];
            part.1
                .note(&note::encode_append(*key, now, lat, &self.stored(batch)));
            at.push((i, part.2));
            part.2 += 1;
        }
        let ids: Vec<u64> = units.iter().map(|(u, ..)| *u).collect();
        let parts: Vec<(sprig_engine::UnitId, Vec<u8>)> = units
            .into_iter()
            .map(|(u, p, _)| (sprig_engine::UnitId(u), p.into_bytes()))
            .collect();
        let tickets = self
            .inner
            .engine
            .consensus()
            .propose_many(parts, self.inner.cfg.durability)?;
        Ok(at
            .into_iter()
            .map(|(i, slot)| Pending {
                unit: ids[i],
                index: tickets[i].index(),
                slot,
            })
            .collect())
    }

    /// [`SegLog::propose_many`] over several tenants: one engine
    /// transaction carrying every batch as a note of its tenant's unit.
    fn propose_across(&self, batches: &[(PartKey, Vec<u8>)]) -> Result<Vec<Pending>> {
        let mut t = self.inner.engine.begin(sprig_engine::txn::TxnOptions {
            durability: Some(self.inner.cfg.durability),
            ..sprig_engine::txn::TxnOptions::default()
        })?;
        let mut at = Vec::with_capacity(batches.len());
        for (key, batch) in batches {
            let slot = self.append_in(&mut t, *key, batch)?;
            at.push((self.inner.unit_of_part(key), slot));
        }
        let c = t.commit()?;
        at.into_iter()
            .map(|(unit, slot)| {
                let index = c
                    .log_ticket_of(unit)
                    .map(sprig_engine::log::Ticket::index)
                    .ok_or_else(|| {
                        SprigError::internal("stream append: no log entry for a unit")
                    })?;
                Ok(Pending { unit, index, slot })
            })
            .collect()
    }

    /// Adds an append of `batch` to `txn`: it happens when (and if) the
    /// transaction commits, in commit order, atomically with its writes (a
    /// publish inside a SQL transaction). Returns the note's slot; after the
    /// commit, [`SegLog::outcome`] with the commit's log index and the slot
    /// gives the offsets.
    ///
    /// # Errors
    /// The transaction is not active.
    pub fn append_in(
        &self,
        txn: &mut sprig_engine::txn::Txn,
        key: PartKey,
        batch: &[u8],
    ) -> Result<u32> {
        let lat = self
            .inner
            .policy(key.tenant, key.stream)
            .is_some_and(|p| p.log_append_time);
        let unit = self.inner.unit_of_part(&key);
        self.ensure_floor(unit)?;
        // A note "for tenant t" rides on the unit named by `t`'s key bytes:
        // the tenant's unit, or a partition group's unit by its own id.
        let owner = if unit == unit_of(key.tenant) {
            key.tenant
        } else {
            unit
        };
        let slot = u32::try_from(txn.notes_for_tenant(owner)).unwrap_or(u32::MAX);
        txn.add_note_for_tenant(
            owner,
            note::encode_append(key, now_ms(), lat, &self.stored(batch)),
        )?;
        Ok(slot)
    }

    /// The outcome of a proposed append, waiting until it is applied or
    /// `deadline`; `None` at the deadline (it may still be appended: an
    /// idempotent retry then finds it).
    pub async fn outcome(&self, p: Pending, deadline: tokio::time::Instant) -> Option<Outcome> {
        let mut rx = self.inner.changed.subscribe();
        let at = (p.unit, p.index, p.slot);
        loop {
            rx.borrow_and_update();
            if let Some(o) = lock(&self.inner.results).take(&at) {
                return Some(o);
            }
            let applied = lock(&self.inner.apply)
                .applied
                .get(&p.unit)
                .copied()
                .unwrap_or(0);
            if applied >= p.index {
                // Applied, but no outcome: the entry carried no note we
                // read, or the outcome was dropped as too old (more than
                // `RESULTS_KEPT` appends applied since).
                if let Some(o) = lock(&self.inner.results).take(&at) {
                    return Some(o);
                }
                return Some(Outcome::Refused {
                    code: part::STORAGE_ERROR,
                    message: "append lost".into(),
                });
            }
            if tokio::time::timeout_at(deadline, rx.changed())
                .await
                .is_err()
            {
                return None;
            }
        }
    }

    /// Proposes and waits (tests, SQL publishes).
    ///
    /// # Errors
    /// The log refused it, or it was not applied in `wait`.
    pub async fn append(&self, key: PartKey, batch: &[u8], wait: Duration) -> Result<Outcome> {
        let p = self.propose(key, batch)?;
        self.outcome(p, tokio::time::Instant::now() + wait)
            .await
            .ok_or_else(|| SprigError::internal("stream append: timed out waiting for the log"))
    }

    /// A partition's bounds (zeros for one never written).
    #[must_use]
    pub fn bounds(&self, key: PartKey) -> Bounds {
        let epoch = self.epoch_of_part(key);
        match self.inner.existing(&key) {
            None => Bounds {
                log_start: 0,
                high_watermark: 0,
                epoch,
            },
            Some(p) => {
                let st = p.lock();
                Bounds {
                    log_start: st.log_start,
                    high_watermark: st.next_offset,
                    epoch: st.epoch(epoch),
                }
            }
        }
    }

    /// Whole stored batches from the one holding `offset`, at most
    /// `max_bytes` (the first whatever its size).
    ///
    /// # Errors
    /// `Err(Ok(OutOfRange))` outside the bounds; `Err(Err(_))` when the
    /// files can't be read.
    pub fn read(
        &self,
        key: PartKey,
        offset: i64,
        max_bytes: usize,
    ) -> std::result::Result<(Bounds, Vec<u8>), std::result::Result<OutOfRange, SprigError>> {
        let epoch = self.epoch_of_part(key);
        let Some(p) = self.inner.existing(&key) else {
            let b = Bounds {
                log_start: 0,
                high_watermark: 0,
                epoch,
            };
            return if offset == 0 {
                Ok((b, Vec::new()))
            } else {
                Err(Ok(OutOfRange(b)))
            };
        };
        let (b, view) = {
            let st = p.lock();
            let b = Bounds {
                log_start: st.log_start,
                high_watermark: st.next_offset,
                epoch: st.epoch(epoch),
            };
            if offset < b.log_start || offset > b.high_watermark {
                return Err(Ok(OutOfRange(b)));
            }
            if offset == b.high_watermark {
                return Ok((b, Vec::new()));
            }
            let v = st.view(offset).map_err(|e| Err(io_err("read", &e)))?;
            (b, v)
        };
        match view {
            None => Ok((b, Vec::new())),
            Some(v) => v
                .read(max_bytes)
                .map(|bytes| (b, bytes))
                .map_err(|e| Err(io_err("read", &e))),
        }
    }

    /// Waits until a partition of `beyond` has a high watermark above its
    /// offset, or `deadline`.
    pub async fn wait(&self, beyond: &[(PartKey, i64)], deadline: tokio::time::Instant) {
        let mut rx = self.inner.changed.subscribe();
        loop {
            rx.borrow_and_update();
            if beyond
                .iter()
                .any(|(k, o)| self.bounds(*k).high_watermark > *o)
            {
                return;
            }
            if tokio::time::timeout_at(deadline, rx.changed())
                .await
                .is_err()
            {
                return;
            }
        }
    }

    /// The first record whose timestamp is at least `ts`: (offset,
    /// timestamp). `ts = -3`: the record with the largest timestamp.
    ///
    /// # Errors
    /// The files can't be read or hold a malformed batch.
    pub fn offset_for_time(&self, key: PartKey, ts: i64) -> Result<Option<(i64, i64)>> {
        let Some(p) = self.inner.existing(&key) else {
            return Ok(None);
        };
        let st = p.lock();
        let decode = |bytes: &[u8]| {
            sprig_proto_kafka::records::RecordBatch::decode(
                &mut sprig_proto_kafka::wire::Reader::new(bytes),
                256 << 20,
            )
            .map_err(|e| SprigError::internal(format!("stream log: stored batch: {e}")))
        };
        if ts == -3 {
            let mut best: Option<(i64, i64)> = None;
            for s in &st.segments {
                for (pos, h) in s.heads().map_err(|e| io_err("read", &e))? {
                    if h.next_offset() <= st.log_start || best.is_some_and(|b| b.1 >= h.max_ts) {
                        continue;
                    }
                    let b = decode(&s.batch_at(pos, &h).map_err(|e| io_err("read", &e))?)?;
                    for r in &b.records {
                        let o = b.base_offset + i64::from(r.offset_delta);
                        let t = if h.attributes & batch::ATTR_LOG_APPEND_TIME != 0 {
                            h.max_ts
                        } else {
                            b.base_timestamp + r.timestamp_delta
                        };
                        if o >= st.log_start && best.is_none_or(|x| t > x.1) {
                            best = Some((o, t));
                        }
                    }
                }
            }
            return Ok(best);
        }
        for s in &st.segments {
            let Some((v, h)) = s.view_at_time(ts).map_err(|e| io_err("read", &e))? else {
                continue;
            };
            let mut pos = v.pos;
            let mut h = h;
            loop {
                let b = decode(&s.batch_at(pos, &h).map_err(|e| io_err("read", &e))?)?;
                for r in &b.records {
                    let o = b.base_offset + i64::from(r.offset_delta);
                    let t = if h.attributes & batch::ATTR_LOG_APPEND_TIME != 0 {
                        h.max_ts
                    } else {
                        b.base_timestamp + r.timestamp_delta
                    };
                    if t >= ts && o >= st.log_start {
                        return Ok(Some((o, t)));
                    }
                }
                pos += h.total as u64;
                let next = s
                    .heads()
                    .map_err(|e| io_err("read", &e))?
                    .into_iter()
                    .find(|(p, _)| *p == pos);
                match next {
                    Some((_, nh)) => h = nh,
                    None => break,
                }
            }
        }
        Ok(None)
    }

    /// The largest epoch at most `epoch` and where its records end.
    #[must_use]
    pub fn epoch_end(&self, key: PartKey, epoch: i32) -> (i32, i64) {
        let current = self.epoch_of_part(key);
        match self.inner.existing(&key) {
            None => (current, 0),
            Some(p) => {
                let st = p.lock();
                let c = st.epoch(current);
                st.epoch_end(epoch, c)
            }
        }
    }

    /// Sets the log start of a partition (Kafka's `DeleteRecords`; -1: the
    /// high watermark). Returns the new log start.
    ///
    /// # Errors
    /// The manifest could not be written.
    pub fn delete_records(&self, key: PartKey, offset: i64) -> Result<i64> {
        let Some(p) = self.inner.existing(&key) else {
            return Ok(0);
        };
        let (start, gone) = {
            let mut st = p.lock();
            let to = if offset < 0 { st.next_offset } else { offset };
            let gone = st.truncate_below(to);
            (st.log_start, gone)
        };
        self.flush()?;
        for g in gone {
            let _ = fs::remove_file(g);
        }
        Ok(start)
    }

    /// Drops a stream: its partitions go, and appends still in the log for
    /// it are refused.
    ///
    /// # Errors
    /// The manifest could not be written.
    pub fn drop_stream(&self, tenant: u64, stream: u64) -> Result<()> {
        let dirs: Vec<PathBuf> = {
            let mut a = lock(&self.inner.apply);
            a.dropped.insert((tenant, stream));
            a.dirty = true;
            let mut w = self
                .inner
                .parts
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let keys: Vec<PartKey> = w
                .keys()
                .filter(|k| k.tenant == tenant && k.stream == stream)
                .copied()
                .collect();
            keys.iter()
                .filter_map(|k| w.remove(k).map(|p| p.lock().dir.clone()))
                .collect()
        };
        lock(&self.inner.policies).remove(&(tenant, stream));
        self.flush()?;
        for d in dirs {
            let _ = fs::remove_dir_all(d);
        }
        Ok(())
    }

    /// Tenants with partitions in the log.
    #[must_use]
    pub fn tenants(&self) -> BTreeSet<u64> {
        self.inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .map(|k| k.tenant)
            .collect()
    }

    /// Partitions of a stream that hold data, with their bounds.
    #[must_use]
    pub fn partitions(&self, tenant: u64, stream: u64) -> Vec<(u32, Bounds)> {
        let keys: Vec<PartKey> = self
            .inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .filter(|k| k.tenant == tenant && k.stream == stream)
            .copied()
            .collect();
        let mut out: Vec<(u32, Bounds)> = keys
            .into_iter()
            .map(|k| (k.partition, self.bounds(k)))
            .collect();
        out.sort_by_key(|x| x.0);
        out
    }

    /// Whether every unit's commit log is durable through its index in
    /// `floors`, waiting up to two seconds for it.
    fn log_durable_through(&self, floors: &[(u64, u64)]) -> bool {
        let c = self.inner.engine.consensus();
        let ingested = lock(&self.inner.apply).ingested.clone();
        for _ in 0..200 {
            if floors.iter().all(|(u, i)| {
                c.durable_index(sprig_engine::UnitId(*u)) >= *i
                    || ingested.get(u).is_some_and(|x| x >= i)
            }) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }

    /// Makes everything applied so far durable in the segment files and the
    /// manifest, then raises the engine's log floor.
    ///
    /// # Errors
    /// A sync or the manifest write failed.
    #[allow(clippy::too_many_lines)]
    pub fn flush(&self) -> Result<()> {
        // Most pending batches go out here, outside the partition locks;
        // what was appended since is written below, under them.
        self.write_behind();
        let _one = lock(&self.inner.flushing);
        // What this pass takes from the in-memory state, to give back if a
        // sync or the manifest write fails: the next pass must redo it, and
        // the floor must not move past the last manifest written.
        let mut taken: Vec<(Arc<Part>, Vec<(i64, u64)>, bool)> = Vec::new();
        let (m, files, dirs) = {
            let mut a = lock(&self.inner.apply);
            let parts: Vec<(PartKey, Arc<Part>)> = self
                .inner
                .parts
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .map(|(k, p)| (*k, Arc::clone(p)))
                .collect();
            let any_dirty = a.dirty || parts.iter().any(|(_, p)| p.lock().dirty);
            if !any_dirty {
                let floors = floors_of(&a);
                drop(a);
                // Never above what the log holds durably (see below).
                let e = &self.inner.engine;
                let raise: Vec<(sprig_engine::UnitId, u64)> = floors
                    .into_iter()
                    .map(|(u, f)| {
                        let u = sprig_engine::UnitId(u);
                        (u, f.min(e.consensus().durable_index(u)))
                    })
                    .filter(|(u, f)| e.log_floor_of(*u, FLOOR).is_none_or(|x| x < *f))
                    .collect();
                e.set_log_floors(FLOOR, &raise)?;
                return Ok(());
            }
            let mut files = Vec::new();
            let mut dirs: BTreeSet<PathBuf> = BTreeSet::new();
            let mut metas = Vec::with_capacity(parts.len());
            for (k, p) in &parts {
                let mut st = p.lock();
                let mut synced = Vec::new();
                // The manifest names lengths the sync below covers.
                let wrote = st
                    .segments
                    .iter_mut()
                    .try_for_each(segment::Segment::write_out);
                if let Err(e) = wrote {
                    drop(st);
                    a.dirty = true;
                    give_back(taken);
                    return Err(io_err("write segment", &e));
                }
                for s in &mut st.segments {
                    if s.synced < s.flen {
                        files.push(s.handle());
                        synced.push((s.base, s.synced));
                        s.synced = s.flen;
                    }
                }
                let new_files = std::mem::take(&mut st.new_files);
                if new_files {
                    dirs.insert(st.dir.clone());
                    if let Some(t) = st.dir.parent() {
                        dirs.insert(t.to_path_buf());
                    }
                    dirs.insert(self.inner.dir.clone());
                }
                if st.dirty || !synced.is_empty() || new_files {
                    taken.push((Arc::clone(p), synced, new_files));
                }
                st.dirty = false;
                metas.push(meta_of(*k, &st));
            }
            a.dirty = false;
            let node = self.inner.engine.notes_unit().0;
            let m = Manifest {
                version: 1,
                floor: a.applied.get(&node).copied().unwrap_or(0),
                floors: floors_of(&a)
                    .into_iter()
                    .filter(|(u, _)| *u != node)
                    .collect(),
                epoch: a.epoch,
                dropped: a.dropped.iter().copied().collect(),
                parts: metas,
                groups: Some(self.inner.groups),
                ingested: {
                    let mut v: Vec<(u64, u64)> = a.ingested.iter().map(|(u, i)| (*u, *i)).collect();
                    v.sort_unstable();
                    v
                },
            };
            (m, files, dirs)
        };
        // The manifest's floor must be durable in the commit log: with
        // relaxed durability (or a log that syncs later) an entry can be
        // applied before it is durable, and a crash would leave files and a
        // floor above what the log kept. Wait for the log; if it doesn't
        // get there, this pass gives everything back for the next one.
        let all_floors: Vec<(u64, u64)> =
            std::iter::once((self.inner.engine.notes_unit().0, m.floor))
                .chain(m.floors.iter().copied())
                .collect();
        let durable = if self.log_durable_through(&all_floors) {
            Ok(())
        } else {
            Err(SprigError::internal(
                "stream log: the commit log isn't durable through the floor yet",
            ))
        };
        let durable = durable.and_then(|()| {
            for f in files {
                f.sync_data().map_err(|e| io_err("sync segment", &e))?;
            }
            for d in &dirs {
                sync_dir_checked(d).map_err(|e| io_err("sync directory", &e))?;
            }
            write_manifest(&self.inner.dir, &m)
        });
        if let Err(e) = durable {
            lock(&self.inner.apply).dirty = true;
            give_back(taken);
            return Err(e);
        }
        let set: Vec<(sprig_engine::UnitId, u64)> = all_floors
            .into_iter()
            .map(|(u, f)| (sprig_engine::UnitId(u), f))
            .collect();
        self.inner.engine.set_log_floors(FLOOR, &set)?;
        Ok(())
    }

    /// Moves pending segment batches into their files (no sync), each
    /// segment's in one write outside its partition's lock. A failed write
    /// is logged; the batches stay pending for the next pass or the flush.
    pub fn write_behind(&self) {
        let _one = lock(&self.inner.writing);
        self.inner.unwritten.store(false, Ordering::Release);
        let parts: Vec<Arc<Part>> = self
            .inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for p in parts {
            let jobs: Vec<segment::PendingWrite> = p
                .lock()
                .segments
                .iter()
                .filter_map(segment::Segment::pending_write)
                .collect();
            for w in jobs {
                if let Err(e) = w.write() {
                    tracing::warn!(error = %e, "stream log: writing pending batches failed; kept for the next pass");
                    continue;
                }
                let mut st = p.lock();
                if let Some(s) = st.segments.iter_mut().find(|s| s.base == w.base) {
                    s.written_through(w.at, w.end());
                }
            }
        }
    }

    /// One pass of retention, compaction and producer expiry.
    ///
    /// # Errors
    /// The manifest could not be written; a compaction failure is logged
    /// and skipped.
    pub fn maintain(&self) -> Result<()> {
        let now = now_ms();
        let parts: Vec<(PartKey, Arc<Part>)> = self
            .inner
            .parts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(k, p)| (*k, Arc::clone(p)))
            .collect();
        let mut gone = Vec::new();
        for (k, p) in &parts {
            let policy = self.inner.policy(k.tenant, k.stream);
            if let Some(pol) = policy.filter(|p| p.compact)
                && let Err(e) =
                    compact::compact(p, &pol, now, self.inner.cfg.index_interval, &mut gone)
            {
                tracing::warn!(tenant = k.tenant, stream = k.stream, partition = k.partition, error = %e, "stream compaction failed");
            }
            let mut st = p.lock();
            st.expire_producers(now - self.inner.cfg.producer_expiry_ms);
            let Some(pol) = policy else { continue };
            let mut cut = st.log_start;
            if pol.retention_ms >= 0 {
                for w in st.segments.windows(2) {
                    if w[0].max_ts < now - pol.retention_ms && w[0].max_ts >= 0 {
                        cut = cut.max(w[1].base);
                    } else {
                        break;
                    }
                }
            }
            if pol.retention_bytes >= 0 {
                let mut total = st.bytes();
                for w in st.segments.windows(2) {
                    if total <= u64::try_from(pol.retention_bytes).unwrap_or(0) {
                        break;
                    }
                    total -= w[0].len;
                    cut = cut.max(w[1].base);
                }
            }
            if cut > st.log_start {
                gone.extend(st.truncate_below(cut));
            }
        }
        self.flush()?;
        for g in gone {
            let _ = fs::remove_file(g);
        }
        // Blob files no segment refers to and the log no longer holds.
        if let Some(b) = &self.inner.cfg.blobs {
            let e = &self.inner.engine;
            b.collect(&|u| e.log_first_index_of(sprig_engine::UnitId(u)));
        }
        Ok(())
    }

    /// Starts the flusher and the maintenance pass on the current tokio
    /// runtime, and the writer of pending segment batches on a thread of
    /// its own; all end when the log is dropped.
    pub fn spawn_background(&self) {
        let w = Arc::downgrade(&self.inner);
        let spawned = std::thread::Builder::new()
            .name("stream-log-writer".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(WRITE_EVERY);
                    let Some(inner) = w.upgrade() else { return };
                    if inner.unwritten.load(Ordering::Acquire) {
                        SegLog { inner }.write_behind();
                    }
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(error = %e, "stream log: no writer thread; the flusher writes pending batches");
        }
        let w = Arc::downgrade(&self.inner);
        let every = self.inner.cfg.flush_every;
        let maintain = self.inner.cfg.maintain_every;
        tokio::spawn(async move {
            let mut last_maintain = tokio::time::Instant::now();
            loop {
                tokio::time::sleep(every).await;
                let Some(inner) = w.upgrade() else { return };
                let log = SegLog { inner };
                let l = log.clone();
                let due = last_maintain.elapsed() >= maintain;
                let r =
                    tokio::task::spawn_blocking(move || if due { l.maintain() } else { l.flush() })
                        .await;
                if due {
                    last_maintain = tokio::time::Instant::now();
                }
                match r {
                    Ok(Err(e)) => tracing::warn!(error = %e, "stream log flush failed"),
                    Err(e) => tracing::warn!(error = %e, "stream log flush panicked"),
                    Ok(Ok(())) => {}
                }
            }
        });
    }
}

/// Gives what a failed flush took back to the partitions, for the next
/// pass to redo.
fn give_back(taken: Vec<(Arc<Part>, Vec<(i64, u64)>, bool)>) {
    for (p, synced, new_files) in taken {
        let mut st = p.lock();
        st.dirty = true;
        st.new_files |= new_files;
        for (base, old) in synced {
            if let Some(s) = st.segments.iter_mut().find(|s| s.base == base) {
                s.synced = s.synced.min(old);
            }
        }
    }
}

/// Drops the floors of units this node no longer holds (see
/// [`SegConfig::held`]); the node's own unit always stays.
fn drop_unheld(from: &mut BTreeMap<u64, u64>, held: Option<&HeldUnits>, node: u64) {
    let Some(h) = held else { return };
    from.retain(|u, _| {
        let keep = *u == node || (h.0)(*u);
        if !keep {
            tracing::info!(
                unit = *u,
                "stream log: this node no longer holds the unit; its floor is dropped"
            );
        }
        keep
    });
}

/// The floor of every unit the log keeps entries of: its applied index.
fn floors_of(a: &ApplyState) -> Vec<(u64, u64)> {
    a.floored
        .iter()
        .map(|u| (*u, a.applied.get(u).copied().unwrap_or(0)))
        .collect()
}

fn meta_of(k: PartKey, st: &PartState) -> PartMeta {
    PartMeta {
        key: k,
        next_offset: st.next_offset,
        log_start: st.log_start,
        cleaned_to: st.cleaned_to,
        epochs: st.epochs.clone(),
        segments: st
            .segments
            .iter()
            .map(|s| SegMeta {
                base: s.base,
                len: s.flen,
                created_ms: s.created_ms,
                refs: s.is_refs(),
            })
            .collect(),
        producers: st
            .producers
            .iter()
            .map(|(id, p)| ProdMeta {
                id: *id,
                epoch: p.epoch,
                last_ms: p.last_ms,
                batches: p.batches.iter().copied().collect(),
            })
            .collect(),
    }
}

fn read_manifest(dir: &Path) -> Result<Option<Manifest>> {
    match fs::read(dir.join(MANIFEST)) {
        Ok(b) => serde_json::from_slice(&b)
            .map(Some)
            .map_err(|e| SprigError::internal(format!("stream log: manifest is corrupt: {e}"))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_err("read manifest", &e)),
    }
}

fn write_manifest(dir: &Path, m: &Manifest) -> Result<()> {
    let tmp = dir.join(format!("{MANIFEST}.tmp"));
    let body = serde_json::to_vec(m)
        .map_err(|e| SprigError::internal(format!("stream log: manifest: {e}")))?;
    {
        let mut f = fs::File::create(&tmp).map_err(|e| io_err("write manifest", &e))?;
        f.write_all(&body)
            .and_then(|()| f.sync_all())
            .map_err(|e| io_err("write manifest", &e))?;
    }
    fs::rename(&tmp, dir.join(MANIFEST)).map_err(|e| io_err("write manifest", &e))?;
    sync_dir(dir);
    Ok(())
}

/// Removes every partition directory (a log without a manifest).
fn clear_parts(dir: &Path) {
    if let Ok(rd) = fs::read_dir(dir) {
        for e in rd.flatten() {
            if e.file_name().to_string_lossy().starts_with('t') && e.path().is_dir() {
                let _ = fs::remove_dir_all(e.path());
            }
        }
    }
}

/// Rebuilds the partitions the manifest lists, cutting each active segment
/// back to its recorded length and removing files it doesn't list.
/// Where catching up must start instead of `floor`, when the commit log no
/// longer holds the entry after it: just below the oldest entry held, or
/// at the last applied index when it holds none. `None`: `floor` is fine.
fn catch_up_start(floor: u64, first_held: Option<u64>, last_applied: u64) -> Option<u64> {
    if floor >= last_applied {
        return None;
    }
    match first_held {
        Some(f) if f > floor + 1 => Some((f - 1).min(last_applied)),
        Some(_) => None,
        None => Some(last_applied),
    }
}

/// One partition as the manifest lists it: its active segment cut back to
/// the recorded length, files it doesn't list removed.
#[allow(clippy::too_many_lines)] // the state, the files, each segment's case
fn restore_part(inner: &Inner, pm: &PartMeta) -> Result<PartState> {
    let dir = part_dir(&inner.dir, &pm.key);
    let mut st = PartState::new(dir.clone(), inner.seal(pm.key.tenant));
    let seal = st.seal.clone();
    st.next_offset = pm.next_offset;
    st.log_start = pm.log_start;
    st.cleaned_to = pm.cleaned_to;
    st.epochs.clone_from(&pm.epochs);
    st.producers = pm
        .producers
        .iter()
        .map(|p| {
            (
                p.id,
                Producer {
                    epoch: p.epoch,
                    batches: p.batches.iter().copied().collect(),
                    last_ms: p.last_ms,
                },
            )
        })
        .collect();
    let name = |s: &SegMeta| {
        if s.refs {
            segment::ref_file_name(s.base)
        } else {
            segment::file_name(s.base)
        }
    };
    let names: BTreeSet<String> = pm.segments.iter().map(name).collect();
    if let Ok(rd) = fs::read_dir(&dir) {
        for e in rd.flatten() {
            if !names.contains(&*e.file_name().to_string_lossy()) {
                let _ = fs::remove_file(e.path());
            }
        }
    }
    let n = pm.segments.len();
    for (i, sm) in pm.segments.iter().enumerate() {
        let path = dir.join(name(sm));
        let active = i + 1 == n;
        let opened = if sm.refs {
            let Some(b) = &inner.cfg.blobs else {
                return Err(SprigError::internal(format!(
                    "stream log: {} refers to note blobs, and this node runs without them",
                    path.display()
                )));
            };
            Segment::open_refs(
                &path,
                sm.base,
                active.then_some(sm.len),
                sm.created_ms,
                inner.cfg.index_interval,
                &|id| b.file(id),
                &seal,
            )
        } else {
            Segment::open(
                &path,
                sm.base,
                active.then_some(sm.len),
                sm.created_ms,
                inner.cfg.index_interval,
                &seal,
            )
        };
        match opened {
            Ok(s) => st.segments.push(s),
            Err(e) if e.kind() == io::ErrorKind::NotFound && !active => {
                // Retention removed it after the manifest was written.
                if let Some(next) = pm.segments.get(i + 1) {
                    st.log_start = st.log_start.max(next.base);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir_all(&dir).map_err(|e| io_err("restore", &e))?;
                st.segments.push(
                    Segment::create(
                        &dir,
                        sm.base,
                        sm.created_ms,
                        inner.cfg.index_interval,
                        &seal,
                    )
                    .map_err(|e| io_err("restore", &e))?,
                );
            }
            Err(e) => return Err(io_err("restore", &e)),
        }
    }
    // The active segment ends where the manifest's offsets do.
    if let Some(s) = st.segments.last()
        && s.next != pm.next_offset
        && !s.is_empty()
    {
        return Err(SprigError::internal(format!(
            "stream log: partition {}/{}/{} ends at {} but the manifest says {}",
            pm.key.tenant, pm.key.stream, pm.key.partition, s.next, pm.next_offset
        )));
    }
    st.dirty = false;
    st.new_files = false;
    Ok(st)
}

fn restore(inner: &Inner, m: &Manifest) -> Result<()> {
    let mut listed: BTreeSet<PathBuf> = BTreeSet::new();
    let mut parts = HashMap::new();
    for pm in &m.parts {
        listed.insert(part_dir(&inner.dir, &pm.key));
        let st = restore_part(inner, pm)?;
        parts.insert(pm.key, Arc::new(Part { st: Mutex::new(st) }));
    }
    // Partition directories the manifest doesn't know were created after
    // it: the replay creates them again.
    if let Ok(rd) = fs::read_dir(&inner.dir) {
        for t in rd.flatten().filter(|e| e.path().is_dir()) {
            if let Ok(rd2) = fs::read_dir(t.path()) {
                for d in rd2.flatten() {
                    if !listed.contains(&d.path()) {
                        let _ = fs::remove_dir_all(d.path());
                    }
                }
            }
        }
    }
    *inner.parts.write().unwrap_or_else(PoisonError::into_inner) = parts;
    let mut a = lock(&inner.apply);
    a.epoch = m.epoch;
    a.epoch_at_start = m.epoch;
    a.dropped = m.dropped.iter().copied().collect();
    a.ingested = m.ingested.iter().copied().collect();
    Ok(())
}

#[cfg(test)]
mod tests;
