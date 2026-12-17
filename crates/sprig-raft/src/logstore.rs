//! The node's one log for all its groups.
//!
//! The driver writes once per turn: a [`WriteBatch`] with every group's new
//! entries, hard state and snapshot records, then syncs once if any of them
//! needs it. A write is atomic: after a crash a batch is there whole or not
//! at all, and the batches that survive are a prefix of those written (all
//! synced ones, then perhaps some unsynced ones).

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use raft::prelude::{Entry, HardState, Snapshot};
use raft_engine::{Command, LogBatch, MessageExt, ReadableSize, RecoveryMode};
use sprig_engine::log::blobs::NoteBlobs;
use sprig_engine::log::{LogFs, SimDisk, SyncMode};

use crate::GroupId;
use crate::error::RaftError;

/// A snapshot record.
#[derive(Debug, Clone)]
pub enum SnapshotWrite {
    /// A follower installs a leader's snapshot: the group's log is replaced.
    Install(Snapshot),
    /// The state machine's own snapshot at an applied index: entries up to
    /// it are dropped, later ones kept.
    Checkpoint(Snapshot),
}

/// What one group writes in a batch, applied in field order.
#[derive(Debug, Clone, Default)]
pub struct GroupWrite {
    /// The group.
    pub group: GroupId,
    /// The group was removed from this node: its log is deleted and a
    /// tombstone with this index (the removal's) kept.
    pub remove: Option<u64>,
    /// A snapshot record.
    pub snapshot: Option<SnapshotWrite>,
    /// New entries; any held from the first one's index on are replaced.
    pub entries: Vec<Entry>,
    /// The new hard state.
    pub hard_state: Option<HardState>,
}

/// One atomic write.
#[derive(Debug, Clone, Default)]
pub struct WriteBatch {
    /// Per group, in order.
    pub groups: Vec<GroupWrite>,
}

impl WriteBatch {
    /// Whether there is nothing to write.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// The group's part of the batch, added if missing: its last one, when
    /// the batch already holds several (writes queued for the group, such
    /// as two creations' starting records), and a new one after a removal
    /// (what follows is a new replica's). What is added to it then lands
    /// after every earlier write of the group: entries added to an earlier
    /// part were wiped on disk by a later part's clean start (an installed
    /// snapshot, a removal), and a removal's record writes nothing else,
    /// while the group counted them as written; the log reopened with a
    /// hole after its snapshot point (SE2201).
    pub fn group(&mut self, group: GroupId) -> &mut GroupWrite {
        if let Some(i) = self.groups.iter().rposition(|g| g.group == group)
            && self.groups[i].remove.is_none()
        {
            return &mut self.groups[i];
        }
        self.groups.push(GroupWrite {
            group,
            ..GroupWrite::default()
        });
        let last = self.groups.len() - 1;
        &mut self.groups[last]
    }
}

/// What the log holds for one group after a restart.
#[derive(Debug, Clone, Default)]
pub struct RecoveredGroup {
    /// The group.
    pub group: GroupId,
    /// Its hard state.
    pub hard_state: HardState,
    /// Its latest snapshot record (index 0: none).
    pub snapshot: Snapshot,
    /// Entries after the snapshot (after [`RecoveredGroup::skipped`]'s,
    /// when the log store left some on disk).
    pub entries: Vec<Entry>,
    /// Set when the group was removed from this node: the removal's index.
    /// Kept until a snapshot is installed, also when a replica created
    /// again wrote its hard state meanwhile (the group then recovers as
    /// removed, and a leader creates the replica again).
    pub tombstone: Option<u64>,
    /// Entries read at open but left on disk ([`LogStore::recover_lean`]):
    /// their terms and sizes. They come just before `entries`.
    pub skipped: Skipped,
}

/// The entries of a recovered group left on disk at open
/// ([`LogStore::recover_lean`]): from index `first` on, a term per run of
/// equal terms and each entry's payload bytes, which is all a group's log
/// keeps in memory for entries it doesn't hold (SE1113).
#[derive(Debug, Clone, Default)]
pub struct Skipped {
    /// The first entry's index (0: none skipped).
    pub first: u64,
    /// `(first index of the run, term)`, in order.
    pub terms: Vec<(u64, u64)>,
    /// Each entry's payload bytes, from `first` on.
    pub sizes: Vec<u32>,
}

impl Skipped {
    fn push(&mut self, e: &Entry) {
        if self.sizes.is_empty() {
            self.first = e.index;
        }
        self.sizes
            .push(u32::try_from(e.data.len()).unwrap_or(u32::MAX));
        if self.terms.last().is_none_or(|(_, t)| *t != e.term) {
            self.terms.push((e.index, e.term));
        }
    }
}

impl RecoveredGroup {
    fn apply(&mut self, w: &GroupWrite) {
        if let Some(t) = w.remove {
            *self = RecoveredGroup {
                group: self.group,
                tombstone: Some(t),
                ..RecoveredGroup::default()
            };
            return;
        }
        // As on raft-engine (EngineLogStore), the tombstone goes only with
        // an installed snapshot (the log's clean start): a replica created
        // again writes its term and vote before it gets one, and a restart
        // meanwhile must still find the removal (SE1104).
        if matches!(w.snapshot, Some(SnapshotWrite::Install(_))) {
            self.tombstone = None;
        }
        match &w.snapshot {
            Some(SnapshotWrite::Install(s)) => {
                self.entries.clear();
                self.snapshot = s.clone();
            }
            Some(SnapshotWrite::Checkpoint(s)) => {
                let i = s.get_metadata().index;
                self.entries.retain(|e| e.index > i);
                self.snapshot = s.clone();
            }
            None => {}
        }
        if let Some(first) = w.entries.first() {
            self.entries.retain(|e| e.index < first.index);
            self.entries.extend(w.entries.iter().cloned());
        }
        if let Some(hs) = &w.hard_state {
            self.hard_state = hs.clone();
        }
    }
}

/// The node's log.
pub trait LogStore: Send + Sync {
    /// Writes `batch` atomically; with `sync`, makes it and everything
    /// written before it durable before returning. (One call: raft-engine's
    /// own `sync()` writes an empty batch, which it skips, so it never syncs
    /// earlier writes.)
    ///
    /// # Errors
    /// The write or sync failed. The driver stops: the batch may or may not
    /// be on disk.
    fn write(&self, batch: &WriteBatch, sync: bool) -> Result<(), RaftError>;

    /// Writes `batches` in order, syncing once after the last when `sync`
    /// (the log writer thread's queued jobs). On a failure, says how many
    /// were written before it.
    ///
    /// # Errors
    /// As [`LogStore::write`], with the count of batches written.
    fn write_all(&self, batches: &[&WriteBatch], sync: bool) -> Result<(), (usize, RaftError)> {
        let n = batches.len();
        for (i, b) in batches.iter().enumerate() {
            self.write(b, sync && i + 1 == n).map_err(|e| (i, e))?;
        }
        Ok(())
    }

    /// How many syncs the log writer thread may have running at once while
    /// it goes on writing ([`LogStore::write_unsynced`] then
    /// [`LogStore::sync_written`]); 0: each write is synced in the same
    /// call ([`LogStore::write_all`]), one after another.
    fn sync_pipeline(&self) -> usize {
        0
    }

    /// Writes `batches` in order without syncing them. `sync` says a sync
    /// ([`LogStore::sync_written`]) will make them durable before anyone
    /// counts them as persisted (a store may keep synced writes
    /// differently). On a failure, says how many were written before it.
    /// The default writes and syncs ([`LogStore::write_all`]).
    ///
    /// # Errors
    /// As [`LogStore::write_all`].
    fn write_unsynced(
        &self,
        batches: &[&WriteBatch],
        sync: bool,
    ) -> Result<(), (usize, RaftError)> {
        self.write_all(batches, sync)
    }

    /// Makes everything written before the call durable: when it returns,
    /// every write that finished before the call is on the disk. It may run
    /// alongside writes and other syncs. A call with nothing new to sync
    /// may return at once only when a finished sync already covers the last
    /// write; while the sync that covers it is still running (another
    /// caller's), the call waits for it.
    ///
    /// # Errors
    /// The sync failed. The driver stops.
    fn sync_written(&self) -> Result<(), RaftError> {
        Ok(())
    }

    /// Every group the log holds.
    ///
    /// # Errors
    /// The log could not be read.
    fn recover(&self) -> Result<Vec<RecoveredGroup>, RaftError>;

    /// [`LogStore::recover`], holding in memory only each group's entries
    /// from `from(group)` on: `from` sees the group's hard state and
    /// snapshot record (its `entries` may be empty: they are not read
    /// yet) and answers the first index to keep. A store on disk reads
    /// nothing below it, so a log far longer than what its state machine
    /// still needs costs no memory at open. The default recovers
    /// everything, then drops what `from` doesn't keep.
    ///
    /// # Errors
    /// The log could not be read, or `from` failed.
    fn recover_from(
        &self,
        from: &mut dyn FnMut(&RecoveredGroup) -> Result<u64, RaftError>,
    ) -> Result<Vec<RecoveredGroup>, RaftError> {
        let mut all = self.recover()?;
        for g in &mut all {
            if g.tombstone.is_none() {
                let f = from(g)?;
                g.entries.retain(|e| e.index >= f);
            }
        }
        Ok(all)
    }

    /// [`LogStore::recover_from`], holding in memory only the newest
    /// `tail_bytes` of each group's entries: the older ones are read once,
    /// a bounded batch at a time, and only their terms and sizes are kept
    /// ([`RecoveredGroup::skipped`]); the group reads them back when it
    /// needs them. For stores that read ranges cheaply
    /// ([`LogStore::reads_ranges`]); the default holds everything, as
    /// `recover_from` does (SE1113).
    ///
    /// # Errors
    /// As for [`LogStore::recover_from`].
    fn recover_lean(
        &self,
        from: &mut dyn FnMut(&RecoveredGroup) -> Result<u64, RaftError>,
        tail_bytes: usize,
    ) -> Result<Vec<RecoveredGroup>, RaftError> {
        let _ = tail_bytes;
        self.recover_from(from)
    }

    /// Calls `f` on each entry `from..to` of `group` the log holds, in
    /// order, reading a bounded batch at a time (entries' notes are not put
    /// back: for their indexes, terms and types). The default reads them
    /// with [`LogStore::entries`].
    ///
    /// # Errors
    /// The log could not be read, or `f` failed.
    fn scan(
        &self,
        group: GroupId,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(&Entry) -> Result<(), RaftError>,
    ) -> Result<(), RaftError> {
        for e in self.entries(group, from, to)? {
            f(&e)?;
        }
        Ok(())
    }

    /// Simulation only: how long the next sync takes.
    fn sync_delay(&self) -> Duration {
        Duration::ZERO
    }

    /// Housekeeping between turns (deleting trimmed files).
    fn maintain(&self) {}

    /// Whether [`LogStore::entries`] reads a range without reading the
    /// whole log, so groups may drop written entries from memory and read
    /// them back (the default reads everything: no).
    fn reads_ranges(&self) -> bool {
        false
    }

    /// The lowest entry index of `group` the log holds. The default
    /// recovers the whole log (the simulated disk).
    fn first_index(&self, group: GroupId) -> Option<u64> {
        self.recover()
            .ok()?
            .into_iter()
            .find(|g| g.group == group)
            .and_then(|g| g.entries.first().map(|e| e.index))
    }

    /// The entries `from..to` of `group` the log holds, in order (fewer
    /// when trimmed or not yet written). Reads what was written; the
    /// caller asks only for committed indexes. The default recovers the
    /// whole log (the simulated disk).
    ///
    /// # Errors
    /// The log could not be read.
    fn entries(&self, group: GroupId, from: u64, to: u64) -> Result<Vec<Entry>, RaftError> {
        Ok(self
            .recover()?
            .into_iter()
            .find(|g| g.group == group)
            .map(|g| {
                g.entries
                    .into_iter()
                    .filter(|e| e.index >= from && e.index < to)
                    .collect()
            })
            .unwrap_or_default())
    }

    /// [`LogStore::entries`], stopping once the entries read hold more
    /// than `max_bytes` (at least one entry is read): a reader that sizes
    /// its reads by bytes never holds a range of large entries at once.
    /// The default reads the whole range and cuts it after.
    ///
    /// # Errors
    /// The log could not be read.
    fn entries_capped(
        &self,
        group: GroupId,
        from: u64,
        to: u64,
        max_bytes: usize,
    ) -> Result<Vec<Entry>, RaftError> {
        let mut out = self.entries(group, from, to)?;
        let mut held = 0usize;
        let keep = out
            .iter()
            .take_while(|e| {
                let first = held == 0;
                held = held.saturating_add(e.data.len());
                first || held <= max_bytes
            })
            .count();
        out.truncate(keep);
        Ok(out)
    }
}

#[derive(Default)]
struct MemDisk {
    base: BTreeMap<GroupId, RecoveredGroup>,
    /// Batches since `base`, each with whether it was synced.
    records: Vec<(WriteBatch, bool)>,
    /// Batches folded into `base`: `records[i]` is batch `folded + i`.
    folded: u64,
}

impl MemDisk {
    fn fold_synced(&mut self) {
        let n = self.records.iter().take_while(|(_, s)| *s).count();
        if n < 32 {
            return;
        }
        let folded: Vec<(WriteBatch, bool)> = self.records.drain(..n).collect();
        self.folded += n as u64;
        for (b, _) in &folded {
            apply_batch(&mut self.base, b);
        }
    }

    /// Batches written so far.
    fn written(&self) -> u64 {
        self.folded + self.records.len() as u64
    }

    /// Marks the first `upto` batches synced.
    fn sync_to(&mut self, upto: u64) {
        let n = usize::try_from(upto.saturating_sub(self.folded)).unwrap_or(usize::MAX);
        for r in self.records.iter_mut().take(n) {
            r.1 = true;
        }
        self.fold_synced();
    }
}

fn apply_batch(state: &mut BTreeMap<GroupId, RecoveredGroup>, b: &WriteBatch) {
    for w in &b.groups {
        state
            .entry(w.group)
            .or_insert_with(|| RecoveredGroup {
                group: w.group,
                ..RecoveredGroup::default()
            })
            .apply(w);
    }
}

type DelayFn = Box<dyn FnMut() -> Duration + Send>;

/// A simulated disk: batches are kept in memory with whether they were
/// synced, and [`MemLogStore::crash`] keeps every synced batch plus a
/// seed-chosen prefix of the unsynced ones (the next one is torn and lost).
#[derive(Default)]
pub struct MemLogStore {
    disk: Mutex<MemDisk>,
    delay: Mutex<Option<DelayFn>>,
    /// [`LogStore::sync_pipeline`].
    pipeline: AtomicUsize,
    /// Syncs running now, and the most ever at once.
    syncing: Mutex<(usize, usize)>,
}

impl std::fmt::Debug for MemLogStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemLogStore").finish_non_exhaustive()
    }
}

/// What a simulated crash lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrashLoss {
    /// Unsynced batches that were written.
    pub unsynced: usize,
    /// Of those, the ones that survived.
    pub kept: usize,
}

impl MemLogStore {
    /// An empty disk.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Sets how long each sync takes (slow disks).
    pub fn set_sync_delay(&self, f: impl FnMut() -> Duration + Send + 'static) {
        *self.delay.lock().unwrap_or_else(PoisonError::into_inner) = Some(Box::new(f));
    }

    /// A power loss: every synced batch stays, the unsynced ones keep a
    /// seed-chosen prefix, and the batch after that prefix is torn.
    pub fn crash(&self, seed: u64) -> CrashLoss {
        let mut d = self.disk.lock().unwrap_or_else(PoisonError::into_inner);
        let synced = d.records.iter().take_while(|(_, s)| *s).count();
        let unsynced = d.records.len() - synced;
        let mut x = seed | 1;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let kept = usize::try_from(x % (unsynced as u64 + 1)).unwrap_or(0);
        d.records.truncate(synced + kept);
        for r in &mut d.records {
            r.1 = true;
        }
        CrashLoss { unsynced, kept }
    }

    /// Batches written and not yet synced.
    #[must_use]
    pub fn unsynced(&self) -> usize {
        let d = self.disk.lock().unwrap_or_else(PoisonError::into_inner);
        d.records.iter().filter(|(_, s)| !*s).count()
    }

    /// Lets the log writer thread run up to `n` syncs at once while it
    /// writes on ([`LogStore::sync_pipeline`]); each takes the sync delay.
    pub fn set_sync_pipeline(&self, n: usize) {
        self.pipeline.store(n, Ordering::Release);
    }

    /// The most syncs that ever ran at once.
    #[must_use]
    pub fn most_syncs_at_once(&self) -> usize {
        self.syncing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .1
    }
}

impl LogStore for MemLogStore {
    fn write(&self, batch: &WriteBatch, sync: bool) -> Result<(), RaftError> {
        let mut d = self.disk.lock().unwrap_or_else(PoisonError::into_inner);
        d.records.push((batch.clone(), false));
        if sync {
            let n = d.written();
            d.sync_to(n);
        }
        Ok(())
    }

    fn sync_pipeline(&self) -> usize {
        self.pipeline.load(Ordering::Acquire)
    }

    fn write_unsynced(
        &self,
        batches: &[&WriteBatch],
        _sync: bool,
    ) -> Result<(), (usize, RaftError)> {
        let mut d = self.disk.lock().unwrap_or_else(PoisonError::into_inner);
        for b in batches {
            d.records.push(((*b).clone(), false));
        }
        Ok(())
    }

    fn sync_written(&self) -> Result<(), RaftError> {
        // Covers what was written before it began, not what is written
        // while it runs.
        let upto = self
            .disk
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .written();
        {
            let mut s = self.syncing.lock().unwrap_or_else(PoisonError::into_inner);
            s.0 += 1;
            s.1 = s.1.max(s.0);
        }
        let d = self.sync_delay();
        if !d.is_zero() {
            std::thread::sleep(d);
        }
        self.syncing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0 -= 1;
        self.disk
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .sync_to(upto);
        Ok(())
    }

    fn recover(&self) -> Result<Vec<RecoveredGroup>, RaftError> {
        let d = self.disk.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = d.base.clone();
        for (b, _) in &d.records {
            apply_batch(&mut state, b);
        }
        Ok(state.into_values().collect())
    }

    fn sync_delay(&self) -> Duration {
        self.delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
            .map_or(Duration::ZERO, |f| f())
    }
}

/// raft-engine's view of raft-rs entries.
struct EntryExt;

impl MessageExt for EntryExt {
    type Entry = Entry;

    fn index(e: &Entry) -> u64 {
        e.index
    }
}

/// An entry at least this long is written as a [`WriteEntry`].
const RESERVE_MIN: usize = 4 << 20;

/// What a [`WriteEntry`] reserves beyond the batch it ends, for what the
/// batch takes after it (other groups' entries, hard states).
const RESERVE_SLACK: usize = 1 << 20;

/// raft-engine's view of the entries a write batch holds when one is large
/// ([`WriteEntryExt`]).
struct WriteEntryExt;

impl MessageExt for WriteEntryExt {
    type Entry = WriteEntry;

    fn index(e: &WriteEntry) -> u64 {
        e.0.index
    }
}

/// A raft-rs entry as a log write encodes it: the same bytes, but a large
/// entry first reserves the batch's whole buffer. raft-engine compresses a
/// batch where it lies, appending the compressed bytes after the plain
/// ones, and asks for the room only then: an unreserved buffer moved the
/// whole batch into a new one three times its size, so for a moment the
/// leader held a large commit's batch twice (SE1752). The format and the
/// bytes on disk are unchanged.
#[derive(Debug, Clone, Default, PartialEq)]
struct WriteEntry(Entry);

static WRITE_ENTRY_DEFAULT: std::sync::LazyLock<WriteEntry> =
    std::sync::LazyLock::new(WriteEntry::default);

impl protobuf::Clear for WriteEntry {
    fn clear(&mut self) {
        protobuf::Clear::clear(&mut self.0);
    }
}

impl protobuf::Message for WriteEntry {
    fn descriptor(&self) -> &'static protobuf::reflect::MessageDescriptor {
        protobuf::Message::descriptor(&self.0)
    }

    fn is_initialized(&self) -> bool {
        protobuf::Message::is_initialized(&self.0)
    }

    fn merge_from(
        &mut self,
        is: &mut protobuf::CodedInputStream<'_>,
    ) -> protobuf::ProtobufResult<()> {
        protobuf::Message::merge_from(&mut self.0, is)
    }

    fn write_to_with_cached_sizes(
        &self,
        os: &mut protobuf::CodedOutputStream<'_>,
    ) -> protobuf::ProtobufResult<()> {
        protobuf::Message::write_to_with_cached_sizes(&self.0, os)
    }

    fn compute_size(&self) -> u32 {
        protobuf::Message::compute_size(&self.0)
    }

    fn get_cached_size(&self) -> u32 {
        protobuf::Message::get_cached_size(&self.0)
    }

    fn get_unknown_fields(&self) -> &protobuf::UnknownFields {
        protobuf::Message::get_unknown_fields(&self.0)
    }

    fn mut_unknown_fields(&mut self) -> &mut protobuf::UnknownFields {
        protobuf::Message::mut_unknown_fields(&mut self.0)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn new() -> Self {
        Self::default()
    }

    fn default_instance() -> &'static Self {
        &WRITE_ENTRY_DEFAULT
    }

    fn write_to_vec(&self, v: &mut Vec<u8>) -> protobuf::ProtobufResult<()> {
        let size = protobuf::Message::compute_size(&self.0) as usize;
        if size >= RESERVE_MIN {
            // raft-engine's LZ4 step (lz4::append_compress_block) reserves,
            // beyond the batch's `len` bytes, `len` more plus 4 plus LZ4's
            // bound on the content (`len + len / 255 + 16`): room for about
            // three times the batch. Reserved now, the batch is encoded and
            // compressed in one buffer whose untouched room costs nothing.
            let len = v.len() + size + RESERVE_SLACK;
            let want = 3 * len + len / 255 + 20;
            v.reserve(want.saturating_sub(v.len()));
        }
        protobuf::Message::write_to_vec(&self.0, v)
    }
}

/// raft-engine's view of the entries a read gives back ([`ReadEntry`]).
struct ReadEntryExt;

impl MessageExt for ReadEntryExt {
    type Entry = ReadEntry;

    fn index(e: &ReadEntry) -> u64 {
        e.0.index
    }
}

/// The most a [`ReadEntry`] sizes an entry's buffer for before reading it:
/// a damaged length then fails to read instead of reserving more.
const PRESIZE_MAX: usize = 1 << 30;

/// A raft-rs entry as a log read parses it: its data read into a buffer of
/// its own size at once. protobuf's parser reads a field of 10 MB or more
/// from a slice in growing steps, each copying what it has so far, so a
/// large entry read back (the backup archive's read of a commit's entry, a
/// lagging follower's) held about twice its size on top of raft-engine's
/// decompressed block (SE1751).
#[derive(Debug, Clone, Default, PartialEq)]
struct ReadEntry(Entry);

static READ_ENTRY_DEFAULT: std::sync::LazyLock<ReadEntry> =
    std::sync::LazyLock::new(ReadEntry::default);

impl protobuf::Clear for ReadEntry {
    fn clear(&mut self) {
        protobuf::Clear::clear(&mut self.0);
    }
}

impl protobuf::Message for ReadEntry {
    fn descriptor(&self) -> &'static protobuf::reflect::MessageDescriptor {
        protobuf::Message::descriptor(&self.0)
    }

    fn is_initialized(&self) -> bool {
        protobuf::Message::is_initialized(&self.0)
    }

    /// raft-proto's `Entry::merge_from`, but the data's buffer sized first.
    fn merge_from(
        &mut self,
        is: &mut protobuf::CodedInputStream<'_>,
    ) -> protobuf::ProtobufResult<()> {
        use protobuf::wire_format::WireType::{WireTypeLengthDelimited, WireTypeVarint};
        let e = &mut self.0;
        while !is.eof()? {
            let (field, wt) = is.read_tag_unpack()?;
            match field {
                1 if wt == WireTypeVarint => e.entry_type = is.read_enum()?,
                2 if wt == WireTypeVarint => e.term = is.read_uint64()?,
                3 if wt == WireTypeVarint => e.index = is.read_uint64()?,
                4 if wt == WireTypeLengthDelimited => {
                    let len = is.read_raw_varint32()?;
                    let mut v = Vec::with_capacity((len as usize).min(PRESIZE_MAX));
                    is.read_raw_bytes_into(len, &mut v)?;
                    e.data = v.into();
                }
                5 if wt == WireTypeVarint => e.sync_log = is.read_bool()?,
                6 => protobuf::rt::read_singular_proto3_carllerche_bytes_into(
                    wt,
                    is,
                    &mut e.context,
                )?,
                1..=5 => return Err(protobuf::rt::unexpected_wire_type(wt)),
                _ => protobuf::rt::read_unknown_or_skip_group(
                    field,
                    wt,
                    is,
                    protobuf::Message::mut_unknown_fields(e),
                )?,
            }
        }
        Ok(())
    }

    fn write_to_with_cached_sizes(
        &self,
        os: &mut protobuf::CodedOutputStream<'_>,
    ) -> protobuf::ProtobufResult<()> {
        protobuf::Message::write_to_with_cached_sizes(&self.0, os)
    }

    fn compute_size(&self) -> u32 {
        protobuf::Message::compute_size(&self.0)
    }

    fn get_cached_size(&self) -> u32 {
        protobuf::Message::get_cached_size(&self.0)
    }

    fn get_unknown_fields(&self) -> &protobuf::UnknownFields {
        protobuf::Message::get_unknown_fields(&self.0)
    }

    fn mut_unknown_fields(&mut self) -> &mut protobuf::UnknownFields {
        protobuf::Message::mut_unknown_fields(&mut self.0)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn new() -> Self {
        Self::default()
    }

    fn default_instance() -> &'static Self {
        &READ_ENTRY_DEFAULT
    }
}

/// raft-engine's read of `[lo, hi)` of `group` (stopping at `max` bytes),
/// appended to `out`, each entry's data read into a buffer of its size
/// ([`ReadEntry`]).
fn fetch(
    engine: &raft_engine::Engine<LogFs>,
    group: GroupId,
    lo: u64,
    hi: u64,
    max: Option<usize>,
    out: &mut Vec<Entry>,
) -> Result<usize, raft_engine::Error> {
    let mut v: Vec<ReadEntry> = Vec::new();
    let n = engine.fetch_entries_to::<ReadEntryExt>(group, lo, hi, max, &mut v)?;
    out.extend(v.into_iter().map(|r| r.0));
    Ok(n)
}

const KEY_HS: &[u8] = b"hs";
const KEY_SNAP: &[u8] = b"snap";
const KEY_TOMB: &[u8] = b"tomb";

fn engine_err(what: &str, e: &raft_engine::Error) -> RaftError {
    RaftError::Storage(format!("{what}: {e}"))
}

/// The node's log on disk: raft-engine, one raft-engine group per Raft
/// group, entries as raft-rs writes them, the hard state, snapshot record
/// and tombstone as keys of the group. With note blobs
/// ([`EngineLogStore::set_note_blobs`]) the large notes of synced entries
/// (stream appends) are written once into blob files and the log keeps
/// references; every read puts them back.
pub struct EngineLogStore {
    engine: raft_engine::Engine<LogFs>,
    fs: Arc<LogFs>,
    dir: PathBuf,
    blobs: OnceLock<Arc<NoteBlobs>>,
    /// [`LogStore::sync_pipeline`].
    pipeline: AtomicUsize,
}

/// Syncs an [`EngineLogStore`] lets run at once unless told otherwise
/// ([`EngineLogStore::set_sync_pipeline`]).
pub const SYNC_PIPELINE: usize = 8;

impl std::fmt::Debug for EngineLogStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineLogStore")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

impl EngineLogStore {
    /// Opens (or creates) the log in `dir`. `sim` simulates crashes that
    /// lose unsynced bytes (tests).
    ///
    /// # Errors
    /// raft-engine failed to open.
    pub fn open(
        dir: impl AsRef<Path>,
        sync: SyncMode,
        sim: Option<Arc<SimDisk>>,
    ) -> Result<Arc<Self>, RaftError> {
        Self::open_sealed(dir, sync, sim, None)
    }

    /// [`EngineLogStore::open`], with its files sealed by `keyring`'s node
    /// key (SE2022; the engine's keyring, [`sprig_engine::Engine::keyring`]).
    ///
    /// # Errors
    /// raft-engine failed to open.
    pub fn open_sealed(
        dir: impl AsRef<Path>,
        sync: SyncMode,
        sim: Option<Arc<SimDisk>>,
        keyring: Option<Arc<sprig_engine::crypt::Keyring>>,
    ) -> Result<Arc<Self>, RaftError> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)
            .map_err(|e| RaftError::Storage(format!("create {}: {e}", dir.display())))?;
        let cfg = raft_engine::Config {
            dir: dir.to_string_lossy().into_owned(),
            recovery_mode: RecoveryMode::TolerateTailCorruption,
            batch_compression_threshold: ReadableSize::kb(4),
            target_file_size: ReadableSize::mb(32),
            purge_threshold: ReadableSize::mb(64),
            enable_log_recycle: false,
            ..raft_engine::Config::default()
        };
        let fs = Arc::new(LogFs::new(sync, sim).with_keyring(keyring));
        let opened = Arc::clone(&fs);
        // Opening reads the files; raft-engine's per-thread read cache must
        // start empty (several logs can live in one process).
        let engine = on_fresh_thread(move || {
            raft_engine::Engine::open_with_file_system(cfg, opened)
                .map_err(|e| engine_err("open", &e))
        })?;
        Ok(Arc::new(Self {
            engine,
            fs,
            dir,
            blobs: OnceLock::new(),
            pipeline: AtomicUsize::new(SYNC_PIPELINE),
        }))
    }

    /// How many syncs the log writer thread may run at once while it goes
    /// on writing ([`LogStore::sync_pipeline`]); 0 writes and syncs in one
    /// call, one after another. Set it before the node starts.
    pub fn set_sync_pipeline(&self, n: usize) {
        self.pipeline.store(n, Ordering::Release);
    }

    /// Keeps large notes in `blobs` (see the type's docs). Set it before the
    /// node opens: its recovery reads the log, and references must be put
    /// back. Only the first call counts.
    pub fn set_note_blobs(&self, blobs: Arc<NoteBlobs>) {
        let _ = self.blobs.set(blobs);
    }

    /// The note blobs, if set.
    #[must_use]
    pub fn note_blobs(&self) -> Option<&Arc<NoteBlobs>> {
        self.blobs.get()
    }

    /// One batch as raft-engine writes it, taking notes out into `take`.
    fn log_batch(batch: &WriteBatch, take: Option<&NoteBlobs>) -> Result<LogBatch, RaftError> {
        let mut lb = LogBatch::with_capacity(batch.groups.len());
        for w in &batch.groups {
            let g = w.group;
            let enc = |e: raft_engine::Error| engine_err("encode", &e);
            if let Some(t) = w.remove {
                lb.add_command(g, Command::Clean);
                lb.put(g, KEY_TOMB.to_vec(), t.to_le_bytes().to_vec())
                    .map_err(enc)?;
                continue;
            }
            match &w.snapshot {
                Some(SnapshotWrite::Install(s)) => {
                    lb.add_command(g, Command::Clean);
                    lb.put_message(g, KEY_SNAP.to_vec(), s).map_err(enc)?;
                }
                Some(SnapshotWrite::Checkpoint(s)) => {
                    lb.put_message(g, KEY_SNAP.to_vec(), s).map_err(enc)?;
                    lb.add_command(
                        g,
                        Command::Compact {
                            index: s.get_metadata().index + 1,
                        },
                    );
                }
                None => {}
            }
            if !w.entries.is_empty() {
                let entries = match take {
                    Some(b) => take_out(b, g, &w.entries)?,
                    None => Cow::Borrowed(&w.entries[..]),
                };
                if entries.iter().any(|e| e.data.len() >= RESERVE_MIN) {
                    let large: Vec<WriteEntry> = entries.iter().cloned().map(WriteEntry).collect();
                    lb.add_entries::<WriteEntryExt>(g, &large).map_err(enc)?;
                } else {
                    lb.add_entries::<EntryExt>(g, &entries).map_err(enc)?;
                }
            }
            if let Some(hs) = &w.hard_state {
                lb.put_message(g, KEY_HS.to_vec(), hs).map_err(enc)?;
            }
        }
        Ok(lb)
    }

    /// [`EngineLogStore::put_back`] at recovery: entries whose notes were
    /// in a blob file's unsynced tail when the node stopped (the log's last
    /// write, never reported persisted) are cut off with everything after
    /// them. Returns the index of the first entry cut.
    fn put_back_recovered(
        &self,
        group: GroupId,
        entries: &mut Vec<Entry>,
    ) -> Result<Option<u64>, RaftError> {
        let Some(b) = self.blobs.get() else {
            return Ok(None);
        };
        for i in 0..entries.len() {
            let e = &mut entries[i];
            match b.put_back(group, e.index, e.term, &e.data) {
                Ok(Some(d)) => e.data = d.into(),
                Ok(None) => {}
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                    let cut = e.index;
                    tracing::warn!(group, index = cut, dropped = entries.len() - i, error = %err, "raft log: entries of the last write lost their notes in a crash; cut off (they were never reported persisted)");
                    entries.truncate(i);
                    return Ok(Some(cut));
                }
                Err(err) => return Err(RaftError::Storage(format!("note blobs: {err}"))),
            }
        }
        Ok(None)
    }

    /// Puts back the notes `entries` (read from the log) refer to.
    fn put_back(&self, group: GroupId, entries: &mut [Entry]) -> Result<(), RaftError> {
        let Some(b) = self.blobs.get() else {
            return Ok(());
        };
        for e in entries {
            if let Some(d) = b
                .put_back(group, e.index, e.term, &e.data)
                .map_err(|err| RaftError::Storage(format!("note blobs: {err}")))?
            {
                e.data = d.into();
            }
        }
        Ok(())
    }

    /// Bytes of log files on disk.
    #[must_use]
    pub fn disk_bytes(&self) -> u64 {
        self.engine.get_used_size() as u64
    }
}

/// Runs `f` on a new thread: raft-engine caches the last block it read in a
/// per-thread slot keyed by file position only, so reads of two logs on one
/// thread could mix.
fn on_fresh_thread<T: Send>(
    f: impl FnOnce() -> Result<T, RaftError> + Send,
) -> Result<T, RaftError> {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .name("sprig-raft-read".into())
            .spawn_scoped(s, f)
            .map_err(|e| RaftError::Storage(format!("spawn reader: {e}")))?
            .join()
            .unwrap_or_else(|p| std::panic::resume_unwind(p))
    })
}

impl EngineLogStore {
    /// [`LogStore::recover_from`] (`tail` `None`), or
    /// [`LogStore::recover_lean`] holding only the newest `tail` bytes of
    /// each group's entries.
    fn recover_groups(
        &self,
        from: &mut dyn FnMut(&RecoveredGroup) -> Result<u64, RaftError>,
        tail: Option<usize>,
    ) -> Result<Vec<RecoveredGroup>, RaftError> {
        // The groups' records on a fresh thread (raft-engine's read cache);
        // `from` runs here, between them (it may read the log itself).
        let heads = on_fresh_thread(|| {
            let mut out = Vec::new();
            let mut groups = self.engine.raft_groups();
            groups.sort_unstable();
            for g in groups {
                let read = |e: raft_engine::Error| engine_err("read", &e);
                let tomb = self.engine.get(g, KEY_TOMB);
                if let Some(t) = tomb {
                    let mut b = [0u8; 8];
                    let n = t.len().min(8);
                    b[..n].copy_from_slice(&t[..n]);
                    out.push(RecoveredGroup {
                        group: g,
                        tombstone: Some(u64::from_le_bytes(b)),
                        ..RecoveredGroup::default()
                    });
                    continue;
                }
                let hard_state = self
                    .engine
                    .get_message::<HardState>(g, KEY_HS)
                    .map_err(read)?
                    .unwrap_or_default();
                let snapshot = self
                    .engine
                    .get_message::<Snapshot>(g, KEY_SNAP)
                    .map_err(read)?
                    .unwrap_or_default();
                out.push(RecoveredGroup {
                    group: g,
                    hard_state,
                    snapshot,
                    entries: Vec::new(),
                    tombstone: None,
                    skipped: Skipped::default(),
                });
            }
            Ok(out)
        })?;
        let mut out = Vec::with_capacity(heads.len());
        for mut rg in heads {
            if rg.tombstone.is_some() {
                out.push(rg);
                continue;
            }
            let keep_from = from(&rg)?;
            let g = rg.group;
            let si = rg.snapshot.get_metadata().index;
            let (lo, last) = match (self.engine.first_index(g), self.engine.last_index(g)) {
                (Some(first), Some(last)) => (first.max(keep_from).max(si + 1), last),
                _ => (1, 0),
            };
            let cut = if let Some(tail) = tail {
                self.read_lean(g, lo, last, tail, &mut rg)?
            } else {
                let mut entries = on_fresh_thread(|| {
                    let mut entries = Vec::new();
                    if lo <= last {
                        fetch(&self.engine, g, lo, last + 1, None, &mut entries)
                            .map_err(|e| engine_err("read", &e))?;
                    }
                    Ok(entries)
                })?;
                entries.retain(|e| e.index > si);
                let cut = self.put_back_recovered(g, &mut entries)?;
                rg.entries = entries;
                cut
            };
            if let Some(cut) = cut {
                // Never reported persisted: raft-rs re-fetches them.
                // The commit index learned with them may not pass the
                // log's end.
                rg.hard_state.commit = rg.hard_state.commit.min(cut - 1);
            }
            out.push(rg);
        }
        Ok(out)
    }

    /// A recovered group's entries `lo..=last`, read [`SCAN_BATCH`] bytes at
    /// a time with their notes put back one by one: the newest `tail` bytes
    /// go to `rg.entries`, the older ones only into `rg.skipped` (their
    /// terms and sizes). So a node whose store lost much (a WAL-off store's
    /// memtables) or whose observers' floors hold much of the log opens
    /// with a bounded memory, not the whole unapplied log twice over
    /// (SE1113). Returns where the last write's entries were cut off, as
    /// [`EngineLogStore::put_back_recovered`] does.
    fn read_lean(
        &self,
        g: GroupId,
        lo: u64,
        last: u64,
        tail: usize,
        rg: &mut RecoveredGroup,
    ) -> Result<Option<u64>, RaftError> {
        let blobs = self.blobs.get();
        let mut held: std::collections::VecDeque<Entry> = std::collections::VecDeque::new();
        let mut held_bytes = 0usize;
        let mut skipped = Skipped::default();
        let mut cut = None;
        let mut from = lo;
        'read: while from <= last {
            let batch = on_fresh_thread(|| {
                let mut v = Vec::new();
                fetch(&self.engine, g, from, last + 1, Some(SCAN_BATCH), &mut v)
                    .map_err(|e| engine_err("read", &e))?;
                Ok(v)
            })?;
            let Some(next) = batch.last().map(|e| e.index + 1) else {
                break;
            };
            let n = batch.len();
            for (i, mut e) in batch.into_iter().enumerate() {
                if let Some(b) = blobs {
                    match b.put_back(g, e.index, e.term, &e.data) {
                        Ok(Some(d)) => e.data = d.into(),
                        Ok(None) => {}
                        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                            cut = Some(e.index);
                            tracing::warn!(group = g, index = e.index, dropped = (n - i) as u64 + last.saturating_sub(next - 1), error = %err, "raft log: entries of the last write lost their notes in a crash; cut off (they were never reported persisted)");
                            break 'read;
                        }
                        Err(err) => return Err(RaftError::Storage(format!("note blobs: {err}"))),
                    }
                }
                held_bytes += e.data.len();
                held.push_back(e);
                while held_bytes > tail
                    && let Some(f) = held.pop_front()
                {
                    held_bytes -= f.data.len();
                    skipped.push(&f);
                }
            }
            from = next;
        }
        if !skipped.sizes.is_empty() {
            tracing::info!(
                group = g,
                from = skipped.first,
                skipped = skipped.sizes.len(),
                skipped_mb = skipped.sizes.iter().map(|s| u64::from(*s)).sum::<u64>() >> 20,
                held = held.len(),
                "raft: recovered a group's log, holding only its newest entries (the rest are read back when needed)"
            );
        }
        rg.skipped = skipped;
        rg.entries = held.into();
        Ok(cut)
    }
}

impl EngineLogStore {
    /// The entries `from..to` of `group`, on a fresh thread (raft-engine's
    /// per-thread read cache starts empty); with `max_bytes`, only as many
    /// as hold about that much (at least one).
    fn read_range(
        &self,
        group: GroupId,
        from: u64,
        to: u64,
        max_bytes: Option<usize>,
    ) -> Result<Vec<Entry>, RaftError> {
        on_fresh_thread(|| {
            let Some(first) = self.engine.first_index(group) else {
                return Ok(Vec::new());
            };
            let last = self.engine.last_index(group).unwrap_or(0);
            let (lo, hi) = (from.max(first), to.min(last + 1));
            let mut out = Vec::new();
            if lo < hi {
                fetch(&self.engine, group, lo, hi, max_bytes, &mut out)
                    .map_err(|e| engine_err("read", &e))?;
            }
            self.put_back(group, &mut out)?;
            Ok(out)
        })
    }

    /// Writes raft-engine batches in order, the sync with the last one that
    /// writes anything (raft-engine skips an empty one, sync and all).
    fn write_lbs(&self, lbs: Vec<LogBatch>, sync: bool) -> Result<(), (usize, RaftError)> {
        let last = lbs.iter().rposition(|lb| !lb.is_empty());
        for (i, mut lb) in lbs.into_iter().enumerate() {
            if lb.is_empty() {
                continue;
            }
            self.engine
                .write(&mut lb, sync && Some(i) == last)
                .map_err(|e| (i, engine_err("write", &e)))?;
        }
        Ok(())
    }
}

/// `entries` with the notes `blobs` picks taken out (borrowed when none
/// is).
fn take_out<'a>(
    blobs: &NoteBlobs,
    group: GroupId,
    entries: &'a [Entry],
) -> Result<Cow<'a, [Entry]>, RaftError> {
    let mut out: Option<Vec<Entry>> = None;
    for (i, e) in entries.iter().enumerate() {
        let taken = blobs
            .take_out(group, e.index, e.term, &e.data)
            .map_err(|err| RaftError::Storage(format!("note blobs: {err}")))?;
        if let Some(d) = taken {
            let v = out.get_or_insert_with(|| entries[..i].to_vec());
            let mut e = e.clone();
            e.data = d.into();
            v.push(e);
        } else if let Some(v) = out.as_mut() {
            v.push(e.clone());
        }
    }
    Ok(out.map_or(Cow::Borrowed(entries), Cow::Owned))
}

/// Test clusters only (`SPRIGDB_ENGINE_INSECURE_CLUSTER=true`): with
/// `SPRIGDB_TEST_RAFT_SYNC_DELAY_FILE` naming a file that holds `<min ms>
/// [<max ms>]`, every log sync first waits a delay in that range, as a slow
/// or shared disk's syncs do. The file is read again every 100 ms; a
/// missing or empty file delays nothing. Unset (always outside tests): no
/// delay and no file reads.
fn test_sync_delay() -> Duration {
    use std::sync::atomic::AtomicU64;
    use std::time::Instant;
    struct Hook {
        path: PathBuf,
        range: Mutex<(Option<Instant>, u64, u64)>,
        n: AtomicU64,
    }
    static HOOK: OnceLock<Option<Hook>> = OnceLock::new();
    let hook = HOOK.get_or_init(|| {
        let path = std::env::var("SPRIGDB_TEST_RAFT_SYNC_DELAY_FILE").ok().filter(|v| !v.trim().is_empty())?;
        let test = std::env::var("SPRIGDB_ENGINE_INSECURE_CLUSTER").is_ok_and(|v| v.eq_ignore_ascii_case("true"));
        if !test {
            tracing::warn!("SPRIGDB_TEST_RAFT_SYNC_DELAY_FILE is ignored: it is honoured only on test clusters (SPRIGDB_ENGINE_INSECURE_CLUSTER=true)");
            return None;
        }
        tracing::warn!(path, "test cluster: raft log syncs wait the delay in the sync delay file");
        Some(Hook {
            path: PathBuf::from(path),
            range: Mutex::new((None, 0, 0)),
            n: AtomicU64::new(0),
        })
    });
    let Some(h) = hook else {
        return Duration::ZERO;
    };
    let (lo, hi) = {
        let mut r = h.range.lock().unwrap_or_else(PoisonError::into_inner);
        if r.0
            .is_none_or(|t| t.elapsed() >= Duration::from_millis(100))
        {
            let text = std::fs::read_to_string(&h.path).unwrap_or_default();
            let v: Vec<u64> = text
                .split_whitespace()
                .filter_map(|x| x.parse().ok())
                .collect();
            let lo = v.first().copied().unwrap_or(0);
            let hi = v.get(1).copied().unwrap_or(lo).max(lo);
            *r = (Some(Instant::now()), lo, hi);
        }
        (r.1, r.2)
    };
    if hi == 0 {
        return Duration::ZERO;
    }
    // A spread over the range from a counter (no RNG dependency).
    let k =
        h.n.fetch_add(1, Ordering::Relaxed)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            >> 33;
    Duration::from_millis(lo + k % (hi - lo + 1))
}

impl LogStore for EngineLogStore {
    fn write(&self, batch: &WriteBatch, sync: bool) -> Result<(), RaftError> {
        self.write_all(&[batch], sync).map_err(|(_, e)| e)
    }

    fn write_all(&self, batches: &[&WriteBatch], sync: bool) -> Result<(), (usize, RaftError)> {
        if sync {
            let d = test_sync_delay();
            if !d.is_zero() {
                std::thread::sleep(d);
            }
        }
        // Notes leave only synced writes. Their blobs are written before
        // the log and synced alongside its write and sync; the write counts
        // as persisted only once both are done (a crash between them cuts
        // the log there on recovery: see `NoteBlobs`).
        let take = self
            .blobs
            .get()
            .filter(|b| sync && b.takes())
            .map(Arc::as_ref);
        let mut lbs = Vec::with_capacity(batches.len());
        for b in batches {
            lbs.push(Self::log_batch(b, take).map_err(|e| (0, e))?);
        }
        let blob_err =
            |what: &str, e: &std::io::Error| RaftError::Storage(format!("note blobs: {what}: {e}"));
        let Some(b) = take else {
            return self.write_lbs(lbs, sync);
        };
        b.write_out().map_err(|e| (0, blob_err("write", &e)))?;
        std::thread::scope(|s| {
            let synced = std::thread::Builder::new()
                .name("sprig-raft-blob-sync".into())
                .spawn_scoped(s, || b.sync());
            let wrote = self.write_lbs(lbs, sync);
            let synced = match synced {
                Ok(t) => t.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
                // No thread: sync here.
                Err(_) => b.sync(),
            };
            wrote?;
            synced.map_err(|e| (0, blob_err("sync", &e)))
        })
    }

    fn sync_pipeline(&self) -> usize {
        self.pipeline.load(Ordering::Acquire)
    }

    fn write_unsynced(
        &self,
        batches: &[&WriteBatch],
        sync: bool,
    ) -> Result<(), (usize, RaftError)> {
        // As `write_all`, without the syncs: the blobs go out before the
        // log's write that refers to them, and one later sync covers both.
        let take = self
            .blobs
            .get()
            .filter(|b| sync && b.takes())
            .map(Arc::as_ref);
        let mut lbs = Vec::with_capacity(batches.len());
        for b in batches {
            lbs.push(Self::log_batch(b, take).map_err(|e| (0, e))?);
        }
        if let Some(b) = take {
            b.write_out()
                .map_err(|e| (0, RaftError::Storage(format!("note blobs: write: {e}"))))?;
        }
        self.write_lbs(lbs, false)
    }

    fn sync_written(&self) -> Result<(), RaftError> {
        let d = test_sync_delay();
        if !d.is_zero() {
            std::thread::sleep(d);
        }
        let log = || {
            self.fs
                .sync_written()
                .map_err(|e| RaftError::Storage(format!("sync: {e}")))
        };
        let Some(b) = self.blobs.get() else {
            return log();
        };
        let blob = || {
            b.sync()
                .map_err(|e| RaftError::Storage(format!("note blobs: sync: {e}")))
        };
        // Both files' syncs at once: on a journaling file system both
        // files' size changes then ride one journal commit. Each returns
        // only once its file's writes made before this call are durable
        // (a sync still running for them is waited for).
        std::thread::scope(|s| {
            let synced = std::thread::Builder::new()
                .name("sprig-raft-blob-sync".into())
                .spawn_scoped(s, blob);
            let logged = log();
            let synced = match synced {
                Ok(t) => t.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
                Err(_) => blob(),
            };
            logged.and(synced)
        })
    }

    fn first_index(&self, group: GroupId) -> Option<u64> {
        self.engine.first_index(group)
    }

    fn reads_ranges(&self) -> bool {
        true
    }

    fn entries(&self, group: GroupId, from: u64, to: u64) -> Result<Vec<Entry>, RaftError> {
        self.read_range(group, from, to, None)
    }

    fn entries_capped(
        &self,
        group: GroupId,
        from: u64,
        to: u64,
        max_bytes: usize,
    ) -> Result<Vec<Entry>, RaftError> {
        // raft-engine stops by the entries' sizes in its index, before it
        // reads (and decompresses) anything.
        self.read_range(group, from, to, Some(max_bytes))
    }

    fn recover(&self) -> Result<Vec<RecoveredGroup>, RaftError> {
        self.recover_from(&mut |_| Ok(0))
    }

    fn recover_from(
        &self,
        from: &mut dyn FnMut(&RecoveredGroup) -> Result<u64, RaftError>,
    ) -> Result<Vec<RecoveredGroup>, RaftError> {
        self.recover_groups(from, None)
    }

    fn recover_lean(
        &self,
        from: &mut dyn FnMut(&RecoveredGroup) -> Result<u64, RaftError>,
        tail_bytes: usize,
    ) -> Result<Vec<RecoveredGroup>, RaftError> {
        self.recover_groups(from, Some(tail_bytes))
    }

    fn scan(
        &self,
        group: GroupId,
        from: u64,
        to: u64,
        f: &mut dyn FnMut(&Entry) -> Result<(), RaftError>,
    ) -> Result<(), RaftError> {
        let Some(first) = self.engine.first_index(group) else {
            return Ok(());
        };
        let last = self.engine.last_index(group).unwrap_or(0);
        let mut lo = from.max(first);
        let hi = to.min(last + 1);
        while lo < hi {
            let batch = on_fresh_thread(|| {
                let mut v = Vec::new();
                fetch(&self.engine, group, lo, hi, Some(SCAN_BATCH), &mut v)
                    .map_err(|e| engine_err("read", &e))?;
                Ok(v)
            })?;
            let Some(next) = batch.last().map(|e| e.index + 1) else {
                break;
            };
            for e in &batch {
                f(e)?;
            }
            lo = next;
        }
        Ok(())
    }

    fn maintain(&self) {
        let began = std::time::Instant::now();
        let r = on_fresh_thread(|| {
            self.engine
                .purge_expired_files()
                .map_err(|e| engine_err("purge", &e))
        });
        // raft-engine names the groups whose entries in old files it would
        // rather see trimmed (a floor holds them); past a few asks it
        // rewrites them itself, which is the slow part (SE1160).
        let took = began.elapsed();
        if took >= std::time::Duration::from_secs(1) {
            tracing::warn!(
                took_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX),
                held_groups = ?r.as_ref().ok(),
                "raft log: purging old log files took long (entries old files still hold are rewritten)"
            );
        }
        // With a holder (the stream log) registered, its own maintenance
        // removes blob files: it knows which ones its segments refer to.
        if let Some(b) = self.blobs.get()
            && !b.has_holder()
        {
            b.collect(&|g| self.engine.first_index(g));
        }
    }
}

/// The bytes one read of [`LogStore::scan`] holds at most (one entry more).
const SCAN_BATCH: usize = 32 << 20;

/// The encoded size of a message, for budgets and tests.
#[must_use]
pub fn encoded_len(m: &impl protobuf::Message) -> usize {
    m.compute_size() as usize
}

#[cfg(test)]
mod tests;
