//! raft-rs's view of one group's log: the hard state, the snapshot point,
//! and the entries since it.
//!
//! **Entries are read on demand** (SE890; SE621's and SE682's "left"). With
//! a log store to read from ([`GroupStorage::read_from`]), memory holds only
//! the entries not yet written and a short tail of written ones (what a
//! leader sends its followers next). Older entries are read back from the
//! log store when raft-rs asks for them (a replica that fell behind, a
//! snapshot pin, an observer's lagging floor), so the log a node keeps no
//! longer costs memory. Every entry's term and size stay in memory (a term
//! per run of equal terms, four bytes per entry), so term checks and the
//! trimming decisions never read the disk. Without a log store (tests, the
//! simulator), every entry stays in memory as before.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use raft::prelude::{ConfState, Entry, HardState, Snapshot, SnapshotMetadata};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};

use crate::logstore::{LogStore, Skipped};
use crate::{GroupId, RaftError};

/// Entries read back from the log store, and their bytes, in this process.
static READ_BACK: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];

/// Entries read back from the log store since the process started, and
/// their payload bytes (the memory governor's misses for `raft_tail`).
pub(crate) fn read_backs() -> (u64, u64) {
    (
        READ_BACK[0].load(Ordering::Relaxed),
        READ_BACK[1].load(Ordering::Relaxed),
    )
}

/// The most bytes of entries one read back from the log store asks for
/// (SE1114). A ready of committed entries (at most 64 MiB) is one call.
const READ_CALL_BYTES: u64 = 64 << 20;

/// The most bytes of written entries raft-rs hasn't handed to apply yet
/// that a group keeps in memory past its tail (SE1752): a large entry the
/// node just wrote is applied from memory, not read back from the log store
/// (raft-engine's read decompresses its block and copies the entry out:
/// twice or three times its size for a moment, on the leader and on every
/// follower). Past this the oldest leave memory as before (a leader that
/// can't commit keeps writing its log).
const UNHANDED_MAX: usize = 256 << 20;

/// Where a group's written entries are read back from.
#[derive(Clone)]
struct Reader {
    log: Arc<dyn LogStore>,
    group: GroupId,
    /// Entries up to here are written to the log store.
    written: u64,
    /// The node's budget for reading entries back to send them (SE1532).
    pace: Option<Arc<SendReads>>,
}

/// How much of the log a node's groups read back from the log store to
/// send to followers in one driver turn (SE1532). A follower far behind
/// (a move's target after its restore) asks for every entry since its
/// snapshot: raft-rs fills up to `max_inflight_msgs` appends of up to 1 MiB
/// each in one go, read back on the driver, and the turn took 150-280 ms
/// while every group's commits waited. Past the budget a read is put off
/// (raft-rs's asynchronous fetch: `LogTemporarilyUnavailable`) and the
/// driver asks raft-rs to send again in its next turn.
#[derive(Debug)]
pub(crate) struct SendReads {
    /// The driver's turn: a group's budget starts anew in each.
    turn: AtomicU64,
    /// Bytes one group may read back for sends in a turn.
    per_turn: u64,
    /// Groups with a send put off, for the next turn.
    deferred: std::sync::Mutex<BTreeSet<GroupId>>,
}

impl SendReads {
    pub(crate) fn new(per_turn: u64) -> Self {
        Self {
            turn: AtomicU64::new(0),
            per_turn,
            deferred: std::sync::Mutex::new(BTreeSet::new()),
        }
    }

    /// A new driver turn: the groups whose sends were put off (their
    /// budgets start anew).
    pub(crate) fn next_turn(&self) -> BTreeSet<GroupId> {
        self.turn.fetch_add(1, Ordering::Relaxed);
        std::mem::take(
            &mut *self
                .deferred
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Whether some group's send waits for the next turn.
    pub(crate) fn pending(&self) -> bool {
        !self
            .deferred
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }
}

/// Sends raft-rs asked for that were put off (SE1532). A clone (raft-rs
/// never clones a group's storage; tests do) starts with none.
#[derive(Default)]
struct PutOff(RefCell<Vec<GetEntriesContext>>);

impl Clone for PutOff {
    fn clone(&self) -> Self {
        Self::default()
    }
}

/// One group's log as raft-rs reads it. The driver keeps it equal to what it
/// has written to the log store, plus what it is writing.
#[derive(Default, Clone)]
pub(crate) struct GroupStorage {
    hs: HardState,
    /// The conf state at the snapshot point: what raft-rs starts from.
    cs: ConfState,
    /// The snapshot point: entries at or below it are gone.
    snap: SnapshotMetadata,
    /// The entries held in memory: `held_from()` to `last()`.
    entries: VecDeque<Entry>,
    /// Terms of the entries in `(snap.index, last()]`, one per run of equal
    /// terms: `(first index of the run, term)`, in order.
    terms: Vec<(u64, u64)>,
    /// Payload bytes of each entry in `(snap.index, last()]`.
    sizes: VecDeque<u32>,
    /// Payload bytes of the entries held in memory.
    held_bytes: usize,
    /// Written entries past this many held bytes are dropped from memory
    /// (oldest first) and read back on demand.
    tail_bytes: usize,
    reader: Option<Reader>,
    /// The newest snapshot of the state machine, for followers that need
    /// one.
    cached: Option<Snapshot>,
    /// The last membership change applied here: no snapshot below it is
    /// offered (SE1103).
    conf_floor: u64,
    /// raft-rs asked for a snapshot that isn't there yet.
    wanted: Cell<bool>,
    /// The last entry raft-rs handed to apply ([`GroupStorage::set_handed`]);
    /// `None` until the driver says.
    handed: Option<u64>,
    /// Bytes read back for sends in a driver turn: (turn, bytes) (SE1532).
    send_reads: Cell<(u64, u64)>,
    /// Sends put off to the next turn.
    put_off: PutOff,
}

fn size_of(e: &Entry) -> u32 {
    u32::try_from(e.data.len()).unwrap_or(u32::MAX)
}

impl GroupStorage {
    /// A log rebuilt from what the log store recovered.
    ///
    /// # Errors
    /// As for [`GroupStorage::recovered_from`].
    pub(crate) fn recovered(
        hs: HardState,
        snap: &Snapshot,
        entries: Vec<Entry>,
    ) -> Result<Self, RaftError> {
        Self::recovered_from(hs, snap, &Skipped::default(), entries)
    }

    /// A log rebuilt from what the log store recovered, with entries it left
    /// on disk (`skipped`, just before `entries`): their terms and sizes are
    /// kept, and they are read back from the log store on demand, as
    /// written entries past the tail are ([`GroupStorage::read_from`] must
    /// be called before anything reads them) (SE1113).
    ///
    /// # Errors
    /// The recovered entries don't follow the snapshot point one by one (a
    /// hole in the log): raft-rs can't use such a log, and held as it was,
    /// every index past the hole read the wrong entry (SE2203). A log store
    /// never recovers one; a node wrote one only through the bugs SE2200 to
    /// SE2202 fixed.
    pub(crate) fn recovered_from(
        hs: HardState,
        snap: &Snapshot,
        skipped: &Skipped,
        entries: Vec<Entry>,
    ) -> Result<Self, RaftError> {
        let meta = snap.get_metadata().clone();
        let mut s = Self {
            hs,
            cs: meta.get_conf_state().clone(),
            snap: meta,
            ..Self::default()
        };
        let index = s.snap.index;
        if !skipped.sizes.is_empty() && skipped.first == index + 1 {
            s.sizes.extend(skipped.sizes.iter().copied());
            s.terms.extend(skipped.terms.iter().copied());
            // Nothing held yet: `held_from()` is past the skipped entries.
        } else if !skipped.sizes.is_empty() && skipped.first > index + 1 {
            // The log left on disk starts past the snapshot point: a hole,
            // as below (SE2203). Ignored, the group opened without its log
            // and a lone replica lost committed entries.
            return Err(RaftError::Storage(format!(
                "the log has a hole: entry {} follows entry {index} (snapshot point {index} at term {}, \
                 {} entries left on disk from {})",
                skipped.first,
                s.snap.term,
                skipped.sizes.len(),
                skipped.first,
            )));
        } else if !skipped.sizes.is_empty() {
            // Not where the log starts: never so from the log store; keep
            // the log as raft-rs can use it (only what follows the snapshot
            // point).
            tracing::warn!(
                first = skipped.first,
                snapshot = index,
                "raft: recovered entries left on disk don't follow the snapshot point; ignored"
            );
            return Ok(s);
        }
        let kept: Vec<Entry> = entries.into_iter().filter(|e| e.index > index).collect();
        let mut next = s.last() + 1;
        for e in &kept {
            if e.index != next {
                return Err(RaftError::Storage(format!(
                    "the log has a hole: entry {} follows entry {} (snapshot point {index} at term {}, \
                     {} entries recovered, from {} to {})",
                    e.index,
                    next - 1,
                    s.snap.term,
                    kept.len(),
                    kept.first().map_or(0, |e| e.index),
                    kept.last().map_or(0, |e| e.index),
                )));
            }
            next += 1;
        }
        s.append(&kept);
        Ok(s)
    }

    /// Reads written entries back from `log` (as `group`) instead of
    /// holding them: what is recovered counts as written, and from now on
    /// at most `tail_bytes` of written entries stay in memory.
    pub(crate) fn read_from(&mut self, log: Arc<dyn LogStore>, group: GroupId, tail_bytes: usize) {
        self.reader = Some(Reader {
            log,
            group,
            written: self.last(),
            pace: None,
        });
        self.tail_bytes = tail_bytes;
        self.evict();
    }

    /// Reads back for sends at most what `pace` allows a turn (SE1532).
    pub(crate) fn pace_sends(&mut self, pace: Arc<SendReads>) {
        if let Some(r) = self.reader.as_mut() {
            r.pace = Some(pace);
        }
    }

    /// The sends put off to this turn, for raft-rs to make again
    /// (`RawNode::on_entries_fetched`).
    pub(crate) fn take_put_off(&mut self) -> Vec<GetEntriesContext> {
        std::mem::take(self.put_off.0.get_mut())
    }

    /// Entries up to `index` are written: those past the tail leave memory.
    pub(crate) fn set_written(&mut self, index: u64) {
        if let Some(r) = self.reader.as_mut() {
            r.written = index.min(self.snap.index + self.sizes.len() as u64);
            self.evict();
        }
    }

    /// Sets how many bytes of written entries stay in memory.
    pub(crate) fn set_tail_bytes(&mut self, bytes: usize) {
        if self.tail_bytes != bytes {
            self.tail_bytes = bytes;
            self.evict();
        }
    }

    /// raft-rs handed the entries up to `index` to apply: written ones may
    /// leave memory; later ones stay (up to [`UNHANDED_MAX`] past the tail)
    /// until handed, so their apply doesn't read them back (SE1752).
    pub(crate) fn set_handed(&mut self, index: u64) {
        if self.handed.is_none_or(|h| h < index) {
            self.handed = Some(index);
            self.evict();
        }
    }

    fn evict(&mut self) {
        let Some(r) = &self.reader else {
            return;
        };
        while self.held_bytes > self.tail_bytes
            && let Some(front) = self.entries.front()
            && front.index <= r.written
            && (self.handed.is_none_or(|h| front.index <= h)
                || self.held_bytes > self.tail_bytes.saturating_add(UNHANDED_MAX))
        {
            self.held_bytes -= front.data.len();
            self.entries.pop_front();
        }
    }

    /// The first index held in memory.
    fn held_from(&self) -> u64 {
        self.last() + 1 - self.entries.len() as u64
    }

    pub(crate) fn hard_state(&self) -> &HardState {
        &self.hs
    }

    pub(crate) fn set_hard_state(&mut self, hs: HardState) {
        self.hs = hs;
    }

    pub(crate) fn snapshot_index(&self) -> u64 {
        self.snap.index
    }

    pub(crate) fn last(&self) -> u64 {
        self.snap.index + self.sizes.len() as u64
    }

    /// The term of the entry at `index`, if the log holds it.
    pub(crate) fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.snap.index {
            return Some(self.snap.term);
        }
        if index < self.snap.index || index > self.last() {
            return None;
        }
        let run = self.terms.partition_point(|(first, _)| *first <= index);
        run.checked_sub(1).map(|i| self.terms[i].1)
    }

    /// Appends `ents`, replacing every entry from the first one's index on.
    pub(crate) fn append(&mut self, ents: &[Entry]) {
        let Some(first) = ents.first().map(|e| e.index) else {
            return;
        };
        let first = first.max(self.snap.index + 1);
        // Where memory's entries start, taken before anything is dropped:
        // `held_from` counts back from `last()`, which the truncation of
        // `sizes` below moves. Taken after it, a replaced tail held in
        // memory stayed there, and every older index read the entry after
        // its own (SE1100).
        let held_from = self.held_from();
        // Drop what the new entries replace.
        let keep = usize::try_from(first - self.snap.index - 1).unwrap_or(usize::MAX);
        self.sizes.truncate(keep.min(self.sizes.len()));
        let run = self.terms.partition_point(|(f, _)| *f < first);
        self.terms.truncate(run);
        if first >= held_from {
            let k = usize::try_from(first - held_from).unwrap_or(usize::MAX);
            for e in self.entries.drain(k.min(self.entries.len())..) {
                self.held_bytes -= e.data.len();
            }
        } else {
            self.entries.clear();
            self.held_bytes = 0;
        }
        if let Some(r) = self.reader.as_mut() {
            r.written = r.written.min(first - 1);
        }
        for e in ents.iter().filter(|e| e.index >= first) {
            self.sizes.push_back(size_of(e));
            if self.terms.last().is_none_or(|(_, t)| *t != e.term) {
                self.terms.push((e.index, e.term));
            }
            self.held_bytes += e.data.len();
            self.entries.push_back(e.clone());
        }
        debug_assert!(
            self.entries
                .front()
                .is_none_or(|e| e.index == self.held_from())
                && self.entries.back().is_none_or(|e| e.index == self.last()),
            "the entries held in memory are out of step with the log's indexes"
        );
    }

    /// Drops every entry at or below `index` (the new snapshot point).
    fn drop_to(&mut self, index: u64) {
        let d = usize::try_from(index.saturating_sub(self.snap.index)).unwrap_or(usize::MAX);
        self.sizes.drain(..d.min(self.sizes.len()));
        let cut = index.saturating_add(1);
        let run = self.terms.partition_point(|(f, _)| *f <= index);
        // The run holding `index + 1`, if any, now starts there.
        if run > 0 && (run == self.terms.len() || self.terms[run].0 > cut) {
            self.terms[run - 1].0 = cut;
            self.terms.drain(..run - 1);
        } else {
            self.terms.drain(..run);
        }
        while self.entries.front().is_some_and(|e| e.index <= index) {
            if let Some(e) = self.entries.pop_front() {
                self.held_bytes -= e.data.len();
            }
        }
        if self.sizes.is_empty() {
            self.terms.clear();
        }
    }

    /// Replaces the whole log with `snap` (a follower installing one).
    pub(crate) fn install(&mut self, snap: &Snapshot) {
        let meta = snap.get_metadata();
        self.entries.clear();
        self.sizes.clear();
        self.terms.clear();
        self.held_bytes = 0;
        self.snap = meta.clone();
        self.cs = meta.get_conf_state().clone();
        if let Some(r) = self.reader.as_mut() {
            r.written = meta.index;
        }
        if self.hs.commit < meta.index {
            self.hs.commit = meta.index;
        }
        if self.hs.term < meta.term {
            self.hs.term = meta.term;
        }
        self.cached = None;
    }

    /// Records `snap` (taken at an applied index) as the snapshot point and
    /// drops the entries it covers.
    pub(crate) fn checkpoint(&mut self, snap: Snapshot) {
        let meta = snap.get_metadata();
        if meta.index <= self.snap.index {
            return;
        }
        let last = self.last();
        self.drop_to(meta.index);
        self.snap = meta.clone();
        self.cs = meta.get_conf_state().clone();
        if meta.index >= last {
            self.entries.clear();
            self.held_bytes = 0;
        }
        if let Some(r) = self.reader.as_mut() {
            r.written = r.written.max(meta.index);
        }
        self.cached = Some(snap);
    }

    /// Moves the snapshot point to `snap` (metadata only: a durable state
    /// machine's own store holds the state) and drops the entries it covers.
    pub(crate) fn trim(&mut self, snap: &Snapshot) {
        let cached = self.cached.take();
        self.checkpoint(snap.clone());
        // A metadata-only record is no snapshot to send: keep the older
        // one only if it still covers the log, else make a new one on
        // demand.
        self.cached = cached.filter(|c| c.get_metadata().index >= self.snap.index);
    }

    /// Offers `snap` to followers that need one, without trimming the log.
    /// The size of the snapshot held to send, in bytes (0: none).
    pub(crate) fn cached_len(&self) -> usize {
        self.cached
            .as_ref()
            .map_or(0, |s| crate::snapfile::size_of(&s.data))
    }

    pub(crate) fn set_cached(&mut self, snap: Snapshot) {
        self.cached = Some(snap);
    }

    /// The data and index of the snapshot held to send, if any.
    pub(crate) fn cached_data(&self) -> Option<(&[u8], u64)> {
        self.cached
            .as_ref()
            .map(|s| (&s.data[..], s.get_metadata().index))
    }

    /// Forgets the snapshot held to send (its file goes).
    pub(crate) fn clear_cached(&mut self) {
        self.cached = None;
    }

    /// A membership change at `index` was applied: snapshots below it are
    /// no longer offered.
    pub(crate) fn set_conf_floor(&mut self, index: u64) {
        self.conf_floor = self.conf_floor.max(index);
    }

    /// Asks again for a snapshot (one couldn't be started now).
    pub(crate) fn want(&self) {
        self.wanted.set(true);
    }

    /// Whether raft-rs asked for a snapshot since the last call.
    pub(crate) fn take_wanted(&self) -> bool {
        self.wanted.replace(false)
    }

    /// Payload bytes of the entries in `(low, high]` this log holds (in
    /// memory or on disk).
    pub(crate) fn bytes_between(&self, low: u64, high: u64) -> u64 {
        let base = self.snap.index;
        let lo = usize::try_from(low.saturating_sub(base)).unwrap_or(usize::MAX);
        let hi = usize::try_from(high.saturating_sub(base)).unwrap_or(usize::MAX);
        let hi = hi.min(self.sizes.len());
        if lo >= hi {
            return 0;
        }
        self.sizes.range(lo..hi).map(|s| u64::from(*s)).sum()
    }

    /// Bytes held in memory, roughly (for the idle-cost figures and the
    /// memory governor's `raft_tail`).
    pub(crate) fn mem_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|e| e.data.len() + 64)
            .sum::<usize>()
            + self.sizes.len() * 4
            + self.terms.len() * 16
            + self.cached.as_ref().map_or(0, |s| s.data.len())
    }

    /// The entries in `[low, high)` (`low` above the snapshot point,
    /// `high` at most `last() + 1`): from the log store below what memory
    /// holds, then from memory.
    fn read(&self, low: u64, high: u64, max_size: Option<u64>) -> raft::Result<Vec<Entry>> {
        let held_from = self.held_from();
        let mut ents = Vec::new();
        if low < held_from {
            let Some(r) = &self.reader else {
                return Err(store_err(StorageError::Unavailable));
            };
            let to = high.min(held_from);
            // Read no more than the size limit needs, at most READ_CALL_BYTES
            // a call: each call reads on a thread of its own, and raft-engine
            // decompresses every block it touches again in each call, so
            // small calls over large blocks multiplied what a replay
            // allocated at a node's start (SE1114).
            let mut from = low;
            let mut budget = max_size.unwrap_or(u64::MAX);
            while from < to {
                let mut end = from;
                let mut bytes = 0u64;
                while end < to && (end == from || (bytes < budget && bytes < READ_CALL_BYTES)) {
                    bytes += self.bytes_between(end - 1, end) + 64;
                    end += 1;
                }
                let got = r.log.entries(r.group, from, end).map_err(|e| {
                    tracing::warn!(group = r.group, from, to = end, error = %e, "raft: reading the log back failed");
                    store_err(StorageError::Unavailable)
                })?;
                if got.len() as u64 != end - from || got.first().is_some_and(|e| e.index != from) {
                    tracing::warn!(
                        group = r.group,
                        from,
                        to = end,
                        got = got.len(),
                        "raft: the log store doesn't hold entries the group counts as written"
                    );
                    return Err(store_err(StorageError::Unavailable));
                }
                READ_BACK[0].fetch_add(got.len() as u64, Ordering::Relaxed);
                READ_BACK[1].fetch_add(
                    got.iter().map(|e| e.data.len() as u64).sum(),
                    Ordering::Relaxed,
                );
                ents.extend(got);
                budget = budget.saturating_sub(bytes);
                from = end;
                if budget == 0 {
                    break;
                }
            }
            if from < to {
                raft::util::limit_size(&mut ents, max_size);
                return Ok(ents);
            }
        }
        if high > held_from {
            let lo = usize::try_from(low.max(held_from) - held_from).unwrap_or(usize::MAX);
            let hi = usize::try_from(high - held_from).unwrap_or(usize::MAX);
            ents.extend(self.entries.range(lo..hi).cloned());
        }
        raft::util::limit_size(&mut ents, max_size);
        Ok(ents)
    }
}

fn store_err(e: StorageError) -> raft::Error {
    raft::Error::Store(e)
}

impl Storage for GroupStorage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState {
            hard_state: self.hs.clone(),
            conf_state: self.cs.clone(),
        })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low <= self.snap.index {
            return Err(store_err(StorageError::Compacted));
        }
        let high = high.min(self.last() + 1);
        if low >= high {
            return Ok(Vec::new());
        }
        // A send that reads back from the log store: within the turn's
        // budget, or put off to the next turn (SE1532).
        let held_from = self.held_from();
        let pace = self
            .reader
            .as_ref()
            .and_then(|r| r.pace.as_ref().map(|p| (r.group, p)));
        if let Some((group, p)) = pace
            && low < held_from
            && context.can_async()
        {
            let turn = p.turn.load(Ordering::Relaxed);
            let (t, used) = self.send_reads.get();
            let used = if t == turn { used } else { 0 };
            if used >= p.per_turn {
                self.put_off.0.borrow_mut().push(context);
                p.deferred
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(group);
                return Err(store_err(StorageError::LogTemporarilyUnavailable));
            }
            let ents = self.read(low, high, max_size.into())?;
            let back: u64 = ents
                .iter()
                .take_while(|e| e.index < held_from)
                .map(|e| e.data.len() as u64 + 64)
                .sum();
            self.send_reads.set((turn, used + back));
            return Ok(ents);
        }
        self.read(low, high, max_size.into())
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        if idx < self.snap.index {
            return Err(store_err(StorageError::Compacted));
        }
        self.term_at(idx)
            .ok_or_else(|| store_err(StorageError::Unavailable))
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.snap.index + 1)
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.last())
    }

    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<Snapshot> {
        if let Some(s) = &self.cached {
            let m = s.get_metadata();
            let cs = m.get_conf_state();
            // A replica refuses a snapshot whose configuration doesn't
            // include it (one taken before it was added).
            let has_to = cs
                .voters
                .iter()
                .chain(&cs.learners)
                .chain(&cs.voters_outgoing)
                .chain(&cs.learners_next)
                .any(|v| *v == to);
            // Nor one taken before the membership the leader applies now:
            // its configuration is an older one, and a replica removed and
            // added back since would take it for its own (a learner then
            // believing it votes) (SE1103).
            if m.index >= request_index
                && m.index >= self.snap.index
                && m.index >= self.conf_floor
                && has_to
            {
                return Ok(s.clone());
            }
        }
        self.wanted.set(true);
        Err(store_err(StorageError::SnapshotTemporarilyUnavailable))
    }
}

#[cfg(test)]
mod tests;
