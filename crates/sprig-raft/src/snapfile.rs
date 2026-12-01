//! Snapshots that travel as files: built off the driver thread by a
//! [`crate::SnapshotExporter`], sent in chunks ahead of their `MsgSnapshot`,
//! paced per node, written to a file by the follower and restored from it.
//!
//! The snapshot raft-rs sees carries only a token (the file's id and
//! length) in its data; the bytes go beside it:
//!
//! 1. The leader's builder thread fixes the state's point under the group's
//!    lock (the group's applied index, term and membership), writes the
//!    state to `out-<group>-<id>.snap`, and offers the token snapshot to
//!    raft-rs as the group's cached snapshot.
//! 2. When raft-rs sends it, the driver hands the `MsgSnapshot` to the
//!    node's sender thread instead: it sends the file in 1 MiB chunks
//!    ([`crate::wire`] item `SnapChunk`), at most
//!    [`crate::RaftConfig::snapshot_bytes_per_second`] over all transfers,
//!    then the message itself on the same connection.
//! 3. The follower writes the chunks to `in-<group>-<id>.part`, on a
//!    thread of its own ([`Snaps::receive_loop`]): the driver only queues
//!    them, so a large transfer's writes and syncs don't hold up its turns
//!    (SE1136). A `MsgSnapshot` waits for its file's queued chunks first; one
//!    whose file isn't complete then is dropped (the leader sends again
//!    after its retry window); otherwise raft-rs takes it, and the state is
//!    restored from the file (durably) before the snapshot's record is
//!    written, then the file is deleted.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};

use raft::prelude::Message;

use crate::{GroupId, NodeId};

/// The bytes sent per chunk.
pub(crate) const CHUNK: usize = 1 << 20;

/// A snapshot file is synced after every this many bytes written. Unsynced,
/// a whole unit's file sits in the page cache as dirty data, and on ext4
/// (ordered mode) the next fsync of the Raft log on the same file system
/// writes it out first: every write of the node waits that long (SE830).
pub(crate) const SYNC_EVERY: u64 = 4 << 20;

/// A file written in order, synced every [`SYNC_EVERY`] bytes.
#[derive(Debug)]
pub(crate) struct SyncedFile {
    file: File,
    unsynced: u64,
    /// Syncs so far.
    syncs: u64,
}

impl SyncedFile {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file,
            unsynced: 0,
            syncs: 0,
        }
    }

    /// The file.
    pub(crate) fn get_ref(&self) -> &File {
        &self.file
    }
}

impl std::io::Write for SyncedFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(buf)?;
        self.unsynced += n as u64;
        if self.unsynced >= SYNC_EVERY {
            self.file.sync_data()?;
            self.unsynced = 0;
            self.syncs += 1;
        }
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

const MAGIC: &[u8; 8] = b"SPRGSNAP";

/// The data of a snapshot whose bytes are file `id`, `len` bytes long.
pub(crate) fn token(id: u64, len: u64) -> Vec<u8> {
    let mut b = Vec::with_capacity(24);
    b.extend_from_slice(MAGIC);
    b.extend_from_slice(&id.to_le_bytes());
    b.extend_from_slice(&len.to_le_bytes());
    b
}

/// The file id and length a snapshot's data names, if it is a token.
pub(crate) fn parse_token(data: &[u8]) -> Option<(u64, u64)> {
    if data.len() != 24 || &data[..8] != MAGIC {
        return None;
    }
    let id = u64::from_le_bytes(data[8..16].try_into().ok()?);
    let len = u64::from_le_bytes(data[16..24].try_into().ok()?);
    Some((id, len))
}

/// How many bytes a snapshot with `data` carries (its file's, for a token).
pub(crate) fn size_of(data: &[u8]) -> usize {
    parse_token(data).map_or(data.len(), |(_, n)| {
        usize::try_from(n).unwrap_or(usize::MAX)
    })
}

/// A built snapshot's file; deleted when the last transfer reading it ends
/// and the group no longer offers it.
#[derive(Debug)]
pub(crate) struct SnapFile {
    pub(crate) path: PathBuf,
    pub(crate) len: u64,
}

impl Drop for SnapFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// A snapshot being received for one group.
#[derive(Debug)]
pub(crate) struct Incoming {
    pub(crate) id: u64,
    pub(crate) from: NodeId,
    pub(crate) total: u64,
    pub(crate) written: u64,
    pub(crate) file: Option<SyncedFile>,
    pub(crate) path: PathBuf,
    /// A chunk went missing or a write failed: the rest is ignored until
    /// the leader starts the transfer again.
    pub(crate) broken: bool,
}

impl Incoming {
    pub(crate) fn complete(&self, id: u64, len: u64) -> bool {
        !self.broken && self.id == id && self.total == len && self.written == len
    }
}

impl Drop for Incoming {
    fn drop(&mut self) {
        drop(self.file.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

/// One snapshot to send: the file's chunks, then `msg`.
pub(crate) struct Transfer {
    pub(crate) to: NodeId,
    pub(crate) group: GroupId,
    pub(crate) id: u64,
    /// The group's applied index when the message was made (the frame item
    /// carries it).
    pub(crate) applied: u64,
    pub(crate) msg: Message,
    pub(crate) file: Arc<SnapFile>,
}

/// Transfers waiting, and the (follower, group) pairs queued or being sent.
pub(crate) type Queue = (VecDeque<Transfer>, HashSet<(NodeId, GroupId)>);

/// One received chunk waiting to be written ([`Snaps::queue_chunk`]).
#[derive(Debug)]
pub(crate) struct Chunk {
    pub(crate) from: NodeId,
    pub(crate) group: GroupId,
    pub(crate) id: u64,
    pub(crate) offset: u64,
    pub(crate) total: u64,
    pub(crate) data: Vec<u8>,
}

/// Received chunks waiting for the receive thread, in arrival order.
#[derive(Debug, Default)]
pub(crate) struct Chunks {
    items: VecDeque<Chunk>,
    /// Their bytes.
    bytes: usize,
    /// The snapshot (group, id) whose chunk is being written now.
    writing: Option<(GroupId, u64)>,
    closed: bool,
}

/// Chunk bytes queued for the receive thread past which a transport holds
/// back the frames of its connection ([`Snaps::backlogged`]): a disk slower
/// than the transfer slows the sender, not the driver.
const QUEUED_MAX: usize = 16 << 20;

/// Queued chunk bytes past which the driver itself waits for room: only a
/// transport that doesn't hold back (the in-memory one of tests) gets here.
const QUEUED_HARD_MAX: usize = 4 * QUEUED_MAX;

/// A node's snapshot files and transfers.
#[derive(Default)]
pub(crate) struct Snaps {
    pub(crate) dir: PathBuf,
    /// Built here, by group: the file its cached snapshot names.
    pub(crate) outgoing: Mutex<HashMap<GroupId, (u64, Arc<SnapFile>)>>,
    /// Groups with a build running.
    pub(crate) building: Mutex<HashSet<GroupId>>,
    /// Being received (or received and not restored yet), by group and
    /// snapshot id: a complete file stays until it is restored or a newer
    /// one of its group is complete, whatever transfer starts meanwhile.
    pub(crate) incoming: Mutex<HashMap<(GroupId, u64), Incoming>>,
    /// Transfers waiting for the sender thread, and the (follower, group)
    /// pairs queued or being sent (the leader doesn't count those as lost).
    pub(crate) queue: Mutex<Queue>,
    pub(crate) cv: Condvar,
    /// The sender thread runs.
    pub(crate) sender: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Received chunks for the receive thread, and its wake-ups (both
    /// ways: chunks queued, chunks written).
    pub(crate) chunks: Mutex<Chunks>,
    pub(crate) chunks_cv: Condvar,
    /// The receive thread runs.
    pub(crate) receiver: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Snaps {
    /// Snapshot files in `dir` (created; files a previous run left are
    /// deleted).
    pub(crate) fn open(dir: PathBuf) -> Self {
        let _ = std::fs::create_dir_all(&dir);
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for e in rd.flatten() {
                let n = e.file_name();
                let n = n.to_string_lossy();
                if n.starts_with("out-") || n.starts_with("in-") {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        Self {
            dir,
            ..Self::default()
        }
    }

    pub(crate) fn out_path(&self, group: GroupId, id: u64) -> PathBuf {
        self.dir.join(format!("out-{group}-{id}.snap"))
    }

    pub(crate) fn in_path(&self, group: GroupId, from: NodeId, id: u64) -> PathBuf {
        self.dir.join(format!("in-{group}-{from}-{id}.part"))
    }

    /// Takes chunk `data` of snapshot `id` of `group` from `from`.
    /// Returns the bytes written.
    pub(crate) fn receive(
        &self,
        from: NodeId,
        group: GroupId,
        id: u64,
        offset: u64,
        total: u64,
        data: &[u8],
    ) -> usize {
        let mut inc = crate::node::lock(&self.incoming);
        if offset == 0 {
            // A transfer (re)starts: transfers of the group that didn't
            // finish go; complete files stay until restored or replaced.
            let gone: Vec<Incoming> = inc
                .extract_if(|&(g, i), x| g == group && (i == id || x.written < x.total))
                .map(|(_, x)| x)
                .collect();
            if !gone.is_empty() {
                retire(gone);
            }
            let path = self.in_path(group, from, id);
            let file = File::create(&path).ok().map(SyncedFile::new);
            let broken = file.is_none();
            inc.insert(
                (group, id),
                Incoming {
                    id,
                    from,
                    total,
                    written: 0,
                    file,
                    path,
                    broken,
                },
            );
        }
        let Some(i) = inc.get_mut(&(group, id)) else {
            return 0;
        };
        if i.from != from || i.broken || i.written != offset || i.total != total {
            i.broken = true;
            return 0;
        }
        let ok = i.file.as_mut().is_some_and(|f| f.write_all(data).is_ok());
        if !ok {
            i.broken = true;
            return 0;
        }
        i.written += data.len() as u64;
        if i.written >= i.total {
            // Complete: close it (the restore opens it again); older
            // complete files of the group go.
            drop(i.file.take());
            let gone: Vec<Incoming> = inc
                .extract_if(|&(g, i), _| g == group && i < id)
                .map(|(_, x)| x)
                .collect();
            if !gone.is_empty() {
                retire(gone);
            }
        }
        data.len()
    }

    /// Whether [`QUEUED_MAX`] chunk bytes wait for the receive thread.
    pub(crate) fn backlogged(&self) -> bool {
        let q = crate::node::lock(&self.chunks);
        q.bytes >= QUEUED_MAX && !q.closed
    }

    /// Queues a received chunk for the receive thread (in order), waiting
    /// while [`QUEUED_HARD_MAX`] bytes are queued already. Returns its bytes.
    pub(crate) fn queue_chunk(&self, c: Chunk) -> usize {
        let n = c.data.len();
        let mut q = crate::node::lock(&self.chunks);
        while q.bytes >= QUEUED_HARD_MAX && !q.closed {
            q = self
                .chunks_cv
                .wait_timeout(q, std::time::Duration::from_millis(50))
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        if q.closed {
            return 0;
        }
        q.bytes += n;
        q.items.push_back(c);
        drop(q);
        self.chunks_cv.notify_all();
        n
    }

    /// Waits (up to `limit`) until no chunk of snapshot `id` of `group` is
    /// queued or being written. Whether none is.
    pub(crate) fn wait_written(&self, group: GroupId, id: u64, limit: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + limit;
        let mut q = crate::node::lock(&self.chunks);
        loop {
            let pending = q.writing == Some((group, id))
                || q.items.iter().any(|c| c.group == group && c.id == id);
            if !pending {
                return true;
            }
            let now = std::time::Instant::now();
            if now >= deadline || q.closed {
                return false;
            }
            q = self
                .chunks_cv
                .wait_timeout(q, deadline - now)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
    }

    /// The receive thread: writes queued chunks in order ([`Snaps::receive`])
    /// until [`Snaps::close_receiving`].
    pub(crate) fn receive_loop(&self) {
        loop {
            let c = {
                let mut q = crate::node::lock(&self.chunks);
                loop {
                    if q.closed {
                        return;
                    }
                    if let Some(c) = q.items.pop_front() {
                        q.writing = Some((c.group, c.id));
                        break c;
                    }
                    q = self
                        .chunks_cv
                        .wait_timeout(q, std::time::Duration::from_millis(200))
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .0;
                }
            };
            self.receive(c.from, c.group, c.id, c.offset, c.total, &c.data);
            let mut q = crate::node::lock(&self.chunks);
            q.writing = None;
            q.bytes = q.bytes.saturating_sub(c.data.len());
            drop(q);
            self.chunks_cv.notify_all();
        }
    }

    /// Stops the receive thread (the node closes): queued chunks go.
    pub(crate) fn close_receiving(&self) {
        let mut q = crate::node::lock(&self.chunks);
        q.closed = true;
        q.items.clear();
        q.bytes = 0;
        drop(q);
        self.chunks_cv.notify_all();
    }

    /// Whether snapshot `id` (`len` bytes) of `group` is here in full.
    pub(crate) fn has(&self, group: GroupId, id: u64, len: u64) -> bool {
        crate::node::lock(&self.incoming)
            .get(&(group, id))
            .is_some_and(|i| i.complete(id, len))
    }

    /// The file of complete snapshot `id` of `group`, taken out of the
    /// incoming list (deleted when the returned value drops).
    pub(crate) fn take(&self, group: GroupId, id: u64, len: u64) -> Option<Incoming> {
        let mut inc = crate::node::lock(&self.incoming);
        if inc.get(&(group, id)).is_some_and(|i| i.complete(id, len)) {
            inc.remove(&(group, id))
        } else {
            None
        }
    }

    /// Forgets everything of `group` (its replica left this node).
    pub(crate) fn forget(&self, group: GroupId) {
        {
            let mut q = crate::node::lock(&self.chunks);
            let before = q.items.len();
            let mut gone = 0;
            q.items.retain(|c| {
                let keep = c.group != group;
                if !keep {
                    gone += c.data.len();
                }
                keep
            });
            q.bytes = q.bytes.saturating_sub(gone);
            if q.items.len() != before {
                self.chunks_cv.notify_all();
            }
        }
        crate::node::lock(&self.incoming).retain(|(g, _), _| *g != group);
        crate::node::lock(&self.outgoing).remove(&group);
    }

    /// Whether a transfer of `group` to `to` is queued or being sent.
    pub(crate) fn sending(&self, to: NodeId, group: GroupId) -> bool {
        crate::node::lock(&self.queue).1.contains(&(to, group))
    }
}

/// Paces the sender: at most `rate` bytes a second over the transfers.
#[derive(Debug)]
pub(crate) struct Pace {
    start: std::time::Instant,
    sent: u64,
    rate: u64,
}

impl Pace {
    pub(crate) fn new() -> Self {
        Self {
            start: std::time::Instant::now(),
            sent: 0,
            rate: 0,
        }
    }

    /// Waits until `n` more bytes may go at `rate` bytes a second (0: no
    /// limit); a change of rate starts a new window.
    pub(crate) fn wait(&mut self, n: usize, rate: u64) {
        if rate != self.rate || self.start.elapsed() > std::time::Duration::from_secs(10) {
            // A new window: idle time isn't saved up for a burst.
            self.start = std::time::Instant::now();
            self.sent = 0;
            self.rate = rate;
        }
        self.sent += n as u64;
        if rate == 0 {
            return;
        }
        #[allow(clippy::cast_precision_loss)]
        let due = std::time::Duration::from_secs_f64(self.sent as f64 / rate as f64);
        let elapsed = self.start.elapsed();
        if due > elapsed {
            std::thread::sleep(due.saturating_sub(elapsed));
        }
    }
}

/// Removes `path`, ignoring a missing file.
/// Removes snapshot files that are no longer wanted, off the caller's
/// thread ([`drop_later`]). Each is first renamed to a name of its own
/// (cheap): a transfer that starts again reuses the old file's path, and a
/// late removal under that path would take the new file with it.
pub(crate) fn retire(mut files: Vec<Incoming>) {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    for f in &mut files {
        drop(f.file.take());
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let gone = f.path.with_extension(format!("gone{n}"));
        if std::fs::rename(&f.path, &gone).is_ok() {
            f.path = gone;
        }
    }
    drop_later(files);
}

pub(crate) fn drop_later<T: Send + 'static>(x: T) {
    // If the thread can't start, the closure (and `x` with it) is dropped
    // right here instead.
    let _detached = std::thread::Builder::new()
        .name("sprig-raft-unlink".into())
        .spawn(move || drop(x));
}

pub(crate) fn remove(path: &Path) {
    let _ = std::fs::remove_file(path);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_file_is_synced_as_it_grows() {
        let path = std::env::temp_dir().join(format!("sprig-synced-{}", std::process::id()));
        let mut f = SyncedFile::new(File::create(&path).unwrap());
        let chunk = vec![7u8; CHUNK];
        for _ in 0..9 {
            f.write_all(&chunk).unwrap();
        }
        // 9 MiB: synced at 4 and 8 MiB, the rest left to the caller.
        assert_eq!(f.syncs, 2);
        assert_eq!(f.get_ref().metadata().unwrap().len(), 9 * CHUNK as u64);
        drop(f);
        remove(&path);
    }
}
