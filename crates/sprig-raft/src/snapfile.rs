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
//!
//! A transfer that breaks (a connection drops, chunks are lost) resumes
//! from what the follower holds instead of starting over (SE1308):
//!
//! - Before the chunks, the sender offers the file ([`crate::wire`] item
//!   `SnapOffer`: its identity [`SnapId`] and content hash) and the
//!   follower answers with how many bytes of exactly that file it holds
//!   (`SnapHave`; 0 for none, or for another file: then it starts this one
//!   and drops its other unfinished files of the group). The sender starts
//!   there. A follower of an older build drops the offer; after
//!   [`OFFER_WAIT`] the sender sends the whole file as before.
//! - A follower that offered a file keeps its bytes when chunks go missing:
//!   a chunk past what it holds is dropped and answered once with
//!   `SnapHave`, and the sender goes back there.
//! - After the last chunk the sender asks once more (`SnapOffer`, not
//!   `start`) and sends the message only once the follower holds it all.
//! - Nothing of a file is used before it is complete and its bytes hash to
//!   the offered value; the restore then checks its own checksums as
//!   before. Unfinished files go when unused for
//!   [`crate::RaftConfig::snapshot_partial_ttl`], when a newer file of
//!   their group starts, and when the node opens.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};

use raft::prelude::Message;

use crate::wire::{Item, SnapId};
use crate::{GroupId, NodeId};

/// The bytes sent per chunk.
pub(crate) const CHUNK: usize = 1 << 20;

/// A snapshot file is synced after every this many bytes written. Unsynced,
/// a whole unit's file sits in the page cache as dirty data, and on ext4
/// (ordered mode) the next fsync of the Raft log on the same file system
/// writes it out first: every write of the node waits that long (SE830).
pub(crate) const SYNC_EVERY: u64 = 4 << 20;

/// How long a sender waits for the answer to its offer before it sends
/// the whole file (the follower may be of an older build).
pub(crate) const OFFER_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// How long a sender waits, after its last chunk, for the follower to say
/// it holds the whole file, before it sends the message anyway.
pub(crate) const CONFIRM_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Times one transfer may go back to what its follower holds (or start
/// over) before it gives up; the leader sends the snapshot again after its
/// retry window, and that transfer resumes from what the follower holds.
pub(crate) const MAX_RESUMES: u32 = 64;

/// A peer that never answered an offer this many times in a row gets no
/// offers for [`SKIP_OFFERS_FOR`] (a node of an older build: each offer
/// would cost it [`OFFER_WAIT`]).
const MISSES_TO_SKIP: u32 = 3;
const SKIP_OFFERS_FOR: std::time::Duration = std::time::Duration::from_secs(600);

/// A streaming 64-bit hash of a snapshot file's bytes, so a file assembled
/// over several connections is checked against the sender's before it is
/// used. Not cryptographic: it guards against bytes put at the wrong
/// place, not against a hostile peer (peers are authenticated nodes).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Fingerprint {
    h: u64,
    tail: [u8; 8],
    n: usize,
    len: u64,
}

impl Default for Fingerprint {
    fn default() -> Self {
        Self {
            h: 0x243f_6a88_85a3_08d3,
            tail: [0; 8],
            n: 0,
            len: 0,
        }
    }
}

impl Fingerprint {
    const K: u64 = 0x9e37_79b9_7f4a_7c15;

    fn mix(&mut self, w: u64) {
        self.h = (self.h.rotate_left(23) ^ w).wrapping_mul(Self::K);
    }

    pub(crate) fn update(&mut self, mut b: &[u8]) {
        self.len += b.len() as u64;
        if self.n > 0 {
            let take = (8 - self.n).min(b.len());
            self.tail[self.n..self.n + take].copy_from_slice(&b[..take]);
            self.n += take;
            b = &b[take..];
            if self.n < 8 {
                return;
            }
            let w = u64::from_le_bytes(self.tail);
            self.mix(w);
            self.n = 0;
        }
        let mut words = b.chunks_exact(8);
        for c in &mut words {
            self.mix(u64::from_le_bytes(c.try_into().unwrap_or([0; 8])));
        }
        let rest = words.remainder();
        self.tail[..rest.len()].copy_from_slice(rest);
        self.n = rest.len();
    }

    pub(crate) fn finish(&self) -> u64 {
        let mut f = *self;
        let mut last = [0u8; 8];
        last[..f.n].copy_from_slice(&f.tail[..f.n]);
        f.mix(u64::from_le_bytes(last));
        f.mix(f.len);
        let mut h = f.h;
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h
    }
}

/// A file written in order, synced every [`SYNC_EVERY`] bytes, and
/// optionally hashed as it is written.
#[derive(Debug)]
pub(crate) struct SyncedFile {
    file: File,
    unsynced: u64,
    /// Syncs so far.
    syncs: u64,
    fp: Option<Fingerprint>,
}

impl SyncedFile {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file,
            unsynced: 0,
            syncs: 0,
            fp: None,
        }
    }

    /// [`SyncedFile::new`], hashing what is written.
    pub(crate) fn hashed(file: File) -> Self {
        Self {
            fp: Some(Fingerprint::default()),
            ..Self::new(file)
        }
    }

    /// The hash of the bytes written so far (a hashed file).
    pub(crate) fn fingerprint(&self) -> Option<u64> {
        self.fp.as_ref().map(Fingerprint::finish)
    }

    /// The file.
    pub(crate) fn get_ref(&self) -> &File {
        &self.file
    }
}

impl std::io::Write for SyncedFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(buf)?;
        if let Some(fp) = &mut self.fp {
            fp.update(&buf[..n]);
        }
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
    /// Its bytes' [`Fingerprint`].
    pub(crate) hash: u64,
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
    /// A chunk went missing (without `resume`), a write failed, or the
    /// complete file didn't hash to the offered value: the rest is ignored
    /// until the leader starts the transfer again.
    pub(crate) broken: bool,
    /// Its sender offered it ([`Snaps::offer`]): which file it is, and its
    /// bytes' hash. Missing chunks then don't break it: the sender goes
    /// back to what is here.
    pub(crate) resume: Option<(SnapId, u64)>,
    /// What [`Incoming::written`] was when the sender was last told it.
    pub(crate) told: Option<u64>,
    /// When it last took a chunk or an offer (the node's clock).
    pub(crate) touched: Option<std::time::Instant>,
}

impl Incoming {
    pub(crate) fn complete(&self, id: u64, len: u64) -> bool {
        !self.broken && self.id == id && self.total == len && self.written == len
    }

    fn have(&self, group: GroupId, snap: SnapId) -> Item {
        Item::SnapHave {
            group,
            snap,
            offset: self.written,
        }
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

/// One received chunk waiting to be written ([`Snaps::queue_chunk`]), or
/// an offer to answer once the chunks before it are written.
#[derive(Debug)]
pub(crate) struct Chunk {
    pub(crate) from: NodeId,
    pub(crate) group: GroupId,
    pub(crate) id: u64,
    pub(crate) offset: u64,
    pub(crate) total: u64,
    pub(crate) data: Vec<u8>,
    /// An offer (`data` empty): the file, its hash, and whether it starts.
    pub(crate) offer: Option<(SnapId, u64, bool)>,
}

/// A transfer the sender thread (or, with
/// [`crate::RaftConfig::snapshot_files_on_driver`], the driver) is sending:
/// where it is, and what it waits for.
pub(crate) struct Sending {
    pub(crate) t: Transfer,
    pub(crate) file: Option<File>,
    /// The next byte to send.
    pub(crate) off: u64,
    pub(crate) phase: Phase,
    /// The follower answered the offer: it keeps what it gets, and says
    /// where to go back to.
    pub(crate) resumable: bool,
    /// Times it went on from what the follower held.
    pub(crate) resumes: u32,
    /// The follower's incarnation when the transfer began (a restarted
    /// follower holds nothing).
    pub(crate) peer_epoch: u64,
    pub(crate) started: std::time::Instant,
    /// Bytes sent, and bytes the follower held when it went on from them.
    pub(crate) sent: u64,
    pub(crate) saved: u64,
}

/// Where a [`Sending`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Not begun.
    New,
    /// The offer went out at the given time; waiting for its answer.
    Offered(std::time::Instant),
    /// Sending chunks.
    Chunks,
    /// Every chunk went; asked at the given time whether all arrived.
    Confirming(std::time::Instant),
}

/// What a step of a [`Sending`] came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stepped {
    /// Its chunk budget is used up.
    Budget,
    /// It waits for the follower's answer.
    Waiting,
    /// It ended: its message went (true) or it stopped early.
    Done(bool),
}

impl Sending {
    pub(crate) fn new(t: Transfer, peer_epoch: u64, now: std::time::Instant) -> Self {
        Self {
            t,
            file: None,
            off: 0,
            phase: Phase::New,
            resumable: false,
            resumes: 0,
            peer_epoch,
            started: now,
            sent: 0,
            saved: 0,
        }
    }

    /// The file's identity, as offers and answers carry it.
    pub(crate) fn snap(&self, epoch: u64) -> SnapId {
        let md = self.t.msg.get_snapshot().get_metadata();
        SnapId {
            id: self.t.id,
            total: self.t.file.len,
            index: md.index,
            term: md.term,
            epoch,
        }
    }
}

/// Whether a peer answers offers ([`Snaps::wants_offer`]).
#[derive(Debug, Default, Clone, Copy)]
struct PeerOffers {
    answered: bool,
    misses: u32,
    skip_until: Option<std::time::Instant>,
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

/// Followers' answers to offers, by (follower, group, file id), oldest
/// first: the file they hold and how many of its bytes.
pub(crate) type Answers = HashMap<(NodeId, GroupId, u64), VecDeque<(SnapId, u64)>>;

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
    /// Followers' answers to this node's offers, by (follower, group, file
    /// id), oldest first, for the transfer being sent; and their wake-ups.
    pub(crate) answers: Mutex<Answers>,
    pub(crate) answers_cv: Condvar,
    /// Which peers answer offers.
    offers: Mutex<HashMap<NodeId, PeerOffers>>,
    /// With [`crate::RaftConfig::snapshot_files_on_driver`]: the transfer
    /// the driver is sending, and its pace.
    pub(crate) on_driver: Mutex<Option<(Sending, Pace)>>,
    /// Unfinished files dropped after
    /// [`crate::RaftConfig::snapshot_partial_ttl`] unused.
    pub(crate) expired: std::sync::atomic::AtomicU64,
    /// Complete files whose bytes didn't hash to the offered value.
    pub(crate) damaged: std::sync::atomic::AtomicU64,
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

    /// Takes chunk `c` (not an offer) at `now`. Returns the bytes written,
    /// and an answer for its sender when it came past what is here of a
    /// file its sender offered (chunks went missing: the sender goes back).
    pub(crate) fn receive(&self, c: &Chunk, now: std::time::Instant) -> (usize, Option<Item>) {
        let (from, group, id, offset, total) = (c.from, c.group, c.id, c.offset, c.total);
        let data = &c.data[..];
        let mut inc = crate::node::lock(&self.incoming);
        if offset == 0 {
            // A file its sender just offered stays (its sender resumes,
            // or starts it); otherwise a transfer (re)starts: transfers of
            // the group that didn't finish go; complete files stay until
            // restored or replaced.
            let offered = inc.get(&(group, id)).is_some_and(|x| {
                x.resume.is_some()
                    && x.from == from
                    && x.written == 0
                    && x.total == total
                    && !x.broken
            });
            if !offered {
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
                        resume: None,
                        told: None,
                        touched: Some(now),
                    },
                );
            }
        }
        let Some(i) = inc.get_mut(&(group, id)) else {
            return (0, None);
        };
        if let Some((snap, _)) = i.resume {
            // A file its sender offered: a stray chunk of another sender
            // or size is ignored; a chunk past what is here (some went
            // missing) is answered once with what is here, so the sender
            // goes back to it; one before it (sent twice) is ignored.
            if i.from != from || i.total != total || i.broken {
                return (0, None);
            }
            if i.written != offset {
                if offset > i.written && i.told != Some(i.written) {
                    i.told = Some(i.written);
                    return (0, Some(i.have(group, snap)));
                }
                return (0, None);
            }
        } else if i.from != from || i.broken || i.written != offset || i.total != total {
            i.broken = true;
            return (0, None);
        }
        let ok = i.file.as_mut().is_some_and(|f| f.write_all(data).is_ok());
        if !ok {
            i.broken = true;
            return (0, None);
        }
        i.written += data.len() as u64;
        i.touched = Some(now);
        if i.written >= i.total {
            // Complete: its bytes must hash to what its sender offered
            // (a file put together from several connections), then it is
            // closed (the restore opens it again); older complete files
            // of the group go.
            if let Some((snap, want)) = i.resume {
                let got = i.file.as_ref().and_then(SyncedFile::fingerprint);
                if got != Some(want) {
                    i.broken = true;
                    self.damaged
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::warn!(
                        group,
                        id,
                        from,
                        index = snap.index,
                        bytes = i.total,
                        "raft: a snapshot file's bytes don't hash to what its sender offered; it is sent again"
                    );
                }
            }
            drop(i.file.take());
            let gone: Vec<Incoming> = inc
                .extract_if(|&(g, i), _| g == group && i < id)
                .map(|(_, x)| x)
                .collect();
            if !gone.is_empty() {
                retire(gone);
            }
        }
        (data.len(), None)
    }

    /// Answers `from`'s offer of file `snap` of `group` (hash `hash`) at
    /// `now`: how many of its bytes are here. A file here from the same
    /// sender with the same identity and hash, not broken, keeps its bytes
    /// (the sender resumes after them). Otherwise, for an offer that
    /// `start`s, the group's unfinished files go and this one begins
    /// empty; one that doesn't start (the sender asks after its last
    /// chunk) changes nothing.
    pub(crate) fn offer(
        &self,
        from: NodeId,
        group: GroupId,
        (snap, hash, start): (SnapId, u64, bool),
        now: std::time::Instant,
    ) -> Item {
        let mut inc = crate::node::lock(&self.incoming);
        if let Some(i) = inc.get_mut(&(group, snap.id))
            && i.from == from
            && !i.broken
            && i.total == snap.total
            && i.resume == Some((snap, hash))
        {
            // The sender goes on from here: a chunk past it from now on
            // means chunks went missing again.
            i.told = None;
            i.touched = Some(now);
            return i.have(group, snap);
        }
        let none = Item::SnapHave {
            group,
            snap,
            offset: 0,
        };
        if !start {
            return none;
        }
        let gone: Vec<Incoming> = inc
            .extract_if(|&(g, i), x| g == group && (i == snap.id || x.written < x.total))
            .map(|(_, x)| x)
            .collect();
        if !gone.is_empty() {
            retire(gone);
        }
        let path = self.in_path(group, from, snap.id);
        let file = File::create(&path).ok().map(SyncedFile::hashed);
        let broken = file.is_none();
        inc.insert(
            (group, snap.id),
            Incoming {
                id: snap.id,
                from,
                total: snap.total,
                written: 0,
                file,
                path,
                broken,
                resume: Some((snap, hash)),
                told: None,
                touched: Some(now),
            },
        );
        none
    }

    /// Drops files not complete that took nothing for `ttl` before `now`
    /// (a transfer its leader gave up on: the group's next snapshot is
    /// another file, or its copy caught up from the log). Returns how many.
    pub(crate) fn expire(&self, now: std::time::Instant, ttl: std::time::Duration) -> usize {
        let gone: Vec<Incoming> = crate::node::lock(&self.incoming)
            .extract_if(|_, x| {
                x.written < x.total
                    && x.touched
                        .is_some_and(|t| now.saturating_duration_since(t) >= ttl)
            })
            .map(|(_, x)| x)
            .collect();
        let n = gone.len();
        if n > 0 {
            self.expired
                .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
            for x in &gone {
                tracing::info!(
                    id = x.id,
                    from = x.from,
                    bytes = x.written,
                    total = x.total,
                    "raft: an unfinished snapshot file unused for long was dropped"
                );
            }
            retire(gone);
        }
        n
    }

    /// Keeps follower `from`'s answer about file `snap` of `group` for the
    /// transfer being sent to it (dropped when none is).
    pub(crate) fn answer(&self, from: NodeId, group: GroupId, snap: SnapId, offset: u64) {
        if !crate::node::lock(&self.queue).1.contains(&(from, group)) {
            return;
        }
        {
            let mut a = crate::node::lock(&self.answers);
            let q = a.entry((from, group, snap.id)).or_default();
            if q.len() >= 16 {
                q.pop_front();
            }
            q.push_back((snap, offset));
        }
        self.answers_cv.notify_all();
    }

    /// The answers kept for the transfer of file `id` of `group` to `to`,
    /// oldest first.
    pub(crate) fn take_answers(
        &self,
        to: NodeId,
        group: GroupId,
        id: u64,
    ) -> VecDeque<(SnapId, u64)> {
        crate::node::lock(&self.answers)
            .remove(&(to, group, id))
            .unwrap_or_default()
    }

    /// Whether to offer a file to `to` at `now`: not to a peer that never
    /// answered one and missed [`MISSES_TO_SKIP`] in a row lately.
    pub(crate) fn wants_offer(&self, to: NodeId, now: std::time::Instant) -> bool {
        let mut o = crate::node::lock(&self.offers);
        let p = o.entry(to).or_default();
        match p.skip_until {
            Some(t) if now < t => false,
            Some(_) => {
                p.skip_until = None;
                p.misses = 0;
                true
            }
            None => true,
        }
    }

    /// Notes whether `to` answered an offer in time.
    pub(crate) fn offer_answered(&self, to: NodeId, answered: bool, now: std::time::Instant) {
        let mut o = crate::node::lock(&self.offers);
        let p = o.entry(to).or_default();
        if answered {
            p.answered = true;
            p.misses = 0;
            return;
        }
        p.misses += 1;
        if !p.answered && p.misses >= MISSES_TO_SKIP {
            p.skip_until = Some(now + SKIP_OFFERS_FOR);
            tracing::info!(
                peer = to,
                "raft: a peer doesn't answer snapshot offers (an older build?): it gets whole transfers for a while"
            );
        }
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
    /// and answers queued offers ([`Snaps::offer`]) once the chunks before
    /// them are written, until [`Snaps::close_receiving`]. `now` reads the
    /// node's clock; `reply` sends an answer to a peer.
    pub(crate) fn receive_loop(
        &self,
        now: &dyn Fn() -> std::time::Instant,
        reply: &dyn Fn(NodeId, Item),
    ) {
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
            let answer = match c.offer {
                Some(o) => Some(self.offer(c.from, c.group, o, now())),
                None => self.receive(&c, now()).1,
            };
            if let Some(a) = answer {
                reply(c.from, a);
            }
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

    /// Whether snapshot `id` (`len` bytes) of `group` is here in full,
    /// sent by `from` when given (two nodes may each have a file `id`).
    pub(crate) fn has(&self, group: GroupId, id: u64, len: u64, from: Option<NodeId>) -> bool {
        crate::node::lock(&self.incoming)
            .get(&(group, id))
            .is_some_and(|i| i.complete(id, len) && from.is_none_or(|f| f == i.from))
    }

    /// The file of complete snapshot `id` of `group` (sent by `from` when
    /// given), taken out of the incoming list (deleted when the returned
    /// value drops).
    pub(crate) fn take(
        &self,
        group: GroupId,
        id: u64,
        len: u64,
        from: Option<NodeId>,
    ) -> Option<Incoming> {
        let mut inc = crate::node::lock(&self.incoming);
        if inc
            .get(&(group, id))
            .is_some_and(|i| i.complete(id, len) && from.is_none_or(|f| f == i.from))
        {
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
        crate::node::lock(&self.answers).retain(|(_, g, _), _| *g != group);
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

    #[test]
    fn a_fingerprint_does_not_depend_on_how_the_bytes_are_cut() {
        let data: Vec<u8> = (0..10_000u32)
            .map(|i| (i * 7 + i / 13).to_le_bytes()[0])
            .collect();
        let mut whole = Fingerprint::default();
        whole.update(&data);
        for cut in [1usize, 3, 7, 8, 9, 64, 1000, 4097] {
            let mut f = Fingerprint::default();
            for c in data.chunks(cut) {
                f.update(c);
            }
            assert_eq!(f.finish(), whole.finish(), "cut {cut}");
        }
        // A byte changed, moved or added changes it.
        let mut other = data.clone();
        other[5000] ^= 1;
        let mut f = Fingerprint::default();
        f.update(&other);
        assert_ne!(f.finish(), whole.finish());
        let mut f = Fingerprint::default();
        f.update(&data[1..]);
        f.update(&data[..1]);
        assert_ne!(f.finish(), whole.finish());
        let mut f = Fingerprint::default();
        f.update(&data);
        f.update(&[0]);
        assert_ne!(f.finish(), whole.finish());
    }

    fn snaps(name: &str) -> Snaps {
        Snaps::open(
            std::env::temp_dir().join(format!("sprig-snapfile-{name}-{}", std::process::id())),
        )
    }

    fn chunk(from: NodeId, id: u64, offset: u64, total: u64, data: &[u8]) -> Chunk {
        Chunk {
            from,
            group: 7,
            id,
            offset,
            total,
            data: data.to_vec(),
            offer: None,
        }
    }

    fn have(it: &Item) -> u64 {
        match it {
            Item::SnapHave { offset, .. } => *offset,
            other => panic!("{other:?}"),
        }
    }

    /// A file its sender offered keeps its bytes when chunks go missing:
    /// the first chunk past them is answered once with where it stands,
    /// the sender's offer again gets the same, and the file is complete
    /// (and usable) only once every byte arrived and they hash to the
    /// offered value (SE1308).
    #[test]
    fn an_offered_file_resumes_after_lost_chunks() {
        let store = snaps("resume");
        let now = std::time::Instant::now();
        let data: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        let mut fp = Fingerprint::default();
        fp.update(&data);
        let snap = SnapId {
            id: 3,
            total: 1000,
            index: 40,
            term: 2,
            epoch: 99,
        };
        let offer = (snap, fp.finish(), true);
        assert_eq!(have(&store.offer(1, 7, offer, now)), 0);
        // 0..300 arrive; 300..600 are lost; 600.. arrive.
        for at in [0usize, 100, 200] {
            let (wrote, answer) =
                store.receive(&chunk(1, 3, at as u64, 1000, &data[at..at + 100]), now);
            assert_eq!((wrote, answer.is_none()), (100, true));
        }
        let (wrote, answer) = store.receive(&chunk(1, 3, 600, 1000, &data[600..700]), now);
        assert_eq!(wrote, 0);
        assert_eq!(have(&answer.expect("told where it stands")), 300);
        // Told once per gap.
        let (wrote, answer) = store.receive(&chunk(1, 3, 700, 1000, &data[700..800]), now);
        assert_eq!((wrote, answer.is_none()), (0, true));
        assert!(!store.has(7, 3, 1000, Some(1)));
        // A chunk of another sender doesn't touch it.
        assert_eq!(
            store
                .receive(&chunk(2, 3, 300, 1000, &data[300..400]), now)
                .0,
            0
        );
        // The sender asks (or offers again): 300.
        assert_eq!(
            have(&store.offer(1, 7, (snap, fp.finish(), false), now)),
            300
        );
        assert_eq!(have(&store.offer(1, 7, offer, now)), 300);
        for at in (300..1000).step_by(100) {
            assert_eq!(
                store
                    .receive(&chunk(1, 3, at as u64, 1000, &data[at..at + 100]), now)
                    .0,
                100
            );
        }
        assert!(store.has(7, 3, 1000, Some(1)));
        assert!(!store.has(7, 3, 1000, Some(2)), "another sender's file 3");
        assert_eq!(
            have(&store.offer(1, 7, (snap, fp.finish(), false), now)),
            1000
        );
        let file = store.take(7, 3, 1000, Some(1)).expect("complete");
        assert_eq!(std::fs::read(&file.path).unwrap(), data);
    }

    /// Bytes that don't hash to the offered value make the file unusable
    /// and counted; the next offer starts it again from nothing.
    #[test]
    fn a_file_that_does_not_hash_to_the_offer_is_not_used() {
        let s = snaps("damaged");
        let now = std::time::Instant::now();
        let snap = SnapId {
            id: 4,
            total: 10,
            index: 9,
            term: 1,
            epoch: 5,
        };
        let o = (snap, 12345, true);
        assert_eq!(have(&s.offer(1, 7, o, now)), 0);
        assert_eq!(s.receive(&chunk(1, 4, 0, 10, &[1; 10]), now).0, 10);
        assert!(!s.has(7, 4, 10, None));
        assert_eq!(s.damaged.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(have(&s.offer(1, 7, o, now)), 0);
    }

    /// Another file of the group (a newer snapshot, another leader, or the
    /// same sender restarted: another epoch) starts from nothing, and the
    /// unfinished file before it goes; a complete one stays.
    #[test]
    fn another_file_starts_over_and_drops_the_unfinished_one() {
        let s = snaps("other");
        let now = std::time::Instant::now();
        let snap = SnapId {
            id: 1,
            total: 100,
            index: 9,
            term: 1,
            epoch: 5,
        };
        assert_eq!(have(&s.offer(1, 7, (snap, 1, true), now)), 0);
        assert_eq!(s.receive(&chunk(1, 1, 0, 100, &[0; 50]), now).0, 50);
        let restarted = SnapId { epoch: 6, ..snap };
        assert_eq!(have(&s.offer(1, 7, (restarted, 1, true), now)), 0);
        assert_eq!(crate::node::lock(&s.incoming).len(), 1);
        let newer = SnapId {
            id: 2,
            index: 20,
            ..snap
        };
        assert_eq!(have(&s.offer(2, 7, (newer, 1, true), now)), 0);
        let inc = crate::node::lock(&s.incoming);
        assert_eq!(inc.len(), 1);
        assert!(inc.contains_key(&(7, 2)));
    }

    /// Unfinished files unused for the time to live go; complete ones and
    /// recent ones stay.
    #[test]
    fn unfinished_files_unused_for_long_expire() {
        let s = snaps("expire");
        let t0 = std::time::Instant::now();
        let ttl = std::time::Duration::from_secs(600);
        let a = SnapId {
            id: 1,
            total: 100,
            index: 9,
            term: 1,
            epoch: 5,
        };
        let mut b = a;
        b.id = 2;
        let _ = s.offer(1, 7, (a, 1, true), t0);
        let _ = s.offer(1, 8, (b, 1, true), t0);
        // Complete (its hash doesn't matter for this test: a plain file).
        let _ = s.receive(
            &Chunk {
                group: 9,
                ..chunk(1, 3, 0, 1, &[0])
            },
            t0,
        );
        let later = t0 + ttl;
        let _ = s.offer(1, 8, (b, 1, false), later);
        assert_eq!(s.expire(later, ttl), 1);
        let inc = crate::node::lock(&s.incoming);
        assert!(!inc.contains_key(&(7, 1)));
        assert!(inc.contains_key(&(8, 2)));
        assert!(inc.contains_key(&(9, 3)));
    }

    /// A transfer from a sender that didn't offer (an older build) works as
    /// before: a missing chunk breaks the file until it starts again.
    #[test]
    fn a_file_not_offered_breaks_on_a_missing_chunk() {
        let s = snaps("plain");
        let now = std::time::Instant::now();
        assert_eq!(s.receive(&chunk(1, 5, 0, 300, &[1; 100]), now).0, 100);
        let (n, a) = s.receive(&chunk(1, 5, 200, 300, &[1; 100]), now);
        assert_eq!((n, a.is_none()), (0, true));
        assert_eq!(s.receive(&chunk(1, 5, 100, 300, &[1; 100]), now).0, 0);
        assert!(!s.has(7, 5, 300, None));
        for at in [0u64, 100, 200] {
            assert_eq!(s.receive(&chunk(1, 5, at, 300, &[1; 100]), now).0, 100);
        }
        assert!(s.has(7, 5, 300, None));
    }
}
