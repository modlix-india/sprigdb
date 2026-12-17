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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use raft::prelude::Message;
use sprig_engine::crypt::{FileCipher, Keyring};

use crate::wire::{HaveKind, Item, SnapId};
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

/// A sender whose window is full and whose follower confirmed nothing for
/// this long asks it where it stands (SE1528).
pub(crate) const PROBE_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// Asks in a row without the follower confirming anything after which the
/// transfer stops (its leader sends it again after its retry window).
pub(crate) const MAX_PROBES: u32 = 60;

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
/// optionally hashed as it is written. A sealed one (SE2027) encrypts what
/// it writes after its header; hashes and lengths count the plaintext.
#[derive(Debug)]
pub(crate) struct SyncedFile {
    file: File,
    /// The file's cipher, when sealed ([`Snaps::create_file`]).
    cipher: Option<Arc<FileCipher>>,
    /// Plaintext bytes written.
    pos: u64,
    unsynced: u64,
    /// Syncs so far.
    syncs: u64,
    fp: Option<Fingerprint>,
    /// Synced by itself after this many bytes ([`SYNC_EVERY`]; `u64::MAX`:
    /// only by [`SyncedFile::sync_now`], for a writer that paces it).
    every: u64,
}

impl SyncedFile {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file,
            cipher: None,
            pos: 0,
            unsynced: 0,
            syncs: 0,
            fp: None,
            every: SYNC_EVERY,
        }
    }

    /// Encrypts what it writes with `cipher`, whose header is already at
    /// the file's start ([`Snaps::create_file`]).
    pub(crate) fn sealed(mut self, cipher: Option<Arc<FileCipher>>) -> Self {
        self.cipher = cipher;
        self
    }

    /// The plaintext bytes in the file.
    pub(crate) fn plain_len(&self) -> std::io::Result<u64> {
        if self.cipher.is_some() {
            Ok(self.pos)
        } else {
            Ok(self.file.metadata()?.len())
        }
    }

    /// Syncs only when told ([`SyncedFile::sync_now`]).
    pub(crate) fn synced_by_caller(mut self) -> Self {
        self.every = u64::MAX;
        self
    }

    /// Syncs what was written since the last sync.
    pub(crate) fn sync_now(&mut self) -> std::io::Result<()> {
        if self.unsynced > 0 {
            self.file.sync_data()?;
            self.unsynced = 0;
            self.syncs += 1;
        }
        Ok(())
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
    #[cfg(test)]
    pub(crate) fn get_ref(&self) -> &File {
        &self.file
    }
}

impl std::io::Write for SyncedFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = match &self.cipher {
            None => self.file.write(buf)?,
            Some(c) => {
                use std::os::unix::fs::FileExt as _;
                let mut b = buf.to_vec();
                c.apply(self.pos, &mut b);
                self.file
                    .write_all_at(&b, self.pos + sprig_engine::crypt::HEADER_LEN)?;
                buf.len()
            }
        };
        self.pos += n as u64;
        if let Some(fp) = &mut self.fp {
            fp.update(&buf[..n]);
        }
        self.unsynced += n as u64;
        if self.unsynced >= self.every {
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

/// The node's Raft log syncs as a snapshot build sees them (SE1522; the
/// signal now lives in `sprig_common::diskpace`, shared with the backup
/// archive, SE1530).
pub(crate) use sprig_common::diskpace::LogSyncs;

/// Bytes a snapshot build writes between its syncs: its I/O in flight ahead
/// of a log sync is at most this (about 9 ms on a 120 MB/s volume).
pub(crate) const BUILD_SYNC_STEP: u64 = sprig_common::diskpace::STEP;

/// A snapshot build's file (SE1522). The build shares its node's disk with
/// the Raft log and the store, and must not take the disk from them: a
/// 3.26 GB build wrote at the OCI volume's whole 116 MB/s and the leader's
/// log syncs waited up to 635 ms behind it (writers saw a 914 ms gap).
///
/// - It syncs every [`BUILD_SYNC_STEP`], so its I/O in flight ahead of a log
///   sync is bounded, and lets a log sync running when a step is ready end
///   first (up to 20 ms).
/// - With a rate cap (the node's snapshot send rate) it paces itself on the
///   log syncs' delay ([`sprig_common::diskpace::Pacer`]).
/// - It counts what it wrote, for the log pin while it builds (SE1520).
pub(crate) struct BuildWriter {
    file: SyncedFile,
    written: Arc<AtomicU64>,
    unsynced: u64,
    /// Its pace, and what it waited and slowed for.
    pub(crate) pacer: sprig_common::diskpace::Pacer,
}

impl BuildWriter {
    /// A build writing `file` (hashed; synced only by this writer) on a node
    /// whose log syncs are `syncs`, at most `cap` bytes a second (0: no
    /// cap), counting its bytes in `written` (reset here).
    pub(crate) fn new(
        file: SyncedFile,
        syncs: Arc<LogSyncs>,
        written: Arc<AtomicU64>,
        cap: u64,
    ) -> Self {
        written.store(0, Ordering::Relaxed);
        Self {
            file: file.synced_by_caller(),
            written,
            unsynced: 0,
            pacer: sprig_common::diskpace::Pacer::new(syncs, cap),
        }
    }

    /// The file.
    pub(crate) fn get_ref(&self) -> &SyncedFile {
        &self.file
    }

    /// The rate it writes at now (0: unpaced).
    pub(crate) fn rate(&self) -> u64 {
        self.pacer.rate()
    }

    fn step(&mut self) -> std::io::Result<()> {
        self.pacer.yield_to_log();
        let t = std::time::Instant::now();
        self.file.sync_now()?;
        self.pacer.stepped(t.elapsed());
        self.unsynced = 0;
        Ok(())
    }

    /// Syncs what is left (the end of the build).
    pub(crate) fn finish(&mut self) -> std::io::Result<()> {
        self.file.flush()?;
        self.file.sync_now()
    }
}

impl std::io::Write for BuildWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.pacer.wait(buf.len());
        let n = self.file.write(buf)?;
        self.written.fetch_add(n as u64, Ordering::Relaxed);
        self.unsynced += n as u64;
        if self.unsynced >= BUILD_SYNC_STEP {
            self.step()?;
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
    /// Its sender asked to hear what is written every this many bytes (a
    /// quarter of its window, SE1528); 0: it didn't.
    pub(crate) confirm_every: u64,
    /// What [`Incoming::written`] was when the sender last heard it.
    pub(crate) confirmed: u64,
}

impl Incoming {
    pub(crate) fn complete(&self, id: u64, len: u64) -> bool {
        !self.broken && self.id == id && self.total == len && self.written == len
    }

    fn have(&mut self, group: GroupId, snap: SnapId) -> Item {
        self.confirmed = self.written;
        Item::SnapHave {
            group,
            snap,
            offset: self.written,
            kind: if self.confirm_every > 0 {
                HaveKind::Confirming
            } else {
                HaveKind::Plain
            },
        }
    }

    /// Tells the sender what is written, when it asked to hear it and a
    /// quarter of its window (or the whole file) was written since.
    fn confirm(&mut self, group: GroupId) -> Option<Item> {
        let (snap, _) = self.resume?;
        if self.confirm_every == 0
            || (self.written - self.confirmed < self.confirm_every && self.written < self.total)
        {
            return None;
        }
        self.confirmed = self.written;
        Some(Item::SnapHave {
            group,
            snap,
            offset: self.written,
            kind: HaveKind::Written,
        })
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
    /// An offer (`data` empty): the file, its hash, whether it starts, and
    /// its sender's window (SE1528; 0: no confirmations).
    pub(crate) offer: Option<(SnapId, u64, bool, u64)>,
}

/// A transfer the sender thread (or, with
/// [`crate::RaftConfig::snapshot_files_on_driver`], the driver) is sending:
/// where it is, and what it waits for.
pub(crate) struct Sending {
    pub(crate) t: Transfer,
    pub(crate) file: Option<sprig_engine::crypt::Cursor>,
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
    /// The follower confirms what it writes (it answered the offer so,
    /// SE1528): at most the window goes past [`Sending::confirmed`].
    pub(crate) confirms: bool,
    /// The bytes the follower last said it wrote.
    pub(crate) confirmed: u64,
    /// When the follower's file last grew (or the window last had room),
    /// and how many times since it was asked where it stands.
    pub(crate) progressed: std::time::Instant,
    pub(crate) probes: u32,
    /// Where the transfer stood when it last asked its follower where it
    /// stands: an answer of that much means nothing was lost, only slow.
    pub(crate) probed_at: Option<u64>,
    /// Bytes charged to the memory governor for this transfer.
    pub(crate) charged: u64,
    /// The most bytes it had on their way at once, and how many times it
    /// waited for room.
    pub(crate) peak: u64,
    pub(crate) waits: u64,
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
    /// Its window is full (SE1528): it waits for its follower to confirm
    /// what it wrote, or for the transport to send what it queued.
    Full,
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
            confirms: false,
            confirmed: 0,
            progressed: now,
            probes: 0,
            probed_at: None,
            charged: 0,
            peak: 0,
            waits: 0,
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
/// first: the file they hold, how many of its bytes, and the answer's kind.
pub(crate) type Answers = HashMap<(NodeId, GroupId, u64), VecDeque<(SnapId, u64, HaveKind)>>;

/// What followers last said they wrote, by (follower, group, file id): the
/// file and the bytes (SE1528).
pub(crate) type Written = HashMap<(NodeId, GroupId, u64), (SnapId, u64)>;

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
    /// Transfers to peers with a pace of their own (another DC's:
    /// [`crate::Node::set_snapshot_peer_rate`], SE2102), for the far sender
    /// thread: a slow, paced transfer there never holds up the ones queued
    /// for the sender thread. Their pairs are in `queue`'s set too.
    pub(crate) far: Mutex<VecDeque<Transfer>>,
    pub(crate) far_cv: Condvar,
    /// The far sender thread runs.
    pub(crate) far_sender: Mutex<Option<std::thread::JoinHandle<()>>>,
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
    /// What followers last said they wrote of the file being sent to them
    /// (SE1528), by (follower, group, file id): the file and the bytes.
    pub(crate) written: Mutex<Written>,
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
    /// Files being restored, or restored last, by group: their sender,
    /// identity and hash, so an offer of the same file meanwhile or just
    /// after (the leader's retry window ran out during a long restore)
    /// hears that it is all here, instead of starting the whole transfer
    /// again (SE1521, SE2135). Dropped when a restore fails or the replica
    /// leaves; replaced by the group's next restore.
    pub(crate) restoring: Mutex<HashMap<GroupId, (NodeId, SnapId, u64)>>,
    /// The most chunk bytes that waited for the receive thread at once.
    pub(crate) queued_peak: AtomicU64,
    /// Tests: the receive thread waits this long before writing each chunk
    /// (ms), as a slow disk would.
    pub(crate) write_delay_ms: AtomicU64,
    /// Seals the files with each unit's tenant key (SE2027; the node's
    /// keyring, [`crate::RaftConfig::snapshot_keyring`]); `None`: plaintext.
    pub(crate) keyring: Option<Arc<Keyring>>,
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

    /// Seals the files it creates with `keyring` (SE2027).
    pub(crate) fn with_keyring(mut self, keyring: Option<Arc<Keyring>>) -> Self {
        self.keyring = keyring;
        self
    }

    /// Creates (or truncates) the snapshot file `path` of `group`: sealed
    /// with the group's tenant key, its header written, when the node
    /// encrypts.
    pub(crate) fn create_file(
        &self,
        path: &Path,
        group: GroupId,
    ) -> std::io::Result<(File, Option<Arc<FileCipher>>)> {
        use std::os::unix::fs::FileExt as _;
        let f = File::create(path)?;
        let Some(k) = &self.keyring else {
            return Ok((f, None));
        };
        let purpose = sprig_engine::crypt::purpose_of_unit(sprig_engine::UnitId(group));
        let key = k.writer_key(purpose).map_err(std::io::Error::other)?;
        let c = FileCipher::new(&key).map_err(std::io::Error::other)?;
        f.write_all_at(&c.header().encode(), 0)?;
        Ok((f, Some(Arc::new(c))))
    }

    /// Opens the snapshot file `path` to read its plaintext.
    pub(crate) fn open_file(&self, path: &Path) -> std::io::Result<sprig_engine::crypt::Cursor> {
        sprig_engine::crypt::SealedFile::open(path, self.keyring.as_deref())
            .map(|f| f.into_cursor(0))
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
                let file = self
                    .create_file(&path, group)
                    .ok()
                    .map(|(f, c)| SyncedFile::new(f).sealed(c));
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
                        confirm_every: 0,
                        confirmed: 0,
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
        let confirm = i.confirm(group);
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
        (data.len(), confirm)
    }

    /// Answers `from`'s offer of file `snap` of `group` (hash `hash`) at
    /// `now`: how many of its bytes are here. A file here from the same
    /// sender with the same identity and hash, not broken, keeps its bytes
    /// (the sender resumes after them). Otherwise, for an offer that
    /// `start`s, the group's unfinished files go and this one begins
    /// empty; one that doesn't start (the sender asks after its last
    /// chunk) changes nothing.
    #[cfg(test)]
    pub(crate) fn offer(
        &self,
        from: NodeId,
        group: GroupId,
        offered: (SnapId, u64, bool),
        now: std::time::Instant,
    ) -> Item {
        self.offer_with(from, group, offered, 0, now)
    }

    /// [`Snaps::offer`] from a sender that keeps at most `window` bytes on
    /// their way (SE1528): what is written is confirmed to it every quarter
    /// of that (0: never).
    pub(crate) fn offer_with(
        &self,
        from: NodeId,
        group: GroupId,
        (snap, hash, start): (SnapId, u64, bool),
        window: u64,
        now: std::time::Instant,
    ) -> Item {
        let kind = if window > 0 {
            HaveKind::Confirming
        } else {
            HaveKind::Plain
        };
        if crate::node::lock(&self.restoring)
            .get(&group)
            .is_some_and(|r| *r == (from, snap, hash))
        {
            // Being restored: all of it is here, and nothing is sent again.
            tracing::info!(
                group,
                from,
                bytes = snap.total,
                "raft: an offer of the snapshot file being restored here: all of it is here, nothing is sent again"
            );
            return Item::SnapHave {
                group,
                snap,
                offset: snap.total,
                kind,
            };
        }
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
            i.confirm_every = window / 4;
            return i.have(group, snap);
        }
        let none = Item::SnapHave {
            group,
            snap,
            offset: 0,
            kind,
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
        let file = self
            .create_file(&path, group)
            .ok()
            .map(|(f, c)| SyncedFile::hashed(f).sealed(c));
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
                confirm_every: window / 4,
                confirmed: 0,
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
    pub(crate) fn answer(
        &self,
        from: NodeId,
        group: GroupId,
        snap: SnapId,
        offset: u64,
        kind: HaveKind,
    ) {
        if !crate::node::lock(&self.queue).1.contains(&(from, group)) {
            return;
        }
        if kind == HaveKind::Written {
            // Only how far it got: the newest (largest) counts.
            let mut w = crate::node::lock(&self.written);
            let e = w.entry((from, group, snap.id)).or_insert((snap, 0));
            if e.0 != snap {
                *e = (snap, 0);
            }
            e.1 = e.1.max(offset);
        } else {
            let mut a = crate::node::lock(&self.answers);
            let q = a.entry((from, group, snap.id)).or_default();
            if q.len() >= 16 {
                q.pop_front();
            }
            q.push_back((snap, offset, kind));
        }
        self.answers_cv.notify_all();
    }

    /// What follower `to` last said it wrote of file `id` of `group`, taken.
    pub(crate) fn take_written(
        &self,
        to: NodeId,
        group: GroupId,
        id: u64,
    ) -> Option<(SnapId, u64)> {
        crate::node::lock(&self.written).remove(&(to, group, id))
    }

    /// The answers kept for the transfer of file `id` of `group` to `to`,
    /// oldest first.
    pub(crate) fn take_answers(
        &self,
        to: NodeId,
        group: GroupId,
        id: u64,
    ) -> VecDeque<(SnapId, u64, HaveKind)> {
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
        self.queued_peak
            .fetch_max(q.bytes as u64, Ordering::Relaxed);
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
            let delay = self.write_delay_ms.load(Ordering::Relaxed);
            if delay > 0 && c.offer.is_none() {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
            let answer = match c.offer {
                Some((snap, hash, start, window)) => {
                    Some(self.offer_with(c.from, c.group, (snap, hash, start), window, now()))
                }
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
        crate::node::lock(&self.restoring).remove(&group);
        crate::node::lock(&self.outgoing).remove(&group);
        crate::node::lock(&self.answers).retain(|(_, g, _), _| *g != group);
        crate::node::lock(&self.written).retain(|(_, g, _), _| *g != group);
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
    /// A cap of its own (0: none), below the node's rate: a far peer's.
    cap: u64,
}

impl Pace {
    pub(crate) fn new() -> Self {
        Self::capped(0)
    }

    /// A pace that never goes above `cap` bytes a second (0: no cap of its
    /// own), whatever the node's rate.
    pub(crate) fn capped(cap: u64) -> Self {
        Self {
            start: std::time::Instant::now(),
            sent: 0,
            rate: 0,
            cap,
        }
    }

    /// The rate in force for a node rate of `rate` (0: no limit): the
    /// lower of it and the cap.
    pub(crate) fn effective(&self, rate: u64) -> u64 {
        match (rate, self.cap) {
            (r, 0) => r,
            (0, c) => c,
            (r, c) => r.min(c),
        }
    }

    /// Waits until `n` more bytes may go at `rate` bytes a second (0: no
    /// limit; the cap, if any, also holds); a change of rate starts a new
    /// window.
    pub(crate) fn wait(&mut self, n: usize, rate: u64) {
        let rate = self.effective(rate);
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

    /// SE2102: a far peer's pace caps the node's rate (or applies alone),
    /// and holds the bytes sent to it.
    #[test]
    fn a_capped_pace_holds_its_cap_under_the_nodes_rate() {
        let p = Pace::capped(8 << 20);
        assert_eq!(p.effective(0), 8 << 20);
        assert_eq!(p.effective(100 << 20), 8 << 20);
        assert_eq!(p.effective(4 << 20), 4 << 20);
        assert_eq!(Pace::new().effective(0), 0);
        assert_eq!(Pace::new().effective(5), 5);
        let mut p = Pace::capped(1 << 20);
        let t = std::time::Instant::now();
        for _ in 0..4 {
            p.wait(128 << 10, 0);
        }
        // 512 KiB at 1 MiB/s: half a second.
        assert!(
            t.elapsed() >= std::time::Duration::from_millis(450),
            "{:?}",
            t.elapsed()
        );
    }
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

    /// SE1522: a paced build slows down when the log's syncs take on delay
    /// over their baseline and speeds up again when they don't; its step
    /// waits for a log sync running; it counts its bytes for the log pin.
    #[test]
    fn a_build_yields_to_the_logs_syncs() {
        use std::time::Duration;
        let path = std::env::temp_dir().join(format!("sprig-build-{}", std::process::id()));
        let syncs = Arc::new(LogSyncs::default());
        let written = Arc::new(AtomicU64::new(7));
        let mut w = BuildWriter::new(
            SyncedFile::hashed(File::create(&path).unwrap()),
            Arc::clone(&syncs),
            Arc::clone(&written),
            1 << 30,
        );
        assert_eq!(written.load(Ordering::Relaxed), 0, "reset for the build");
        let step = vec![3u8; usize::try_from(BUILD_SYNC_STEP).unwrap()];
        let write_after = |w: &mut BuildWriter, log_sync: Duration| {
            syncs.begin();
            syncs.end(log_sync);
            w.write_all(&step).unwrap();
            w.rate()
        };
        // The log's baseline (1 ms), then quiet syncs: faster each step.
        let r0 = write_after(&mut w, Duration::from_millis(1));
        let r1 = write_after(&mut w, Duration::from_millis(1));
        assert_eq!(r1, r0 + (1 << 30) / sprig_common::diskpace::RAMP_STEPS);
        // 8 ms (7 over the baseline, past the 5 ms target): a quarter off.
        let r2 = write_after(&mut w, Duration::from_millis(8));
        assert_eq!(r2, r1 - r1 / 4);
        // 30 ms (past twice the target): half.
        let r3 = write_after(&mut w, Duration::from_millis(30));
        assert_eq!(r3, r2 / 2);
        // A slow sync followed by a quick one before the step: still seen.
        syncs.begin();
        syncs.end(Duration::from_millis(30));
        let r4 = write_after(&mut w, Duration::from_millis(1));
        assert_eq!(r4, r3 / 2);
        assert_eq!(w.pacer.slowed, 3);
        // A log sync running when a step syncs: the step lets it end
        // first, but waits 20 ms at most for a sync that doesn't.
        syncs.begin();
        let before = w.pacer.yielded;
        w.write_all(&step).unwrap();
        let waited = w.pacer.yielded.saturating_sub(before);
        assert!(
            waited >= Duration::from_millis(19) && waited < Duration::from_millis(200),
            "{waited:?}"
        );
        syncs.end(Duration::from_millis(1));
        w.finish().unwrap();
        assert_eq!(written.load(Ordering::Relaxed), 6 * BUILD_SYNC_STEP);
        let mut fp = Fingerprint::default();
        for _ in 0..6 {
            fp.update(&step);
        }
        assert_eq!(w.get_ref().fingerprint(), Some(fp.finish()));
        drop(w);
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

    /// A sealed snapshot file holds no plaintext, reads back whole, and
    /// counts its plaintext length and hash (SE2027).
    #[test]
    fn a_sealed_snapshot_file_holds_no_plaintext() {
        use sprig_engine::crypt::{KeyProvider, Keyring, LocalKek, Secret};
        use std::io::Read as _;
        let kek: Arc<dyn KeyProvider> =
            Arc::new(LocalKek::from_secret(&Secret::new([5; 32]), "test").unwrap());
        let s = snaps("sealed").with_keyring(Some(Keyring::in_memory(kek).unwrap()));
        let path = s.out_path(42, 1);
        let mut data = Vec::new();
        for i in 0..3000u32 {
            data.extend_from_slice(format!("ENCREST-SNAP-{i:08}|").as_bytes());
        }
        let (f, c) = s.create_file(&path, 42).unwrap();
        assert!(c.is_some());
        let mut w = SyncedFile::hashed(f).sealed(c);
        w.write_all(&data[..1000]).unwrap();
        w.write_all(&data[1000..]).unwrap();
        w.sync_now().unwrap();
        assert_eq!(w.plain_len().unwrap(), data.len() as u64);
        let mut plain = SyncedFile::hashed(File::create(s.out_path(42, 2)).unwrap());
        plain.write_all(&data).unwrap();
        assert_eq!(w.fingerprint(), plain.fingerprint());
        let raw = std::fs::read(&path).unwrap();
        assert!(!raw.windows(13).any(|x| x == b"ENCREST-SNAP-"));
        let mut back = Vec::new();
        s.open_file(&path).unwrap().read_to_end(&mut back).unwrap();
        assert_eq!(back, data);
        let _ = std::fs::remove_dir_all(&s.dir);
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

    fn kind(it: &Item) -> HaveKind {
        match it {
            Item::SnapHave { kind, .. } => *kind,
            other => panic!("{other:?}"),
        }
    }

    /// A follower confirms what it wrote to a sender whose offer gave a
    /// window, every quarter of it and at the end, and says so in its
    /// answers; to an offer without one (an older build's) it confirms
    /// nothing and answers as before (SE1528).
    #[test]
    fn a_follower_confirms_what_it_writes_when_its_sender_asks() {
        let store = snaps("confirm");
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
        // A window of 400 bytes: confirmed every 100.
        let a = store.offer_with(1, 7, (snap, fp.finish(), true), 400, now);
        assert_eq!((have(&a), kind(&a)), (0, HaveKind::Confirming));
        let mut confirmed = Vec::new();
        for at in (0..1000).step_by(50) {
            let (wrote, answer) =
                store.receive(&chunk(1, 3, at as u64, 1000, &data[at..at + 50]), now);
            assert_eq!(wrote, 50);
            if let Some(a) = answer {
                assert_eq!(kind(&a), HaveKind::Written);
                confirmed.push(have(&a));
            }
        }
        assert_eq!(
            confirmed,
            vec![100, 200, 300, 400, 500, 600, 700, 800, 900, 1000]
        );
        assert!(store.has(7, 3, 1000, Some(1)));
        // Without a window: no confirmation, plain answers.
        let other = SnapId { id: 4, ..snap };
        let a = store.offer(1, 7, (other, fp.finish(), true), now);
        assert_eq!((have(&a), kind(&a)), (0, HaveKind::Plain));
        for at in (0..1000).step_by(50) {
            let (wrote, answer) =
                store.receive(&chunk(1, 4, at as u64, 1000, &data[at..at + 50]), now);
            assert_eq!((wrote, answer.is_none()), (50, true));
        }
        assert!(store.has(7, 4, 1000, Some(1)));
        // A gap is still told where it stands (not a confirmation).
        let third = SnapId { id: 5, ..snap };
        let _ = store.offer_with(1, 7, (third, fp.finish(), true), 400, now);
        let _ = store.receive(&chunk(1, 5, 0, 1000, &data[..50]), now);
        let (_, answer) = store.receive(&chunk(1, 5, 100, 1000, &data[100..150]), now);
        let a = answer.expect("told where it stands");
        assert_eq!((have(&a), kind(&a)), (50, HaveKind::Confirming));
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

    /// SE1521: a file being restored is answered as all here when its
    /// sender offers it again (its retry window ran out during a long
    /// restore), whether the offer starts or asks; another sender's offer,
    /// or another file, is answered as before.
    #[test]
    fn a_file_being_restored_is_all_here_when_offered_again() {
        let store = snaps("restoring");
        let now = std::time::Instant::now();
        let snap = SnapId {
            id: 5,
            total: 4096,
            index: 70,
            term: 3,
            epoch: 11,
        };
        crate::node::lock(&store.restoring).insert(9, (1, snap, 0xfeed));
        assert_eq!(have(&store.offer(1, 9, (snap, 0xfeed, true), now)), 4096);
        assert_eq!(have(&store.offer(1, 9, (snap, 0xfeed, false), now)), 4096);
        // Nothing was started for it: no unfinished file of the group.
        assert!(crate::node::lock(&store.incoming).is_empty());
        // Another sender's file, or a newer file: not the one restored.
        assert_eq!(have(&store.offer(2, 9, (snap, 0xfeed, false), now)), 0);
        let newer = SnapId { id: 6, ..snap };
        assert_eq!(have(&store.offer(1, 9, (newer, 0xbeef, true), now)), 0);
        // The restore ended (or the replica left): offers start over.
        store.forget(9);
        assert_eq!(have(&store.offer(1, 9, (snap, 0xfeed, true), now)), 0);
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
