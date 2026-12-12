//! Large notes written once, beside a replicated log rather than in it.
//!
//! A stream append rides in its log entry as a payload note of up to a few
//! MiB. Kept in the Raft log and then copied into the stream's segment
//! file, every byte reached each node's disk twice. With note blobs the log
//! store writes such a note once, into a blob file, and keeps only a
//! reference in the log ([`NoteBlobs::take_out`]); whoever reads the log
//! gets the note back ([`NoteBlobs::put_back`]). The stream log keeps a
//! reference to the same bytes in its segments instead of writing them
//! again ([`NoteBlobs::take_located`]).
//!
//! ```text
//! <dir>/<id, 16 hex digits>.blob   records, back to back
//! record := "SPNB" | crc32 u32 | len u32 | tag u32 | unit u64 | index u64 | note
//! <dir>/<id>.sum                    a rolled file's units, each with its highest index
//! <dir>/<id>.pool                   a file kept to be written again (its blocks are on disk)
//! <dir>/<id>.pool.tmp               a pool file being written ahead (removed at open)
//! ```
//!
//! **Files written in place** (SE1450). A sync of a file that grows waits
//! for a file system journal commit (ext4: new blocks, a new size), which
//! made the blob sync the slow half of a stream append (SE1240). So a file
//! nothing needs any more is not deleted: it goes to a pool (up to
//! [`PoolConfig::max_files`]), and the next file to write is taken from the
//! pool, renamed to its new id and written from the start over the blocks
//! it already has. A node also writes pool files of zeros ahead while its
//! blob files are idle ([`PoolConfig::ahead_files`], at most
//! [`PoolConfig::mb_per_sec`]), so a fresh node gains too.
//!
//! **The file tag.** A file written again still holds its earlier life's
//! records past the new ones. Each record's head carries its file's tag
//! (the low 32 bits of the file's id, never 0): the scan at open stops at
//! the first record whose tag isn't the file's, so a record of an earlier
//! life never reads as new. Ids only grow (a pool file's name keeps its
//! last id, and the next id is past every name), so an earlier life's tag
//! is never the new one's. Files written before tags (tag 0 in every
//! record) are still read: a file whose first record has tag 0 is read as
//! one, and such a file is deleted when it is freed, never pooled, so a
//! tag 0 never meets an earlier life. A file still being read when it is
//! freed (a fetch holding it) waits outside the pool until the reader lets
//! go: it is rewritten only once nothing holds it open.
//!
//! **Durability.** The log store writes a batch's blobs before the batch,
//! and when the batch is synced, syncs them alongside (both syncs done
//! before the write counts as persisted). Notes are taken out only of
//! synced writes. A crash between the two syncs can leave the log's last
//! write whole while the newest blob file lost its tail: those entries
//! were never reported persisted, so [`NoteBlobs::put_back`] answers
//! `UnexpectedEof` for them and the log store cuts them off, as it does a
//! torn write of its own. Anything else that doesn't read back is an error.
//! On macOS, where a sync (`F_FULLFSYNC`) flushes the whole drive cache, a
//! blob file is written with `O_DSYNC` instead (each write reaches the
//! drive) and the log's own full sync, in the same write, makes it durable:
//! one drive flush per write, not two. That needs the blob directory on
//! the log's drive (it sits beside it).
//!
//! **Removal** ([`NoteBlobs::collect`]). A blob file goes when it isn't the
//! one being written, the log holds none of its entries any more, and no
//! holder (the stream log's segments) refers to it. Until a holder has
//! registered in this process only files this process wrote may go: a
//! holder that opens later may still refer to older ones.
//!
//! **Encryption at rest** ([`NoteBlobs::open_sealed`], SE2070). On an
//! encrypted node each blob file is sealed with the node key: its first
//! 4 KiB page holds the sealed-file header ([`crate::crypt`]) and the
//! records follow from the second page on, so writes stay page-aligned
//! (SE1452). A file written again gets a new header, so a new key: its
//! earlier life's records read as noise and the scan stops at them, as
//! the tag makes it stop in a plaintext file. Pool files of zeros carry no
//! header until they are taken.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, Weak};
use std::time::{Duration, Instant};

use super::SyncMode;
use super::fs::SyncGate;
use super::payload::{self, BLOB, FORMAT, NOTE};
use crate::crypt::{Keyring, PAGE_LEN, Purpose, SealedFile};

/// Which notes go to blob files (the stream log's appends).
pub type NoteFilter = fn(&[u8]) -> bool;

const MAGIC: &[u8; 4] = b"SPNB";
/// A record's head.
const HEAD: usize = 32;
/// A reference in the log: file, position, length, crc.
const REF_LEN: usize = 24;
/// A blob file rolls past this many bytes.
const FILE_BYTES: u64 = 64 << 20;
/// A pool file of zeros is written this much at a time.
const FILL_CHUNK: usize = 1 << 20;
/// How often the pool writer looks for work.
const FILL_TICK: Duration = Duration::from_millis(250);
/// The blob files count as idle this long after the last note taken out.
const IDLE_AFTER: Duration = Duration::from_secs(2);
/// Notes shorter than this stay in the log (a reference costs 24 bytes).
pub const MIN_NOTE: usize = 256;
/// Locations kept for the apply step at most (the oldest go first).
const LOCATED_MAX: usize = 1 << 20;
/// How often [`NoteBlobs::collect`] looks for files to remove.
const COLLECT_EVERY: Duration = Duration::from_secs(10);
/// `O_DSYNC` on macOS (see the module docs).
#[cfg(target_os = "macos")]
const O_DSYNC: i32 = 0x0040_0000;

/// How long a file this process finished stays at least: the log write of
/// its last entries may still be under way (a group whose log held nothing
/// yet looks as if it held none of them).
const SEALED_GRACE: Duration = Duration::from_secs(30);

/// Where a note is: in blob file `file`, `len` bytes from `at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobLoc {
    /// The blob file's id.
    pub file: u64,
    /// Where the note starts in it.
    pub at: u64,
    /// Its length.
    pub len: u32,
}

/// How many files the pool keeps and writes ahead (module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolConfig {
    /// Pool files written ahead (zeros) while the blob files are idle, so
    /// a fresh node writes in place too. 0: none written ahead.
    pub ahead_files: usize,
    /// Pool files kept at most, freed and written ahead together; a freed
    /// file past it is deleted. 0: no pool (every freed file is deleted).
    pub max_files: usize,
    /// The pace of the writing ahead, MiB per second (0 counts as 1).
    pub mb_per_sec: u64,
}

impl PoolConfig {
    /// The defaults: 32 files (2 GiB) written ahead and kept at most, at
    /// 32 MiB/s (SE1451).
    pub const DEFAULT: PoolConfig = PoolConfig {
        ahead_files: 32,
        max_files: 32,
        mb_per_sec: 32,
    };
}

/// The tag in the head of a record of file `id` (module docs).
fn tag_of(id: u64) -> u32 {
    u32::try_from(id & u64::from(u32::MAX)).unwrap_or(1).max(1)
}

/// One blob file, open for reading.
#[derive(Debug)]
pub struct BlobFile {
    id: u64,
    file: SealedFile,
}

impl BlobFile {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Fills `buf` from position `pos`.
    ///
    /// # Errors
    /// The file system's, or the file ends first.
    pub fn read_exact_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        self.file.read_exact_at(buf, pos)
    }
}

/// Whoever keeps references to blob files beyond the log (the stream log's
/// segments).
pub trait BlobHolder: Send + Sync {
    /// The ids of the blob files it refers to now.
    fn in_use(&self) -> BTreeSet<u64>;
}

/// The file being written.
struct Active {
    file: Arc<BlobFile>,
    /// Bytes in the file.
    len: u64,
    /// Records taken out since the last write, to go at `len`.
    pending: Vec<u8>,
    /// Which of its writes finished syncs cover.
    gate: Arc<SyncGate>,
}

/// What a file holds: per unit, its highest entry index.
#[derive(Debug, Default, Clone)]
struct Summary {
    units: BTreeMap<u64, u64>,
    /// Written by this process.
    this_run: bool,
    /// When this process finished writing it.
    sealed: Option<Instant>,
    /// Its records carry tags, so it may go to the pool when freed (a
    /// file written before tags is deleted instead).
    tagged: bool,
}

/// The pool (module docs).
#[derive(Debug, Default)]
struct Pool {
    /// The pool files' ids (their names), with their sizes.
    files: Vec<(u64, u64)>,
    /// Freed files a reader still holds: pooled (or deleted) once it lets
    /// go.
    draining: Vec<Arc<BlobFile>>,
    /// A pool file is being written ahead.
    filling: bool,
}

/// Locations of notes taken out or put back, by (unit, index): the entry's
/// term and its notes' (slot, location).
type Located = BTreeMap<(u64, u64), (u64, Vec<(u32, BlobLoc)>)>;

/// See the module docs.
pub struct NoteBlobs {
    dir: PathBuf,
    /// Seals new blob files with the node key (encryption at rest).
    keyring: Option<Arc<Keyring>>,
    sync: SyncMode,
    filter: NoteFilter,
    take: AtomicBool,
    active: Mutex<Option<Active>>,
    files: RwLock<BTreeMap<u64, Arc<BlobFile>>>,
    sums: Mutex<BTreeMap<u64, Summary>>,
    located: Mutex<Located>,
    holder: Mutex<Option<Weak<dyn BlobHolder>>>,
    next_collect: Mutex<Option<Instant>>,
    grace: Mutex<Duration>,
    /// The newest file found at open and where its whole, checked records
    /// end: past that, a crash cut its unsynced tail.
    tail: Option<(u64, u64)>,
    /// The next file's id: past every blob and pool file's name.
    next_id: Mutex<u64>,
    pool: Mutex<Pool>,
    pool_cfg: Mutex<PoolConfig>,
    /// The pool writer runs.
    filler: AtomicBool,
    /// Files taken from the pool (figures, tests).
    reused: AtomicU64,
    /// When a note was last taken out, in ms from `epoch`.
    last_take: AtomicU64,
    epoch: Instant,
    /// A file rolls past this many bytes, and pool files are written this
    /// long ([`FILE_BYTES`]; tests shrink it).
    roll_bytes: u64,
    /// The pool writer waits this long after the last note ([`IDLE_AFTER`]).
    idle_after: Duration,
    /// Tests: called at the start of every sync of a blob file.
    #[cfg(test)]
    sync_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl std::fmt::Debug for NoteBlobs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NoteBlobs")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn crc32(b: &[u8]) -> u32 {
    let mut c = flate2::Crc::new();
    c.update(b);
    c.sum()
}

fn blob_name(id: u64) -> String {
    format!("{id:016x}.blob")
}

fn sum_name(id: u64) -> String {
    format!("{id:016x}.sum")
}

fn pool_name(id: u64) -> String {
    format!("{id:016x}.pool")
}

fn pool_tmp_name(id: u64) -> String {
    format!("{id:016x}.pool.tmp")
}

fn parse_id(name: &str, ext: &str) -> Option<u64> {
    name.strip_suffix(ext)
        .filter(|n| n.len() == 16)
        .and_then(|n| u64::from_str_radix(n, 16).ok())
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[at..at + 8]);
    u64::from_le_bytes(a)
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    let mut a = [0u8; 4];
    a.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(a)
}

fn corrupt(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// The page size the writes below keep to.
const PAGE: u64 = 4096;

/// Writes `buf` at plaintext `at` of `f`, sealed when `f` is, one page at
/// a time ([`write_paged_raw`]); a sealed blob file's body starts on a page.
fn write_paged(f: &SealedFile, buf: &[u8], at: u64) -> io::Result<()> {
    match f.cipher() {
        None => write_paged_raw(f.file(), buf, at),
        Some(c) => {
            let mut b = buf.to_vec();
            c.apply(at, &mut b);
            write_paged_raw(f.file(), &b, at + f.base())?;
            f.wrote_at(buf, at);
            Ok(())
        }
    }
}

/// Writes `buf` at `at` one page (or the part of one) at a time.
///
/// On Linux with large folios (ext4 since 6.x; the build and OCI VMs run
/// 7.0), the page cache keeps a range written by one large write as one
/// large folio, and a later small write into it dirties the whole folio:
/// its sync writes all of it again. A pool file written in 1 MiB pieces
/// made every 16 KiB write and sync of the file's next life write 1 MiB
/// (SE1452). Written a page at a time, a blob file's cached pages stay
/// single pages, in this life and the next.
fn write_paged_raw(f: &File, buf: &[u8], at: u64) -> io::Result<()> {
    let mut done = 0usize;
    while done < buf.len() {
        let pos = at + done as u64;
        let room = usize::try_from(PAGE - pos % PAGE).unwrap_or(1);
        let n = room.min(buf.len() - done);
        f.write_all_at(&buf[done..done + n], pos)?;
        done += n;
    }
    Ok(())
}

/// What [`scan`] found in a file.
struct Scanned {
    /// Per unit, the highest entry index.
    units: BTreeMap<u64, u64>,
    /// Where its whole records end.
    end: u64,
    /// Its records carry tags (not a file written before tags).
    tagged: bool,
}

/// The units and highest indexes of the records of file `id`, read from
/// their heads up to the first malformed or incomplete one or the first of
/// an earlier life (another tag, module docs), and where they end; with
/// `check`, a record must also match its checksum.
fn scan(f: &SealedFile, id: u64, check: bool) -> io::Result<Scanned> {
    let size = f.len()?;
    let mut units = BTreeMap::new();
    let mut pos = 0u64;
    let mut h = [0u8; HEAD];
    let mut body = Vec::new();
    // The first record says whether the file has tags: 0 (written before
    // tags) or the file's own; any other is an earlier life's.
    let mut want = None;
    while pos + HEAD as u64 <= size {
        f.read_exact_at(&mut h, pos)?;
        if &h[..4] != MAGIC {
            break;
        }
        let tag = u32_at(&h, 12);
        match want {
            None if tag == 0 || tag == tag_of(id) => want = Some(tag),
            Some(w) if w == tag => {}
            _ => break,
        }
        let len = u64::from(u32_at(&h, 8));
        if pos + HEAD as u64 + len > size {
            break;
        }
        if check {
            body.resize(usize::try_from(len).unwrap_or(0), 0);
            f.read_exact_at(&mut body, pos + HEAD as u64)?;
            if crc32(&body) != u32_at(&h, 4) {
                break;
            }
        }
        let e = units.entry(u64_at(&h, 16)).or_insert(0);
        *e = (*e).max(u64_at(&h, 24));
        pos += HEAD as u64 + len;
    }
    Ok(Scanned {
        units,
        end: pos,
        tagged: want != Some(0),
    })
}

/// Whether the file at `path` starts with a sealed header that is damaged
/// or cut short (a crash while it was written).
fn header_torn(path: &Path) -> bool {
    let mut b = [0u8; crate::crypt::file::HEADER_BYTES];
    let n = File::open(path)
        .and_then(|f| crate::crypt::file::read_up_to(&f, &mut b, 0))
        .unwrap_or(0);
    crate::crypt::Header::decode(&b[..n]).is_err()
}

/// Whether a file's first record carries tags (a file without records
/// counts as tagged: it holds nothing of its own to misread).
fn first_tagged(f: &SealedFile) -> bool {
    let mut h = [0u8; HEAD];
    if f.read_exact_at(&mut h, 0).is_err() || &h[..4] != MAGIC {
        return true;
    }
    u32_at(&h, 12) != 0
}

fn read_sum(path: &Path) -> Option<BTreeMap<u64, u64>> {
    let b = fs::read(path).ok()?;
    if b.len() % 16 != 0 {
        return None;
    }
    Some(
        b.chunks_exact(16)
            .map(|c| (u64_at(c, 0), u64_at(c, 8)))
            .collect(),
    )
}

fn write_sum(path: &Path, units: &BTreeMap<u64, u64>, sync: bool) -> io::Result<()> {
    let mut b = Vec::with_capacity(units.len() * 16);
    for (u, i) in units {
        b.extend_from_slice(&u.to_le_bytes());
        b.extend_from_slice(&i.to_le_bytes());
    }
    let tmp = path.with_extension("sum.tmp");
    {
        let mut f = File::create(&tmp)?;
        io::Write::write_all(&mut f, &b)?;
        if sync {
            // A summary that lost its bytes in a power cut would read as a
            // file holding no unit's entries (SE1450).
            f.sync_data()?;
        }
    }
    fs::rename(&tmp, path)
}

impl NoteBlobs {
    /// Opens the blob files in `dir` (created if missing). `filter` picks
    /// the notes [`NoteBlobs::take_out`] moves into blob files; with `take`
    /// off nothing new is taken out (references already in the log are
    /// still put back).
    ///
    /// # Errors
    /// The directory or a file can't be read.
    pub fn open(
        dir: impl Into<PathBuf>,
        sync: SyncMode,
        filter: NoteFilter,
        take: bool,
    ) -> io::Result<Arc<NoteBlobs>> {
        Self::open_sealed(dir, sync, filter, take, None)
    }

    /// [`NoteBlobs::open`] on an encrypted node: new blob files are sealed
    /// with `keyring`'s node key (module docs), and sealed files read with
    /// the key their header names. With `None`, as [`NoteBlobs::open`].
    ///
    /// # Errors
    /// The directory or a file can't be read, or a sealed file's key isn't
    /// in the keyring.
    #[allow(clippy::too_many_lines)] // the files found, their summaries
    pub fn open_sealed(
        dir: impl Into<PathBuf>,
        sync: SyncMode,
        filter: NoteFilter,
        take: bool,
        keyring: Option<Arc<Keyring>>,
    ) -> io::Result<Arc<NoteBlobs>> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        let mut files = BTreeMap::new();
        let mut sums = BTreeMap::new();
        let mut sum_files = BTreeSet::new();
        let mut pool = Pool::default();
        let mut last_id = 0u64;
        for e in fs::read_dir(&dir)?.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(id) = parse_id(&name, ".blob") {
                let f = File::open(e.path())?;
                files.insert(id, (f, e.path()));
                last_id = last_id.max(id);
            } else if let Some(id) = parse_id(&name, ".sum") {
                sum_files.insert(id);
            } else if let Some(id) = parse_id(&name, ".pool") {
                pool.files.push((id, e.metadata().map_or(0, |m| m.len())));
                last_id = last_id.max(id);
            } else if parse_id(&name, ".pool.tmp").is_some() {
                // Written ahead when the node stopped: started again.
                let _ = fs::remove_file(e.path());
            }
        }
        let newest = files.keys().next_back().copied();
        let files: BTreeMap<u64, Arc<BlobFile>> = files
            .into_iter()
            .map(|(id, (f, path))| {
                let file = match SealedFile::attach(f, keyring.as_deref()) {
                    // Read again by blob segments: the plaintext cache (SE2077).
                    Ok(f) => f.cache_plain(),
                    // The file being written at a crash, its header page
                    // torn: none of its records was synced. (A sound
                    // header whose key isn't here is an error.)
                    Err(e) if Some(id) == newest && header_torn(&path) => {
                        tracing::warn!(file = %path.display(), error = %e,
                            "note blobs: the newest blob file's header doesn't read; \
                             taken as holding no notes");
                        SealedFile::plain(File::open(&path)?)
                    }
                    Err(e) => return Err(e),
                };
                Ok((id, Arc::new(BlobFile { id, file })))
            })
            .collect::<io::Result<_>>()?;
        let mut tail = None;
        for (id, f) in &files {
            let (units, tagged) = if Some(*id) == newest {
                // The file being written at a crash: every record checked.
                let s = scan(&f.file, *id, true)?;
                tail = Some((*id, s.end));
                (s.units, s.tagged)
            } else if let Some(u) = sum_files
                .contains(id)
                .then(|| read_sum(&dir.join(sum_name(*id))))
                .flatten()
            {
                (u, first_tagged(&f.file))
            } else {
                let s = scan(&f.file, *id, false)?;
                (s.units, s.tagged)
            };
            sums.insert(
                *id,
                Summary {
                    units,
                    this_run: false,
                    sealed: None,
                    tagged,
                },
            );
        }
        for id in sum_files.difference(&files.keys().copied().collect()) {
            let _ = fs::remove_file(dir.join(sum_name(*id)));
        }
        let epoch = Instant::now();
        Ok(Arc::new(NoteBlobs {
            dir,
            keyring,
            sync,
            filter,
            take: AtomicBool::new(take),
            active: Mutex::new(None),
            files: RwLock::new(files),
            sums: Mutex::new(sums),
            located: Mutex::new(BTreeMap::new()),
            holder: Mutex::new(None),
            next_collect: Mutex::new(None),
            grace: Mutex::new(SEALED_GRACE),
            tail,
            next_id: Mutex::new(last_id + 1),
            pool: Mutex::new(pool),
            pool_cfg: Mutex::new(PoolConfig {
                ahead_files: 0,
                ..PoolConfig::DEFAULT
            }),
            filler: AtomicBool::new(false),
            reused: AtomicU64::new(0),
            last_take: AtomicU64::new(0),
            epoch,
            roll_bytes: FILE_BYTES,
            idle_after: IDLE_AFTER,
            #[cfg(test)]
            sync_hook: Mutex::new(None),
        }))
    }

    /// Sets how many files the pool keeps and writes ahead (module docs);
    /// with files to write ahead, starts the pool writer, a thread that
    /// writes them while no note has been taken out for a while. Until
    /// called: freed files are kept up to the default ceiling, none is
    /// written ahead.
    pub fn set_pool(self: &Arc<Self>, cfg: PoolConfig) {
        *lock(&self.pool_cfg) = cfg;
        if cfg.ahead_files > 0 && !self.filler.swap(true, Ordering::AcqRel) {
            let w = Arc::downgrade(self);
            let dir = self.dir.clone();
            let spawned = std::thread::Builder::new()
                .name("sprig-blob-pool".into())
                .spawn(move || fill_pool(&w, &dir));
            if let Err(e) = spawned {
                self.filler.store(false, Ordering::Release);
                tracing::warn!(error = %e, "note blobs: the pool writer didn't start");
            }
        }
    }

    /// The pool's files (tests, figures): how many, and their bytes.
    #[must_use]
    pub fn pool_files(&self) -> (usize, u64) {
        let p = lock(&self.pool);
        (p.files.len(), p.files.iter().map(|(_, n)| n).sum())
    }

    /// Files taken from the pool to be written again since open (figures,
    /// tests).
    #[must_use]
    pub fn reused_files(&self) -> u64 {
        self.reused.load(Ordering::Relaxed)
    }

    /// Whether new notes are taken out.
    #[must_use]
    pub fn takes(&self) -> bool {
        self.take.load(Ordering::Relaxed)
    }

    /// The blob file `id`, if it is still there.
    #[must_use]
    pub fn file(&self, id: u64) -> Option<Arc<BlobFile>> {
        self.files
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    /// Registers the holder whose references keep files ([`BlobHolder`]).
    pub fn set_holder(&self, h: Weak<dyn BlobHolder>) {
        *lock(&self.holder) = Some(h);
    }

    /// Whether a live holder is registered.
    #[must_use]
    pub fn has_holder(&self) -> bool {
        lock(&self.holder)
            .as_ref()
            .is_some_and(|w| w.strong_count() > 0)
    }

    /// A new id, past every file's.
    fn take_id(&self) -> u64 {
        let mut n = lock(&self.next_id);
        let id = *n;
        *n += 1;
        id
    }

    /// A new file to write, after the highest id there is: a pool file
    /// renamed to it when there is one (written in place), else a new one.
    fn new_active(&self) -> io::Result<Active> {
        let id = self.take_id();
        let path = self.dir.join(blob_name(id));
        let mut o = OpenOptions::new();
        o.read(true).write(true).create(true);
        #[cfg(target_os = "macos")]
        if self.sync == SyncMode::Full && !super::syncs_simulated() {
            use std::os::unix::fs::OpenOptionsExt;
            o.custom_flags(O_DSYNC);
        }
        let pooled = lock(&self.pool).files.pop();
        let w = match pooled {
            // Its earlier life's records stay past the new ones; their
            // tags end the scan at open (module docs).
            Some((p, _)) if fs::rename(self.dir.join(pool_name(p)), &path).is_ok() => {
                self.reused.fetch_add(1, Ordering::Relaxed);
                match o.open(&path) {
                    Ok(f) => f,
                    Err(_) => o.truncate(true).open(&path)?,
                }
            }
            _ => o.truncate(true).open(&path)?,
        };
        let key = match &self.keyring {
            Some(k) => Some(k.writer_key(Purpose::Node).map_err(io::Error::other)?),
            None => None,
        };
        let w = SealedFile::init_paged(w, key.as_deref(), 1)?.cache_plain();
        if self.sync == SyncMode::Full
            && let Ok(d) = File::open(&self.dir)
        {
            d.sync_all()?;
        }
        let file = Arc::new(BlobFile { id, file: w });
        self.files
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, Arc::clone(&file));
        lock(&self.sums).insert(
            id,
            Summary {
                units: BTreeMap::new(),
                this_run: true,
                sealed: None,
                tagged: true,
            },
        );
        Ok(Active {
            file,
            len: 0,
            pending: Vec::new(),
            gate: Arc::default(),
        })
    }

    /// One sync of `file`. `whole`: the file's own full sync (a file that
    /// rolls); otherwise the sync that runs alongside the log's, which on
    /// macOS is the log's (module docs).
    fn sync_file(&self, file: &BlobFile, whole: bool) -> io::Result<()> {
        #[cfg(test)]
        if let Some(hook) = lock(&self.sync_hook).clone() {
            hook();
        }
        if self.sync == SyncMode::Full
            && !super::simulated_sync()
            && (whole || !cfg!(target_os = "macos"))
        {
            file.file.sync_data()?;
        }
        Ok(())
    }

    /// Writes `a`'s pending records, synced when asked.
    fn write_pending(&self, a: &mut Active, sync: bool) -> io::Result<()> {
        if !a.pending.is_empty() {
            write_paged(&a.file.file, &a.pending, a.len)?;
            super::fs::note_write();
            a.len += a.pending.len() as u64;
            a.pending.clear();
            a.gate.note_write();
        }
        if sync {
            a.gate.sync_with(|| self.sync_file(&a.file, true))?;
        }
        Ok(())
    }

    /// Finishes the active file (written, synced, summary saved) and starts
    /// the next.
    fn roll(&self, a: &mut Active) -> io::Result<()> {
        self.write_pending(a, true)?;
        if let Some(s) = lock(&self.sums).get_mut(&a.file.id) {
            s.sealed = Some(Instant::now());
            let _ = write_sum(
                &self.dir.join(sum_name(a.file.id)),
                &s.units,
                self.sync == SyncMode::Full && !super::syncs_simulated(),
            );
        }
        *a = self.new_active()?;
        Ok(())
    }

    /// Moves the notes of `data` (entry `index` of `unit`, term `term`)
    /// that the filter picks into the blob file, unwritten until
    /// [`NoteBlobs::persist`]; returns the payload to store in the log
    /// instead, or `None` to store `data` as it is.
    ///
    /// # Errors
    /// Rolling to a new file failed.
    pub fn take_out(
        &self,
        unit: u64,
        index: u64,
        term: u64,
        data: &[u8],
    ) -> io::Result<Option<Vec<u8>>> {
        if !self.takes() || data.len() < MIN_NOTE {
            return Ok(None);
        }
        let Ok(ops) = payload::split(data) else {
            return Ok(None);
        };
        let pick =
            |code: u8, body: &[u8]| code == NOTE && body.len() >= MIN_NOTE && (self.filter)(body);
        if !ops.iter().any(|(c, _, b)| pick(*c, b)) {
            return Ok(None);
        }
        self.last_take.store(self.since_epoch(), Ordering::Relaxed);
        let mut guard = lock(&self.active);
        if guard.is_none() {
            *guard = Some(self.new_active()?);
        }
        let Some(a) = guard.as_mut() else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(64 + ops.len() * (REF_LEN + 2));
        out.push(FORMAT);
        let mut locs = Vec::new();
        let mut slot = 0u32;
        for (code, whole, body) in ops {
            if code != NOTE {
                out.extend_from_slice(whole);
                continue;
            }
            if pick(code, body) {
                let need = (HEAD + body.len()) as u64;
                if a.len + a.pending.len() as u64 > 0
                    && a.len + a.pending.len() as u64 + need > self.roll_bytes
                {
                    self.roll(a)?;
                }
                let at = a.len + a.pending.len() as u64 + HEAD as u64;
                let len =
                    u32::try_from(body.len()).map_err(|_| corrupt("note too large".into()))?;
                let crc = crc32(body);
                a.pending.extend_from_slice(MAGIC);
                a.pending.extend_from_slice(&crc.to_le_bytes());
                a.pending.extend_from_slice(&len.to_le_bytes());
                a.pending
                    .extend_from_slice(&tag_of(a.file.id).to_le_bytes());
                a.pending.extend_from_slice(&unit.to_le_bytes());
                a.pending.extend_from_slice(&index.to_le_bytes());
                a.pending.extend_from_slice(body);
                let loc = BlobLoc {
                    file: a.file.id,
                    at,
                    len,
                };
                let mut r = [0u8; REF_LEN];
                r[..8].copy_from_slice(&loc.file.to_le_bytes());
                r[8..16].copy_from_slice(&loc.at.to_le_bytes());
                r[16..20].copy_from_slice(&len.to_le_bytes());
                r[20..24].copy_from_slice(&crc.to_le_bytes());
                payload::push_op(&mut out, BLOB, &r);
                locs.push((slot, loc));
                let mut sums = lock(&self.sums);
                if let Some(s) = sums.get_mut(&a.file.id) {
                    let e = s.units.entry(unit).or_insert(index);
                    *e = (*e).max(index);
                }
            } else {
                out.extend_from_slice(whole);
            }
            slot += 1;
        }
        drop(guard);
        self.locate(unit, index, term, locs);
        Ok(Some(out))
    }

    /// Writes what [`NoteBlobs::take_out`] took out since the last call,
    /// and syncs the file when `sync`.
    ///
    /// # Errors
    /// The write or the sync failed.
    pub fn persist(&self, sync: bool) -> io::Result<()> {
        self.write_out()?;
        if sync { self.sync() } else { Ok(()) }
    }

    /// Writes what [`NoteBlobs::take_out`] took out since the last call
    /// (before the log's write that refers to it).
    ///
    /// # Errors
    /// The write failed.
    pub fn write_out(&self) -> io::Result<()> {
        match lock(&self.active).as_mut() {
            Some(a) => self.write_pending(a, false),
            None => Ok(()),
        }
    }

    /// Syncs what was written (alongside the log's own sync): everything
    /// written before the call is durable when it returns. The file is
    /// synced outside the lock, so writes go on meanwhile; several syncs
    /// may run at once (a log that overlaps its syncs). A call with nothing
    /// new to sync returns at once only when a finished sync covers the
    /// file's last write; while the sync covering it still runs, the call
    /// waits for it. A file that rolled was synced when it rolled.
    ///
    /// # Errors
    /// The sync failed.
    pub fn sync(&self) -> io::Result<()> {
        let (file, gate) = match lock(&self.active).as_ref() {
            Some(a) => (Arc::clone(&a.file), Arc::clone(&a.gate)),
            None => return Ok(()),
        };
        // macOS: written with O_DSYNC; the log's full sync flushes the
        // drive (module docs).
        gate.sync_with(|| self.sync_file(&file, false))
    }

    /// Whether `loc` lies where a crash cut the newest file's unsynced
    /// tail (see the module docs).
    fn torn(&self, loc: &BlobLoc) -> bool {
        self.tail
            .is_some_and(|(id, end)| id == loc.file && loc.at + u64::from(loc.len) > end)
    }

    /// Puts the notes `data` refers to back (entry `index` of `unit`, term
    /// `term`, as the log store read it); `None` when it refers to none.
    ///
    /// # Errors
    /// A blob file is gone, or a note doesn't match its checksum.
    pub fn put_back(
        &self,
        unit: u64,
        index: u64,
        term: u64,
        data: &[u8],
    ) -> io::Result<Option<Vec<u8>>> {
        // Quick look: a payload without a reference has no BLOB code at an
        // op start; only a split tells for sure, so split when it might.
        if !data.contains(&BLOB) {
            return Ok(None);
        }
        let Ok(ops) = payload::split(data) else {
            return Ok(None);
        };
        if !ops.iter().any(|(c, ..)| *c == BLOB) {
            return Ok(None);
        }
        let mut out = Vec::with_capacity(data.len() + 64);
        out.push(FORMAT);
        let mut locs = Vec::new();
        let mut slot = 0u32;
        for (code, whole, body) in ops {
            match code {
                NOTE => {
                    out.extend_from_slice(whole);
                    slot += 1;
                }
                BLOB => {
                    if body.len() != REF_LEN {
                        return Err(corrupt(format!(
                            "log entry {index} of unit {unit}: malformed note reference"
                        )));
                    }
                    let loc = BlobLoc {
                        file: u64_at(body, 0),
                        at: u64_at(body, 8),
                        len: u32_at(body, 16),
                    };
                    if self.torn(&loc) {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!(
                                "log entry {index} of unit {unit}: its note was in the unsynced \
                                 tail of blob file {} when the node stopped",
                                loc.file
                            ),
                        ));
                    }
                    let f = self.file(loc.file).ok_or_else(|| {
                        corrupt(format!(
                            "log entry {index} of unit {unit}: note blob file {} is gone",
                            loc.file
                        ))
                    })?;
                    let mut note = vec![0u8; loc.len as usize];
                    f.read_exact_at(&mut note, loc.at).map_err(|e| {
                        corrupt(format!(
                            "log entry {index} of unit {unit}: blob file {} at {}: {e}",
                            loc.file, loc.at
                        ))
                    })?;
                    if crc32(&note) != u32_at(body, 20) {
                        return Err(corrupt(format!(
                            "log entry {index} of unit {unit}: note in blob file {} at {} \
                             doesn't match its checksum",
                            loc.file, loc.at
                        )));
                    }
                    payload::push_op(&mut out, NOTE, &note);
                    locs.push((slot, loc));
                    slot += 1;
                }
                _ => out.extend_from_slice(whole),
            }
        }
        self.locate(unit, index, term, locs);
        Ok(Some(out))
    }

    fn locate(&self, unit: u64, index: u64, term: u64, locs: Vec<(u32, BlobLoc)>) {
        if locs.is_empty() {
            return;
        }
        let mut l = lock(&self.located);
        l.insert((unit, index), (term, locs));
        while l.len() > LOCATED_MAX {
            l.pop_first();
        }
    }

    /// The (slot, location) of the notes of entry `index` of `unit` that
    /// this node keeps in blob files, for its apply step: empty when the
    /// entry wasn't taken out here (or with another term). Forgets every
    /// location of `unit` up to `index` (entries apply in order).
    pub fn take_located(&self, unit: u64, index: u64, term: u64) -> Vec<(u32, BlobLoc)> {
        let mut l = lock(&self.located);
        let mut got = Vec::new();
        let keys: Vec<(u64, u64)> = l
            .range((unit, 0)..=(unit, index))
            .map(|(k, _)| *k)
            .collect();
        for k in keys {
            if let Some((t, locs)) = l.remove(&k)
                && k.1 == index
                && t == term
            {
                got = locs;
            }
        }
        got
    }

    /// Removes the blob files nothing needs any more (see the module docs):
    /// to the pool, or deleted. `held(unit)` is the first index the log
    /// still holds of `unit`. Runs at most every ten seconds; returns the
    /// files removed.
    pub fn collect(&self, held: &dyn Fn(u64) -> Option<u64>) -> usize {
        {
            let mut next = lock(&self.next_collect);
            let now = Instant::now();
            if next.is_some_and(|n| now < n) {
                return 0;
            }
            *next = Some(now + COLLECT_EVERY);
        }
        // Files freed earlier whose last reader has let go.
        let ready: Vec<Arc<BlobFile>> = {
            let mut p = lock(&self.pool);
            let (ready, held) = std::mem::take(&mut p.draining)
                .into_iter()
                .partition(|f| Arc::strong_count(f) == 1);
            p.draining = held;
            ready
        };
        for f in ready {
            self.to_pool(f);
        }
        let active = lock(&self.active).as_ref().map(|a| a.file.id);
        let grace = *lock(&self.grace);
        // The log first: a file whose entries it no longer holds gains no
        // new reference (only applying an entry makes one), so a holder
        // asked after this sees every reference such a file still has.
        let free: Vec<u64> = lock(&self.sums)
            .iter()
            .filter(|(id, s)| {
                Some(**id) != active
                    && (!s.this_run || s.sealed.is_some_and(|t| t.elapsed() >= grace))
                    && s.units
                        .iter()
                        .all(|(u, max)| held(*u).is_none_or(|first| first > *max))
            })
            .map(|(id, _)| *id)
            .collect();
        if free.is_empty() {
            return 0;
        }
        let holder = lock(&self.holder).as_ref().and_then(Weak::upgrade);
        let in_use = holder.map(|h| h.in_use());
        let mut gone = 0;
        for id in free {
            let keep = match &in_use {
                Some(u) => u.contains(&id),
                None => lock(&self.sums).get(&id).is_none_or(|s| !s.this_run),
            };
            if keep {
                continue;
            }
            let tagged = lock(&self.sums).remove(&id).is_some_and(|s| s.tagged);
            let file = self
                .files
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&id);
            let _ = fs::remove_file(self.dir.join(sum_name(id)));
            match file {
                // A reader (a fetch) still holds it: rewriting it now would
                // change the bytes under the reader. Pooled once it lets go.
                Some(f) if tagged && Arc::strong_count(&f) > 1 => lock(&self.pool).draining.push(f),
                Some(f) if tagged => self.to_pool(f),
                _ => {
                    let _ = fs::remove_file(self.dir.join(blob_name(id)));
                }
            }
            gone += 1;
        }
        gone
    }

    /// Puts a freed file nothing holds open any more in the pool, or
    /// deletes it when the pool is full or the file too small to be worth
    /// writing again.
    fn to_pool(&self, file: Arc<BlobFile>) {
        let id = file.id;
        let size = file.file.file().metadata().map_or(0, |m| m.len());
        drop(file);
        let max = lock(&self.pool_cfg).max_files;
        let path = self.dir.join(blob_name(id));
        let mut p = lock(&self.pool);
        if p.files.len() < max
            && size >= self.roll_bytes / 2
            && fs::rename(&path, self.dir.join(pool_name(id))).is_ok()
        {
            p.files.push((id, size));
        } else {
            drop(p);
            let _ = fs::remove_file(&path);
        }
    }

    /// Milliseconds since `epoch`.
    fn since_epoch(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// No note has been taken out for a while (the pool writer's turn).
    fn idle(&self) -> bool {
        let last = self.last_take.load(Ordering::Relaxed);
        let idle_ms = u64::try_from(self.idle_after.as_millis()).unwrap_or(u64::MAX);
        last == 0 || self.since_epoch().saturating_sub(last) >= idle_ms
    }

    /// The pool file to write ahead next, if the pool wants one: its id,
    /// reserved, and the file opened.
    fn start_fill(&self) -> Option<(u64, File)> {
        let cfg = *lock(&self.pool_cfg);
        {
            let mut p = lock(&self.pool);
            if p.filling || p.files.len() >= cfg.ahead_files.min(cfg.max_files) {
                return None;
            }
            p.filling = true;
        }
        let id = self.take_id();
        match OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(self.dir.join(pool_tmp_name(id)))
        {
            Ok(f) => Some((id, f)),
            Err(e) => {
                lock(&self.pool).filling = false;
                tracing::warn!(error = %e, "note blobs: a pool file couldn't be created");
                None
            }
        }
    }

    /// Finishes pool file `id`, written ahead to `len` bytes: synced, then
    /// named a pool file.
    fn end_fill(&self, id: u64, f: &File, len: u64) -> io::Result<()> {
        let r = (|| {
            if self.sync == SyncMode::Full && !super::syncs_simulated() {
                f.sync_data()?;
            }
            fs::rename(
                self.dir.join(pool_tmp_name(id)),
                self.dir.join(pool_name(id)),
            )
        })();
        let mut p = lock(&self.pool);
        p.filling = false;
        match r {
            Ok(()) => {
                p.files.push((id, len));
                Ok(())
            }
            Err(e) => {
                drop(p);
                let _ = fs::remove_file(self.dir.join(pool_tmp_name(id)));
                Err(e)
            }
        }
    }

    /// Drops pool file `id`, part written (the blobs went away, or a write
    /// failed).
    fn abandon_fill(&self, id: u64) {
        let _ = fs::remove_file(self.dir.join(pool_tmp_name(id)));
        lock(&self.pool).filling = false;
    }

    /// How long pool files are written ahead: a file's length at roll,
    /// plus a sealed file's header page.
    fn fill_bytes(&self) -> u64 {
        self.roll_bytes + if self.keyring.is_some() { PAGE_LEN } else { 0 }
    }

    /// Bytes in blob files and their summaries (tests, figures); not the
    /// pool's ([`NoteBlobs::pool_files`]). A file written again counts
    /// whole, earlier life included.
    #[must_use]
    pub fn disk_bytes(&self) -> u64 {
        fs::read_dir(&self.dir)
            .map(|rd| {
                rd.flatten()
                    .filter(|e| {
                        let n = e.file_name();
                        let n = n.to_string_lossy();
                        n.ends_with(".blob") || n.ends_with(".sum")
                    })
                    .filter_map(|e| e.metadata().ok())
                    .map(|m| m.len())
                    .sum()
            })
            .unwrap_or(0)
    }

    /// The ids of the blob files there are (tests).
    #[must_use]
    pub fn file_ids(&self) -> Vec<u64> {
        self.files
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .copied()
            .collect()
    }
}

/// The pool writer (a thread of its own, [`NoteBlobs::set_pool`]): while
/// no note has been taken out for a while, writes pool files of zeros, a
/// piece at a time, until the pool holds its files to write ahead. Pauses
/// (keeping the part written) while notes are taken out; ends when the
/// blobs go away.
///
/// It writes like the node's other background writers (SE2121): through a
/// [`sprig_common::diskpace::Pacer`] at most at the configured pace and
/// within the process's background-write budget, syncing each piece after
/// letting a running Raft log sync end, and slowing down when the log's
/// syncs are delayed. Before, a whole 64 MiB file went to the disk at its
/// one sync: on a fresh node (2 GiB written ahead at 32 MiB/s, about a
/// minute) every Raft log sync queued behind 64 MiB every 2 s, and a node
/// joining a unit's group stalled its writers 117-147 ms every ~2 s (OCI,
/// 11 Dec 2026).
fn fill_pool(w: &Weak<NoteBlobs>, dir: &Path) {
    let zeros = vec![0u8; FILL_CHUNK];
    let mut cur: Option<(u64, File, u64)> = None;
    let mut pacer: Option<sprig_common::diskpace::Pacer> = None;
    loop {
        let Some(blobs) = w.upgrade() else {
            if let Some((id, ..)) = cur {
                let _ = fs::remove_file(dir.join(pool_tmp_name(id)));
            }
            return;
        };
        let cfg = *lock(&blobs.pool_cfg);
        let can = cfg.ahead_files > 0 && blobs.takes() && blobs.idle();
        if !can {
            // Starts again slowly after a pause.
            pacer = None;
            drop(blobs);
            std::thread::sleep(FILL_TICK);
            continue;
        }
        if cur.is_none() {
            cur = blobs.start_fill().map(|(id, file)| (id, file, 0));
            if cur.is_none() {
                drop(blobs);
                std::thread::sleep(FILL_TICK);
                continue;
            }
        }
        let Some((id, file, len)) = cur.as_mut() else {
            continue;
        };
        let synced = blobs.sync == SyncMode::Full && !super::syncs_simulated();
        let pace = pacer.get_or_insert_with(|| {
            sprig_common::diskpace::Pacer::new(
                Arc::clone(sprig_common::diskpace::log_syncs()),
                cfg.mb_per_sec.max(1) << 20,
            )
        });
        let piece =
            usize::try_from(blobs.fill_bytes() - *len).map_or(FILL_CHUNK, |l| l.min(FILL_CHUNK));
        let wrote = write_paged_raw(file, &zeros[..piece], *len).and_then(|()| {
            if !synced {
                return Ok(());
            }
            // Each piece synced on its own (a STEP), after a running log
            // sync: no piece queues ahead of the log's next sync.
            pace.yield_to_log();
            let began = Instant::now();
            file.sync_data()?;
            pace.stepped(began.elapsed());
            Ok(())
        });
        if let Err(e) = wrote {
            tracing::warn!(error = %e, "note blobs: writing a pool file ahead failed");
            blobs.abandon_fill(*id);
            cur = None;
            drop(blobs);
            std::thread::sleep(FILL_TICK * 20);
            continue;
        }
        *len += piece as u64;
        if *len >= blobs.fill_bytes() {
            let (id, file, len) = (*id, &*file, *len);
            if let Err(e) = blobs.end_fill(id, file, len) {
                tracing::warn!(error = %e, "note blobs: a pool file written ahead couldn't be kept");
            }
            cur = None;
        }
        drop(blobs);
        // The pace (and the background-write budget): the next piece no
        // sooner than the rate allows.
        pace.wait(piece);
    }
}

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod reuse_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::Payload;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("sprig-blobs-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn pick(n: &[u8]) -> bool {
        n.first() == Some(&b'K')
    }

    fn entry(notes: &[&[u8]]) -> Vec<u8> {
        let mut p = Payload::new();
        p.put(crate::store::Cf::Data, b"k", b"v");
        for n in notes {
            p.note(n);
        }
        p.into_bytes()
    }

    /// Notes go out and come back byte for byte; small and unpicked notes
    /// stay; locations are found once; a reopened store reads them too.
    #[test]
    fn notes_go_out_and_come_back() {
        let d = dir("round");
        let b = NoteBlobs::open(&d, SyncMode::Off, pick, true).unwrap();
        let a = [b'K'; 1000];
        let small = [b'K'; 10];
        let other = [b'x'; 2000];
        let data = entry(&[&a, &small, &other, &[b'K'; 3000]]);
        let stored = b.take_out(5, 9, 2, &data).unwrap().unwrap();
        assert!(
            stored.len() < 2200,
            "only the two picked notes left: {}",
            stored.len()
        );
        assert!(
            payload::notes(&stored).is_err(),
            "readers refuse references"
        );
        b.persist(true).unwrap();
        let locs = b.take_located(5, 9, 2);
        assert_eq!(locs.iter().map(|l| l.0).collect::<Vec<_>>(), [0, 3]);
        assert!(b.take_located(5, 9, 2).is_empty(), "taken once");
        let back = b.put_back(5, 9, 2, &stored).unwrap().unwrap();
        assert_eq!(back, data);
        assert_eq!(b.take_located(5, 9, 3), Vec::new(), "another term: nothing");
        assert_eq!(
            b.put_back(5, 9, 2, &data).unwrap(),
            None,
            "nothing to put back"
        );
        // The note's bytes are where the location says.
        let mut buf = vec![0u8; 1000];
        b.file(locs[0].1.file)
            .unwrap()
            .read_exact_at(&mut buf, locs[0].1.at)
            .unwrap();
        assert_eq!(buf, a);
        drop(b);
        let b = NoteBlobs::open(&d, SyncMode::Off, pick, true).unwrap();
        assert_eq!(b.put_back(5, 9, 2, &stored).unwrap().unwrap(), data);
        assert_eq!(b.take_located(5, 9, 2).len(), 2);
        // A damaged note is refused, never handed out.
        let f = OpenOptions::new()
            .write(true)
            .open(d.join(blob_name(locs[0].1.file)))
            .unwrap();
        f.write_all_at(b"Z", locs[0].1.at + 5).unwrap();
        let b = NoteBlobs::open(&d, SyncMode::Off, pick, true).unwrap();
        assert_eq!(
            b.put_back(5, 9, 2, &stored).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof,
            "a damaged record in the newest file's tail: cut there"
        );
        // A damaged note in a file that isn't the newest is corruption.
        b.take_out(5, 10, 2, &entry(&[&a])).unwrap();
        b.persist(true).unwrap();
        drop(b);
        let b = NoteBlobs::open(&d, SyncMode::Off, pick, true).unwrap();
        assert_eq!(
            b.put_back(5, 9, 2, &stored).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let _ = fs::remove_dir_all(&d);
    }

    /// On an encrypted node (SE2070) a blob file is sealed with the node
    /// key, its records from the second page on: no note's bytes are on
    /// disk in the clear, notes come back byte for byte after a reopen,
    /// and the files don't open without the keyring.
    #[test]
    fn sealed_blob_files_hold_no_plaintext() {
        let d = dir("sealed");
        let kek =
            crate::crypt::LocalKek::from_secret(&crate::crypt::Secret::new([3; 32]), "t").unwrap();
        let ring = Keyring::in_memory(Arc::new(kek)).unwrap();
        let open = || NoteBlobs::open_sealed(&d, SyncMode::Off, pick, true, Some(ring.clone()));
        let b = open().unwrap();
        let mut a = b"K-MARKER-blob-0123456789abcdef-".repeat(40);
        a.truncate(1000);
        let data = entry(&[&a]);
        let stored = b.take_out(5, 9, 2, &data).unwrap().unwrap();
        b.persist(true).unwrap();
        let locs = b.take_located(5, 9, 2);
        assert_eq!(locs[0].1.at, HEAD as u64, "plaintext offsets");
        assert_eq!(b.put_back(5, 9, 2, &stored).unwrap().unwrap(), data);
        drop(b);
        let raw = fs::read(d.join(blob_name(locs[0].1.file))).unwrap();
        assert_eq!(&raw[..7], b"SPRENC1", "a sealed header");
        assert_eq!(raw.len() as u64, PAGE_LEN + (HEAD + 1000) as u64);
        assert!(
            !raw.windows(16).any(|w| w == &a[2..18]),
            "a note's bytes in the clear"
        );
        let b = open().unwrap();
        assert_eq!(b.put_back(5, 9, 2, &stored).unwrap().unwrap(), data);
        assert_eq!(b.tail, Some((locs[0].1.file, (HEAD + 1000) as u64)));
        drop(b);
        assert!(
            NoteBlobs::open(&d, SyncMode::Off, pick, true).is_err(),
            "sealed files need the keyring"
        );
        // The newest file's header page torn in a crash: no notes in it.
        let p = d.join(blob_name(locs[0].1.file));
        let mut raw = fs::read(&p).unwrap();
        raw[20] ^= 1;
        fs::write(&p, &raw).unwrap();
        let b = open().unwrap();
        assert_eq!(
            b.put_back(5, 9, 2, &stored).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        let _ = fs::remove_dir_all(&d);
    }

    /// Two overlapped syncs of the blob file (a log that overlaps its
    /// syncs runs one beside each of the log's): the second finds nothing
    /// new to sync while the first, which covers the note, still runs. It
    /// waits for the first instead of reporting the note durable.
    #[test]
    fn a_sync_waits_for_the_running_sync_that_covers_its_note() {
        use std::sync::mpsc;
        let d = dir("overlap");
        let b = NoteBlobs::open(&d, SyncMode::Off, pick, true).unwrap();
        b.take_out(5, 9, 2, &entry(&[&[b'K'; 1000]]))
            .unwrap()
            .unwrap();
        b.write_out().unwrap();
        let (began_tx, began) = mpsc::channel::<()>();
        let (finish, finish_rx) = mpsc::channel::<()>();
        let finish_rx = Mutex::new(finish_rx);
        let first = AtomicBool::new(true);
        *lock(&b.sync_hook) = Some(Arc::new(move || {
            // The first sync is the slow one.
            if first.swap(false, Ordering::AcqRel) {
                began_tx.send(()).unwrap();
                lock(&finish_rx).recv().unwrap();
            }
        }));
        let returned = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| b.sync().unwrap());
            began.recv().unwrap();
            s.spawn(|| {
                b.sync().unwrap();
                returned.store(true, Ordering::Release);
            });
            std::thread::sleep(Duration::from_millis(150));
            assert!(
                !returned.load(Ordering::Acquire),
                "a sync returned while the sync covering the note was still running"
            );
            finish.send(()).unwrap();
        });
        assert!(returned.load(Ordering::Acquire));
        // A later note needs a sync of its own, which doesn't wait.
        b.take_out(5, 10, 2, &entry(&[&[b'K'; 1000]]))
            .unwrap()
            .unwrap();
        b.persist(true).unwrap();
        let _ = fs::remove_dir_all(&d);
    }

    struct Holds(Mutex<BTreeSet<u64>>);

    impl BlobHolder for Holds {
        fn in_use(&self) -> BTreeSet<u64> {
            lock(&self.0).clone()
        }
    }

    /// Files roll; a file goes only when the log holds none of its entries
    /// and no holder refers to it; the active file stays; before a holder
    /// registers, only this run's files may go.
    #[test]
    fn files_go_when_nothing_needs_them() {
        let d = dir("collect");
        let note = vec![b'K'; 1 << 20];
        let fill = |b: &NoteBlobs, from: u64, to: u64| {
            for i in from..=to {
                b.take_out(7, i, 1, &entry(&[&note])).unwrap().unwrap();
                b.persist(true).unwrap();
            }
        };
        let again = |b: &NoteBlobs| *lock(&b.next_collect) = None;
        let b = NoteBlobs::open(&d, SyncMode::Off, pick, true).unwrap();
        fill(&b, 1, 200);
        // Just finished: kept for a while whatever the log holds.
        assert_eq!(b.collect(&|_| None), 0);
        *lock(&b.grace) = Duration::ZERO;
        again(&b);
        let ids = b.file_ids();
        assert!(ids.len() >= 3, "rolled: {ids:?}");
        // The log holds every entry: nothing goes.
        assert_eq!(b.collect(&|_| Some(1)), 0);
        // It holds entries from 100 on: files of older entries only go.
        again(&b);
        assert!(b.collect(&|_| Some(100)) >= 1);
        assert!(b.file_ids().len() >= 2);
        // It holds none: every file but the active one goes.
        again(&b);
        b.collect(&|_| None);
        let last1 = *ids.last().unwrap();
        assert_eq!(b.file_ids(), vec![last1]);
        drop(b);
        let b = NoteBlobs::open(&d, SyncMode::Off, pick, true).unwrap();
        *lock(&b.grace) = Duration::ZERO;
        fill(&b, 201, 300);
        again(&b);
        b.collect(&|_| None);
        let now = b.file_ids();
        assert!(
            now.contains(&last1),
            "an earlier run's file stays without a holder"
        );
        assert_eq!(
            now.len(),
            2,
            "this run's files went but the active one: {now:?}"
        );
        // A holder that refers to it keeps it; once it doesn't, it goes.
        let holds = Arc::new(Holds(Mutex::new(BTreeSet::from([last1]))));
        let h: Arc<dyn BlobHolder> = holds.clone();
        b.set_holder(Arc::downgrade(&h));
        assert!(b.has_holder());
        again(&b);
        b.collect(&|_| None);
        assert!(b.file_ids().contains(&last1), "held");
        lock(&holds.0).clear();
        again(&b);
        b.collect(&|_| None);
        assert_eq!(b.file_ids().len(), 1, "only the active file is left");
        assert!(!b.file_ids().contains(&last1));
        let _ = fs::remove_dir_all(&d);
    }
}
