//! The change log: every unit's committed changes, written by an apply
//! observer as segment files beside the store, read by change consumers
//! (MongoDB change streams first).
//!
//! ```text
//! <dir>/manifest.json                  what is durable, per unit
//! <dir>/u<unit, 20 digits>/<first entry index, 20 digits>.chg
//! ```
//!
//! **Writing.** On the apply step the observer turns each log entry's
//! versioned puts of primary records and metadata (key kinds `P` and `M`,
//! not engine bookkeeping) into [`Change`] records, in the entry's order,
//! and appends them to the unit's active segment, unsynced. The commit
//! log is the change log's write-ahead log: the flusher syncs the
//! segments, writes the manifest (lengths and each unit's last entry) and
//! then raises the engine's log floor `changes` for each unit, so the log
//! keeps every entry the files may lack. After a crash the segments are
//! cut back to the manifest, records of entries the commit log no longer
//! has are cut too, and the engine replays from the floor: the same
//! entries give the same records. Followers of a replicated unit run the
//! same observer on the same entries, so every replica writes the same
//! change log; a unit snapshot carries the unit's change log files.
//!
//! **Hints** ([`record::encode_hint`]) are payload notes a writer adds
//! beside a write, attached to the record of the same key.
//!
//! **Reading.** A [`Reader`] reads a unit's records after a [`Pos`], from
//! disk, in pages bounded by bytes, so a transaction of any size is never
//! held in memory. Its position is a resume token ([`Token`], version 2).
//! A reader holds MVCC versions from its position on (the engine's version
//! holds), so a consumer can read a change's before-image as the key's
//! version just below the change's commit timestamp
//! ([`ChangeLog::before_image`]).
//!
//! **Resolved timestamps.** Each unit's resolved timestamp is the highest
//! commit timestamp its change log holds (kept in the manifest; after a
//! restart that cut records back to the store, the highest of the records
//! left: the cut ones come again from the Raft log, SE2041). On one node a
//! unit's commits reach its log in timestamp order, except a commit across
//! units, whose part lands when it is resolved. A closed-timestamp entry of
//! the unit's leader (SE2006) raises it too, in memory: every commit at or
//! below it is in an earlier entry, whoever leads the unit later.
//!
//! **Late parts (SE2040).** A participant's part of a commit across units
//! can land in its unit's log after a later commit there (its finishing
//! entry comes once the anchor's commit point is durable, or from a
//! resolver or a restart's recovery much later). So the log keeps, per unit,
//! the prepare records open in it (each with the highest timestamp the log
//! held before its entry: the part comes above that) and its late records
//! (an entry whose changes came below a timestamp the log already held).
//! A reader's [`Page::frontier`] is the timestamp no change of the unit at or
//! below will still come after the reader's place: below every late record
//! ahead of it and every open prepare record's floor. The open records are
//! kept in the manifest and a unit snapshot's trailer; late records are
//! found again by the scan every segment gets when it is opened.
//!
//! **Encryption at rest** (SE2072). On an encrypted engine each segment
//! file is sealed with its unit's tenant key (positions stay plaintext
//! ones); the manifest and the units file hold no change bytes and stay
//! plain. A unit snapshot carries the records in plaintext inside the
//! process, and the receiving node seals them with its own key.
//!
//! **Retention** drops whole segments older than `retention_ms`, and the
//! oldest ones while a unit holds more than `retention_bytes`; a reader
//! whose position is below the oldest record kept gets "history lost".

pub mod feed;
pub mod merge;
pub mod record;

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, Weak};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::crypt::{SealedFile, Sealer};
use sprig_engine::keys::{self, KeyPrefix};
use sprig_engine::log::LogEntry;
use sprig_engine::{ApplyObserver, Cf, Engine, Ts, UnitId};

pub use self::record::{Change, HintOp, Pos, Token, decode_hint, encode_hint};

/// The engine's name for this log's floor.
pub const FLOOR: &str = "changes";
const MANIFEST: &str = "manifest.json";
/// Units first seen after the last manifest: `unit from` lines.
const UNITS: &str = "units.log";
/// Consumers' version holds that outlive a restart ([`ChangeLog::hold_for`]).
const HOLDS: &str = "holds.json";
const EXT: &str = "chg";
/// The most commit log a stopped unit's floor keeps above its files
/// (SE1152).
const FAILED_HOLD_BYTES: u64 = 1 << 30;

/// Settings.
#[derive(Debug, Clone)]
pub struct ChangeConfig {
    /// A unit's segment rolls past this many bytes (at an entry boundary).
    pub segment_bytes: u64,
    /// Bytes between sparse index entries.
    pub index_interval: u64,
    /// How often the flusher runs.
    pub flush_every: Duration,
    /// Rolled segments older than this go (`feed.retention_hours`; ms,
    /// negative: never).
    pub retention_ms: i64,
    /// How often retention runs.
    pub maintain_every: Duration,
    /// A unit's rolled segments go, oldest first, while its files hold
    /// more than this many bytes (0: no limit). Like a MongoDB oplog's
    /// size: without it a bulk load kept a full second copy of every row
    /// for the whole of `retention_ms`, on every replica, and every unit
    /// snapshot shipped it.
    pub retention_bytes: u64,
}

/// [`ChangeConfig::retention_bytes`]'s default: 1 GiB per unit.
pub const RETENTION_BYTES: u64 = 1 << 30;

impl Default for ChangeConfig {
    fn default() -> Self {
        Self {
            segment_bytes: 64 << 20,
            index_interval: 64 << 10,
            flush_every: Duration::from_secs(1),
            retention_ms: 168 * 3_600_000,
            maintain_every: Duration::from_secs(60),
            retention_bytes: RETENTION_BYTES,
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn io_err(what: &str, e: &io::Error) -> SprigError {
    SprigError::internal(format!("change log: {what}: {e}"))
}

/// "The change log no longer holds that place" (MongoDB's
/// `ChangeStreamHistoryLost`, 286, at the consumer).
#[must_use]
pub fn history_lost(unit: u64, pos: Pos) -> SprigError {
    SprigError::new(
        SprigCode::FeedHistoryLost,
        format!(
            "change log: unit {unit} no longer holds the changes after entry {} (retention, or a \
             gap after a restore)",
            pos.index
        ),
    )
}

/// Whether `e` is [`history_lost`].
#[must_use]
pub fn is_history_lost(e: &SprigError) -> bool {
    e.code() == Some(SprigCode::FeedHistoryLost)
}

/// Milliseconds since the Unix epoch.
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The most late records a unit keeps (SE2040); past it the two oldest
/// become one (the later index, the lower timestamp): a reader before it is
/// held a little longer, never less.
const MAX_LATE: usize = 4096;

/// The field of a unit's bookkeeping under which the engine keeps its
/// prepare records (sprig-engine `txn::shared::cross::PREPARE`): `tp:`,
/// then the anchor unit and the transaction id (u64 each, big-endian).
const PREPARE_FIELD: &[u8] = b"tp:";

/// What scanning a unit's records finds (SE2040): the highest commit
/// timestamp at or below `top` and the late records there.
#[derive(Debug, Default)]
struct LateScan {
    /// Records of entries above this are left out (they are cut).
    top: u64,
    /// The highest commit timestamp of the records seen so far.
    max: u64,
    /// The entry of the last record seen.
    entry: u64,
    late: Vec<(u64, u64)>,
}

impl LateScan {
    fn new(top: u64) -> Self {
        Self {
            top,
            ..Self::default()
        }
    }

    /// One record, in log order.
    fn record(&mut self, p: Pos, cts: u64) {
        if p.index > self.top {
            return;
        }
        if p.index != self.entry {
            self.entry = p.index;
            if cts < self.max {
                push_late(&mut self.late, p.index, cts);
            }
        }
        self.max = self.max.max(cts);
    }
}

/// Adds a late record (index ascending), merging the two oldest past
/// [`MAX_LATE`].
fn push_late(late: &mut Vec<(u64, u64)>, index: u64, cts: u64) {
    late.push((index, cts));
    if late.len() > MAX_LATE {
        let (_, a) = late.remove(0);
        late[0].1 = late[0].1.min(a);
    }
}

/// One segment file.
#[derive(Debug)]
struct Seg {
    /// The first entry it may hold (its name).
    base: u64,
    path: PathBuf,
    file: Arc<SealedFile>,
    len: u64,
    synced: u64,
    created_ms: i64,
    /// Sparse index: a record's place and its file position.
    index: Vec<(Pos, u64)>,
    since: u64,
}

impl Seg {
    fn name(base: u64) -> String {
        format!("{base:020}.{EXT}")
    }

    fn create(dir: &Path, base: u64, seal: &Sealer) -> io::Result<Seg> {
        fs::create_dir_all(dir)?;
        let path = dir.join(Self::name(base));
        let file = seal.create(&path)?;
        Ok(Seg {
            base,
            path,
            file: Arc::new(file),
            len: 0,
            synced: 0,
            created_ms: now_ms(),
            index: Vec::new(),
            since: u64::MAX,
        })
    }

    /// Opens a listed segment, cut back to `len`, and rebuilds its index
    /// (a torn record at the end is cut too); its records go through
    /// `seen` (SE2040).
    fn open(
        path: &Path,
        base: u64,
        len: u64,
        created_ms: i64,
        interval: u64,
        seen: &mut LateScan,
        seal: &Sealer,
    ) -> io::Result<Seg> {
        let file = seal.open_rw(path)?;
        let have = file.len()?;
        let len = len.min(have);
        if have != len {
            file.set_len(len)?;
        }
        let mut index = Vec::new();
        let mut since = u64::MAX;
        let ok_to = scan(&file, 0, len, |p, cts, at, n| {
            seen.record(p, cts);
            if since >= interval {
                index.push((p, at));
                since = 0;
            }
            since = since.saturating_add(n);
            true
        })?;
        if ok_to < len {
            file.set_len(ok_to)?;
        }
        Ok(Seg {
            base,
            path: path.to_path_buf(),
            file: Arc::new(file),
            len: ok_to,
            synced: ok_to,
            created_ms,
            index,
            since,
        })
    }

    /// The file position of the first record after `after` (or the end).
    fn seek(&self, after: Pos) -> io::Result<u64> {
        let start = match self.index.partition_point(|(p, _)| *p <= after) {
            0 => 0,
            i => self.index[i - 1].1,
        };
        scan(&self.file, start, self.len, |p, _, _, _| p <= after)
    }

    /// Cuts every record of an entry above `top`.
    fn cut_above(&mut self, top: u64) -> io::Result<()> {
        if let Some(at) = self.cut_mem(top)? {
            self.file.set_len(at)?;
        }
        Ok(())
    }

    /// [`Seg::cut_above`] in memory only: the file keeps its bytes until
    /// the caller cuts it to the length returned (`None`: nothing to cut).
    /// A change log that opens records its cuts in its manifest first
    /// (SE2161).
    fn cut_mem(&mut self, top: u64) -> io::Result<Option<u64>> {
        let at = self.seek(Pos::after_entry(top))?;
        if at >= self.len {
            return Ok(None);
        }
        self.len = at;
        self.synced = self.synced.min(at);
        self.index.retain(|(_, p)| *p < at);
        Ok(Some(at))
    }
}

/// Reads records from `from` to `to`, calling `f(pos, commit timestamp,
/// file position, record bytes)` until it returns false. Returns where it stopped: at the
/// record `f` refused, at a torn or damaged record, or at `to`.
fn scan(
    file: &SealedFile,
    from: u64,
    to: u64,
    mut f: impl FnMut(Pos, u64, u64, u64) -> bool,
) -> io::Result<u64> {
    let mut at = from;
    let mut buf: Vec<u8> = Vec::new();
    let mut buf_at = from;
    let load = |buf: &mut Vec<u8>, buf_at: &mut u64, at: u64, n: usize| -> io::Result<()> {
        if at >= *buf_at && at + n as u64 <= *buf_at + buf.len() as u64 {
            return Ok(());
        }
        let want = usize::try_from((to - at).min((n.max(256 << 10)) as u64)).unwrap_or(n);
        buf.resize(want, 0);
        file.read_exact_at(buf, at)?;
        *buf_at = at;
        Ok(())
    };
    loop {
        if at + record::HEAD as u64 > to {
            return Ok(at);
        }
        load(&mut buf, &mut buf_at, at, record::HEAD)?;
        let o = usize::try_from(at - buf_at).unwrap_or(0);
        let Some((len, crc)) = record::parse_head(&buf[o..]) else {
            return Ok(at);
        };
        let n = record::HEAD + len;
        if at + n as u64 > to {
            return Ok(at);
        }
        load(&mut buf, &mut buf_at, at, n)?;
        let o = usize::try_from(at - buf_at).unwrap_or(0);
        let body = &buf[o + record::HEAD..o + n];
        if !record::crc_ok(body, crc) {
            return Ok(at);
        }
        let Some((p, cts)) = record::peek(body) else {
            return Ok(at);
        };
        if !f(p, cts, at, n as u64) {
            return Ok(at);
        }
        at += n as u64;
    }
}

/// One unit's change log.
#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)] // independent flags of one unit
struct UnitState {
    dir: PathBuf,
    /// How its segment files are sealed (its tenant's key, SE2072).
    seal: Sealer,
    segs: Vec<Seg>,
    /// The last entry seen (with or without records).
    applied: u64,
    /// The highest commit timestamp held (the resolved timestamp).
    max_cts: u64,
    /// The highest closed timestamp of the entries seen since the log
    /// opened (SE2006): no commit of the unit at or below it comes after
    /// them. Not kept across restarts (the next closing entry brings it).
    closed: u64,
    /// Readers asking for places below this get "history lost".
    lost_before: u64,
    dirty: bool,
    /// A write failed: nothing more is taken until a restart replays.
    failed: bool,
    /// The engine holds a floor for this unit.
    floored: bool,
    /// First seen since the log opened (not in the manifest).
    fresh: bool,
    /// Prepare records of commits across units open in the log through
    /// `applied` (SE2040): (anchor, transaction) to its floor, the highest
    /// timestamp the log held before the record's entry (the transaction's
    /// part here lands later, above it). 0: not known (taken from the store
    /// at open), which holds readers until it is resolved.
    open: BTreeMap<(u64, u64), u64>,
    /// Late records through `applied` (SE2040): (entry, its commit
    /// timestamp), by entry.
    late: Vec<(u64, u64)>,
}

impl UnitState {
    fn new(dir: PathBuf, seal: Sealer) -> Self {
        Self {
            dir,
            seal,
            segs: Vec::new(),
            applied: 0,
            max_cts: 0,
            closed: 0,
            lost_before: 0,
            dirty: true,
            failed: false,
            floored: false,
            fresh: true,
            open: BTreeMap::new(),
            late: Vec::new(),
        }
    }

    /// The highest timestamp the log holds: its records' and closes'.
    fn top_ts(&self) -> u64 {
        self.max_cts.max(self.closed)
    }

    /// Folds what entry `e` of `unit` does to the unit's prepare records
    /// in (before its changes are appended).
    fn note_prepares(&mut self, unit: u64, e: &LogEntry) {
        let tp = keys::unit_meta_key(unit, PREPARE_FIELD);
        let id = |key: &[u8]| -> Option<(u64, u64)> {
            let rest = key.strip_prefix(tp.as_slice())?;
            if rest.len() != 16 {
                return None;
            }
            let be = |b: &[u8]| u64::from_be_bytes(b.try_into().unwrap_or([0; 8]));
            Some((be(&rest[..8]), be(&rest[8..])))
        };
        let floor = self.top_ts();
        let data_cf = Cf::Data.code();
        let open = &mut self.open;
        walk_payload(&e.data, |op| match op {
            PayloadOp::Put(cf, key, _) if cf == data_cf => {
                if let Some(k) = id(key) {
                    open.entry(k).or_insert(floor);
                }
            }
            PayloadOp::Delete(cf, key) if cf == data_cf => {
                if let Some(k) = id(key) {
                    open.remove(&k);
                }
            }
            PayloadOp::DeleteRange(cf, start, end) if cf == data_cf && !open.is_empty() => {
                open.retain(|(a, t), _| {
                    let mut k = tp.clone();
                    k.extend_from_slice(&a.to_be_bytes());
                    k.extend_from_slice(&t.to_be_bytes());
                    k.as_slice() < start || k.as_slice() >= end
                });
            }
            _ => {}
        });
    }
}

/// The prepare records of `unit` the engine's store holds now (SE2040).
fn stored_prepares(engine: &Engine, unit: u64) -> Result<Vec<(u64, u64)>> {
    let tp = keys::unit_meta_key(unit, PREPARE_FIELD);
    let r = keys::KeyRange::prefix(&tp);
    let store = engine.store();
    let mut it = store.iter(Cf::Data, sprig_engine::store::IterOpts::range(&r));
    it.seek(&r.start);
    let mut out = Vec::new();
    while it.valid() {
        if let Some(rest) = it.key().strip_prefix(tp.as_slice())
            && rest.len() == 16
        {
            let be = |b: &[u8]| u64::from_be_bytes(b.try_into().unwrap_or([0; 8]));
            out.push((be(&rest[..8]), be(&rest[8..])));
        }
        it.next();
    }
    it.status()?.expect_ready()?;
    Ok(out)
}

type Unit = Arc<Mutex<UnitState>>;

struct Inner {
    engine: Engine,
    dir: PathBuf,
    cfg: ChangeConfig,
    units: RwLock<HashMap<u64, Unit>>,
    /// Each unit's last entry seen, for waiting readers.
    watches: Mutex<HashMap<u64, tokio::sync::watch::Sender<u64>>>,
    flushing: Mutex<()>,
    units_file: Mutex<()>,
    holds: Mutex<Holds>,
    /// The next flush writes the manifest even with nothing dirty (a unit
    /// was forgotten, SE2227).
    rewrite: std::sync::atomic::AtomicBool,
}

/// Durable consumers' version holds: by name, the commit timestamp whose
/// changes (and later) still need their before-images, and when it was
/// set. The engine holds versions from the lowest.
#[derive(Debug, Default)]
struct Holds {
    by: BTreeMap<String, (u64, i64)>,
    held: Option<u64>,
    written_ms: i64,
}

impl Holds {
    /// Reads the file, leaving out holds not renewed within `keep_ms`.
    fn load(dir: &Path, keep_ms: i64) -> Self {
        let now = now_ms();
        let by: BTreeMap<String, (u64, i64)> = fs::read(dir.join(HOLDS))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        Self {
            by: by
                .into_iter()
                .filter(|(_, (_, at))| now.saturating_sub(*at) < keep_ms)
                .collect(),
            held: None,
            written_ms: 0,
        }
    }

    /// Moves the engine's hold to the lowest timestamp kept.
    fn apply(&mut self, engine: &Engine) {
        let want = self.by.values().map(|(c, _)| c.saturating_sub(1)).min();
        if want == self.held {
            return;
        }
        let sh = engine.txn_shared();
        if let Some(w) = want {
            sh.hold_versions(Ts(w));
        }
        if let Some(old) = self.held {
            sh.release_versions(Ts(old));
        }
        self.held = want;
    }

    fn write(&mut self, dir: &Path) {
        let tmp = dir.join(format!("{HOLDS}.tmp"));
        let ok = serde_json::to_vec(&self.by).ok().is_some_and(|b| {
            fs::write(&tmp, b).is_ok() && fs::rename(&tmp, dir.join(HOLDS)).is_ok()
        });
        if ok {
            self.written_ms = now_ms();
        } else {
            tracing::warn!("change log: consumers' version holds not written");
        }
    }
}

/// The node's change log. Cheap to clone.
#[derive(Clone)]
pub struct ChangeLog {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ChangeLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChangeLog")
            .field("dir", &self.inner.dir)
            .finish_non_exhaustive()
    }
}

/// What the manifest keeps of a unit.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct UnitMeta {
    applied: u64,
    max_cts: u64,
    #[serde(default)]
    lost_before: u64,
    segs: Vec<SegMeta>,
    /// The prepare records open through `applied`: (anchor, transaction,
    /// floor) (SE2040). `None`: a manifest written before they were kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open: Option<Vec<(u64, u64, u64)>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SegMeta {
    base: u64,
    len: u64,
    created_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct Manifest {
    version: u32,
    units: BTreeMap<u64, UnitMeta>,
}

fn read_manifest(dir: &Path) -> Result<Option<Manifest>> {
    match fs::read(dir.join(MANIFEST)) {
        Ok(b) => serde_json::from_slice(&b)
            .map(Some)
            .map_err(|e| SprigError::internal(format!("change log: manifest is corrupt: {e}"))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_err("read manifest", &e)),
    }
}

fn sync_dir(p: &Path) -> io::Result<()> {
    match File::open(p) {
        Ok(f) => f.sync_all(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn write_manifest(dir: &Path, m: &Manifest) -> Result<()> {
    let tmp = dir.join(format!("{MANIFEST}.tmp"));
    let body = serde_json::to_vec(m)
        .map_err(|e| SprigError::internal(format!("change log: manifest: {e}")))?;
    {
        let mut f = File::create(&tmp).map_err(|e| io_err("write manifest", &e))?;
        f.write_all(&body)
            .and_then(|()| f.sync_all())
            .map_err(|e| io_err("write manifest", &e))?;
    }
    fs::rename(&tmp, dir.join(MANIFEST)).map_err(|e| io_err("write manifest", &e))?;
    sync_dir(dir).map_err(|e| io_err("sync dir", &e))
}

fn unit_dir(dir: &Path, unit: u64) -> PathBuf {
    dir.join(format!("u{unit:020}"))
}

/// One operation of a log payload (`sprig_engine::log::payload`'s
/// format), borrowed.
enum PayloadOp<'a> {
    Put(u8, &'a [u8], &'a [u8]),
    Delete(u8, &'a [u8]),
    DeleteRange(u8, &'a [u8], &'a [u8]),
    Note(&'a [u8]),
}

/// Walks a payload's operations without copying; false when malformed.
fn walk_payload<'a>(data: &'a [u8], mut f: impl FnMut(PayloadOp<'a>)) -> bool {
    fn varint(b: &[u8], at: &mut usize) -> Option<usize> {
        let mut v = 0usize;
        for shift in (0..64).step_by(7) {
            let x = *b.get(*at)?;
            *at += 1;
            v |= usize::from(x & 0x7F) << shift;
            if x < 0x80 {
                return Some(v);
            }
        }
        None
    }
    fn slice<'a>(b: &'a [u8], at: &mut usize) -> Option<&'a [u8]> {
        let n = varint(b, at)?;
        let s = b.get(*at..*at + n)?;
        *at += n;
        Some(s)
    }
    let mut at = 1usize;
    if data.first() != Some(&1) {
        return false;
    }
    while at < data.len() {
        let code = data[at];
        at += 1;
        let ok = (|| -> Option<PayloadOp<'a>> {
            Some(match code {
                1 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    let k = slice(data, &mut at)?;
                    let v = slice(data, &mut at)?;
                    PayloadOp::Put(cf, k, v)
                }
                2 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    PayloadOp::Delete(cf, slice(data, &mut at)?)
                }
                3 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    let start = slice(data, &mut at)?;
                    PayloadOp::DeleteRange(cf, start, slice(data, &mut at)?)
                }
                4 => PayloadOp::Note(slice(data, &mut at)?),
                _ => return None,
            })
        })();
        match ok {
            Some(op) => f(op),
            None => return false,
        }
    }
    true
}

/// Calls `f` with each change of one log entry, in order, without
/// holding the entry's changes in memory. `f` sees `last` set on the last.
/// The entry's event notes come after its changes, as records of their
/// own keys, at the entry's commit timestamp.
pub fn for_each_change(e: &LogEntry, f: impl FnMut(&Change)) {
    for_each_change_at(e, None, f);
}

/// [`for_each_change`]; an entry with event notes and no versioned write
/// (a command that changed nothing, such as `LTRIM l 0 -1`) gives its
/// events `fallback_cts` (the unit's highest commit timestamp so far, the
/// same on every replica), or none without one.
fn for_each_change_at(e: &LogEntry, fallback_cts: Option<u64>, mut f: impl FnMut(&Change)) {
    let data_cf = Cf::Data.code();
    let mut hints: HashMap<&[u8], (HintOp, &[u8])> = HashMap::new();
    let mut events: Vec<(&[u8], &[u8])> = Vec::new();
    let mut entry_ts = None;
    let ok = walk_payload(&e.data, |op| match op {
        PayloadOp::Note(n) => {
            if let Some((k, op, d)) = record::decode_hint(n) {
                hints.insert(k, (op, d));
            } else if let Some(kv) = sprig_engine::observe::event::decode(n) {
                events.push(kv);
            }
        }
        PayloadOp::Put(cf, key, _) if entry_ts.is_none() => {
            if cf == data_cf
                && key.len() >= keys::PREFIX_LEN + keys::VERSION_LEN
                && !keys::is_unversioned(key)
                && let Some((_, ts)) = keys::split_version(key)
            {
                entry_ts = Some(ts.0);
            }
        }
        _ => {}
    });
    if !ok {
        return;
    }
    let mut held: Option<Change> = None;
    let mut seq = 0u32;
    walk_payload(&e.data, |op| {
        let PayloadOp::Put(cf, key, value) = op else {
            return;
        };
        if cf != data_cf
            || key.len() < keys::PREFIX_LEN + keys::VERSION_LEN
            || keys::is_unversioned(key)
        {
            return;
        }
        let Some((logical, ts)) = keys::split_version(key) else {
            return;
        };
        let Some((p, _)) = KeyPrefix::decode(logical) else {
            return;
        };
        // Redis databases' entries aren't changes anyone reads: their
        // keyspace events are recorded as event notes instead.
        if p.tenant == keys::META_TENANT
            || (p.kind != keys::kind::PRIMARY && p.kind != keys::kind::META)
            || keys::REDIS_OBJECTS.contains(&p.object)
        {
            return;
        }
        if let Some(h) = held.take() {
            f(&h);
        }
        held = Some(Change {
            index: e.index,
            seq,
            cts: ts.0,
            last: false,
            key: logical.to_vec(),
            value: match value.split_first() {
                Some((&keys::value::PUT, v)) => Some(v.to_vec()),
                _ => None,
            },
            hint: hints.get(logical).map(|(op, d)| (*op, d.to_vec())),
        });
        seq = seq.saturating_add(1);
    });
    // Event notes take the entry's commit timestamp, or the fallback when
    // the entry wrote nothing versioned.
    if let Some(cts) = entry_ts.or(fallback_cts) {
        for (key, value) in events {
            if let Some(h) = held.take() {
                f(&h);
            }
            held = Some(Change {
                index: e.index,
                seq,
                cts,
                last: false,
                key: key.to_vec(),
                value: Some(value.to_vec()),
                hint: None,
            });
            seq = seq.saturating_add(1);
        }
    }
    if let Some(mut h) = held {
        h.last = true;
        f(&h);
    }
}

/// The changes of one log entry (tests and small entries).
#[must_use]
pub fn changes_of(e: &LogEntry) -> Vec<Change> {
    let mut out = Vec::new();
    for_each_change(e, |c| out.push(c.clone()));
    out
}

struct Applier(Weak<Inner>);

impl ApplyObserver for Applier {
    fn applied(&self, unit: UnitId, entries: &[LogEntry]) {
        if let Some(inner) = self.0.upgrade() {
            inner.apply(unit.0, entries);
        }
    }
}

impl Inner {
    /// How `unit`'s segment files are sealed (SE2072); read through the
    /// plaintext cache (SE2077).
    fn seal(&self, unit: u64) -> Sealer {
        sprig_engine::crypt::sealer_for_unit(self.engine.keyring(), UnitId(unit)).cached()
    }

    fn unit(&self, unit: u64) -> Unit {
        if let Some(u) = self
            .units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&unit)
        {
            return Arc::clone(u);
        }
        let mut w = self.units.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(w.entry(unit).or_insert_with(|| {
            Arc::new(Mutex::new(UnitState::new(
                unit_dir(&self.dir, unit),
                self.seal(unit),
            )))
        }))
    }

    fn existing(&self, unit: u64) -> Option<Unit> {
        self.units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&unit)
            .cloned()
    }

    fn apply(&self, unit: u64, entries: &[LogEntry]) {
        let u = self.unit(unit);
        let applied = {
            let mut st = lock(&u);
            if st.failed {
                return;
            }
            let mut buf = Vec::new();
            for e in entries {
                if e.index <= st.applied {
                    continue;
                }
                if st.fresh {
                    // History before the log first saw the unit isn't here;
                    // from here on the commit log keeps what the files may
                    // lack, even before the unit's first manifest.
                    // A unit the log didn't know when it opened: every
                    // entry of it comes here (the first may be later than
                    // 1 on a replicated unit, whose first entries carry no
                    // payload), so nothing of it is lost.
                    st.fresh = false;
                    st.lost_before = 0;
                    if let Err(err) = self.note_unit(unit, e.index - 1) {
                        tracing::error!(unit, error = %err,
                            "change log: recording a new unit failed; the unit's change log stops until a restart");
                        st.failed = true;
                        return;
                    }
                    if !st.floored {
                        match self
                            .engine
                            .set_log_floors(FLOOR, &[(UnitId(unit), e.index - 1)])
                        {
                            Ok(()) => st.floored = true,
                            Err(err) => {
                                tracing::warn!(unit, error = %err, "change log: setting a new unit's floor failed");
                            }
                        }
                    }
                }
                if let Some(ts) = sprig_engine::closed::closed_of(UnitId(unit), &e.data) {
                    st.closed = st.closed.max(ts);
                }
                // Its prepare records, then its changes: one below what the
                // log held already is a late record (SE2040).
                st.note_prepares(unit, e);
                let before = st.top_ts();
                // An entry of event notes alone takes the log's highest
                // commit timestamp (`append`'s fallback): not late.
                let fallback = st.max_cts;
                let low = match self.append(&mut st, e, &mut buf) {
                    Ok(low) => low,
                    Err(err) => {
                        tracing::error!(unit, index = e.index, error = %err,
                            "change log: a write failed; the unit's change log stops until a restart");
                        st.failed = true;
                        return;
                    }
                };
                if let Some(low) = low
                    && low < before
                    && low != fallback
                {
                    push_late(&mut st.late, e.index, low);
                }
                st.applied = e.index;
                st.dirty = true;
            }
            st.applied
        };
        let w = lock(&self.watches);
        if let Some(tx) = w.get(&unit) {
            tx.send_replace(applied);
        }
    }

    /// Records, synced, that the log took `unit` from after entry `from`,
    /// before any of its records: a crash before the unit's first manifest
    /// then replays it from there.
    fn note_unit(&self, unit: u64, from: u64) -> io::Result<()> {
        self.note_units(&[(unit, from, 0)])
    }

    /// Appends `unit from lost_before` lines, synced.
    fn note_units(&self, units: &[(u64, u64, u64)]) -> io::Result<()> {
        if units.is_empty() {
            return Ok(());
        }
        let _one = lock(&self.units_file);
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join(UNITS))?;
        let mut b = String::new();
        for (u, from, lost) in units {
            b.push_str(&format!("{u} {from} {lost}\n"));
        }
        f.write_all(b.as_bytes())?;
        f.sync_data()
    }

    /// Writes the changes of entry `e`, in 1 MiB writes; returns the
    /// lowest commit timestamp among them (`None`: it had none).
    fn append(
        &self,
        st: &mut UnitState,
        e: &LogEntry,
        buf: &mut Vec<u8>,
    ) -> io::Result<Option<u64>> {
        const WRITE: usize = 1 << 20;
        let interval = self.cfg.index_interval;
        let roll = st
            .segs
            .last()
            .is_none_or(|s| s.len >= self.cfg.segment_bytes);
        let mut created = false;
        let mut res: io::Result<()> = Ok(());
        let mut cts = 0;
        let mut low: Option<u64> = None;
        buf.clear();
        let dir = st.dir.clone();
        let seal = st.seal.clone();
        let fallback = Some(st.max_cts);
        let segs = &mut st.segs;
        for_each_change_at(e, fallback, |r| {
            if res.is_err() {
                return;
            }
            if roll && !created {
                match Seg::create(&dir, e.index, &seal) {
                    Ok(s) => segs.push(s),
                    Err(x) => {
                        res = Err(x);
                        return;
                    }
                }
                created = true;
            }
            let seg = segs.last_mut().expect("a segment");
            if seg.since >= interval {
                seg.index.push((r.pos(), seg.len + buf.len() as u64));
                seg.since = 0;
            }
            let before = buf.len();
            r.encode_into(buf);
            seg.since += (buf.len() - before) as u64;
            cts = cts.max(r.cts);
            low = Some(low.map_or(r.cts, |l| l.min(r.cts)));
            if buf.len() >= WRITE {
                res = seg.file.write_all_at(buf, seg.len);
                seg.len += buf.len() as u64;
                buf.clear();
            }
        });
        res?;
        if let Some(seg) = st.segs.last_mut()
            && !buf.is_empty()
        {
            seg.file.write_all_at(buf, seg.len)?;
            seg.len += buf.len() as u64;
            buf.clear();
        }
        if buf.capacity() > 2 * WRITE {
            *buf = Vec::new();
        }
        st.max_cts = st.max_cts.max(cts);
        Ok(low)
    }
}

impl ChangeLog {
    /// Opens (or creates) the change log in `dir` and registers it with
    /// the engine, which hands it every entry above its floors.
    ///
    /// # Errors
    /// The files or the engine's log can't be read.
    #[allow(clippy::too_many_lines)] // recovery, step by step
    pub fn open(engine: &Engine, dir: impl Into<PathBuf>, cfg: ChangeConfig) -> Result<ChangeLog> {
        let dir = dir.into();
        fs::create_dir_all(&dir).map_err(|e| io_err("create dir", &e))?;
        let manifest = read_manifest(&dir)?.unwrap_or_default();
        // Held before anything reads or collects versions.
        let mut holds = Holds::load(&dir, cfg.retention_ms);
        holds.apply(engine);
        let inner = Arc::new(Inner {
            engine: engine.clone(),
            dir: dir.clone(),
            cfg,
            units: RwLock::new(HashMap::new()),
            watches: Mutex::new(HashMap::new()),
            flushing: Mutex::new(()),
            units_file: Mutex::new(()),
            holds: Mutex::new(holds),
            rewrite: std::sync::atomic::AtomicBool::new(false),
        });
        // Units first seen after the last manifest, from where they start.
        let mut seen: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
        if let Ok(b) = fs::read_to_string(dir.join(UNITS)) {
            for l in b.lines() {
                let mut it = l.split(' ').map(str::parse::<u64>);
                if let (Some(Ok(u)), Some(Ok(f))) = (it.next(), it.next()) {
                    let lost = match it.next() {
                        Some(Ok(x)) => x,
                        _ => f + 1,
                    };
                    seen.entry(u).or_insert((f, lost));
                }
            }
        }
        // Files the manifest doesn't list are from after its last write.
        if let Ok(rd) = fs::read_dir(&dir) {
            for d in rd.flatten() {
                let name = d.file_name();
                let Some(u) = name
                    .to_str()
                    .and_then(|n| n.strip_prefix('u'))
                    .and_then(|n| n.parse::<u64>().ok())
                else {
                    continue;
                };
                if !manifest.units.contains_key(&u) {
                    let _ = fs::remove_dir_all(d.path());
                }
            }
        }
        let mut from = Vec::new();
        let floors: HashMap<u64, u64> = engine
            .log_floors(FLOOR)
            .into_iter()
            .map(|(u, f)| (u.0, f))
            .collect();
        // Units the log first saw after the last manifest still have the
        // floor it set when it first saw them.
        let mut units = manifest.units.clone();
        let floor_only = floors.iter().map(|(u, f)| (*u, (*f, f + 1)));
        for (u, (f, lost)) in seen.clone().into_iter().chain(floor_only) {
            units.entry(u).or_insert_with(|| UnitMeta {
                applied: f,
                max_cts: 0,
                lost_before: lost,
                segs: Vec::new(),
                open: None,
            });
        }
        // Units the engine holds that the log never saw: from their
        // applied index on (what came before isn't in the log), or, for a
        // replicated unit whose commit log still holds the entries before
        // it, from the log's first entry: they are read now (SE2162: a unit
        // born while a node's change log wasn't open lost the records of
        // its first entries). Recorded before the log reads them, so a
        // crash before the first manifest keeps that boundary.
        let mut first_seen = Vec::new();
        for (u, a) in engine.units() {
            if let std::collections::btree_map::Entry::Vacant(v) = units.entry(u.0) {
                let held = engine
                    .log_first_index_of(u)
                    .filter(|f| engine.is_replicated_unit(u) && *f >= 1 && *f - 1 < a);
                let (a, lost) = match held {
                    Some(f) => (f - 1, f),
                    None => (a, if a == 0 { 0 } else { a + 1 }),
                };
                first_seen.push((u.0, a, lost));
                v.insert(UnitMeta {
                    applied: a,
                    max_cts: 0,
                    lost_before: lost,
                    segs: Vec::new(),
                    open: None,
                });
            }
        }
        inner
            .note_units(&first_seen)
            .map_err(|e| io_err("record units", &e))?;
        // Segment files to cut once the cut is recorded, and floors to lower
        // to a cut (SE2161).
        let mut to_cut: Vec<(Arc<SealedFile>, u64)> = Vec::new();
        let mut lower: Vec<(UnitId, u64)> = Vec::new();
        for (u, m) in &units {
            let mut st = UnitState::new(unit_dir(&dir, *u), inner.seal(*u));
            st.fresh = false;
            st.lost_before = m.lost_before;
            // The store's applied index: records above it are cut (below).
            let top = engine.last_applied_of(UnitId(*u));
            let mut seen = LateScan::new(top);
            let listed: std::collections::BTreeSet<u64> = m.segs.iter().map(|s| s.base).collect();
            if let Ok(rd) = fs::read_dir(&st.dir) {
                for d in rd.flatten() {
                    let base = d
                        .file_name()
                        .to_str()
                        .and_then(|n| n.strip_suffix(".chg"))
                        .and_then(|n| n.parse::<u64>().ok());
                    if base.is_none_or(|b| !listed.contains(&b)) {
                        let _ = fs::remove_file(d.path());
                    }
                }
            }
            for sm in &m.segs {
                let p = st.dir.join(Seg::name(sm.base));
                let s = Seg::open(
                    &p,
                    sm.base,
                    sm.len,
                    sm.created_ms,
                    inner.cfg.index_interval,
                    &mut seen,
                    &st.seal,
                )
                .map_err(|e| io_err("open segment", &e))?;
                st.segs.push(s);
            }
            // Records of entries the commit log lost (a relaxed commit's
            // tail) go: the log may give those indexes to other entries.
            // So do those of entries the store hadn't made durable (it
            // applies with its write-ahead log off): they come again from
            // the Raft log. The resolved timestamp is then the highest of
            // the records left, not the manifest's: a reader told the
            // manifest's would take the records replayed below it as
            // already past (a merged feed left them out: SE2041).
            // The files are cut only once the manifest says so (below,
            // SE2161): an open that failed after cutting them left a
            // manifest that still promised the cut records, and the next
            // try, the store having replayed past them meanwhile, took the
            // manifest's place and never got them again (a transfer came
            // half in a stream after a restart).
            let unit = UnitId(*u);
            let mut applied = m.applied.min(top);
            let cut = top < m.applied;
            if cut {
                for s in &mut st.segs {
                    if let Some(len) = s.cut_mem(top).map_err(|e| io_err("cut segment", &e))? {
                        to_cut.push((Arc::clone(&s.file), len));
                    }
                }
                st.max_cts = seen.max;
                st.dirty = true;
            } else {
                st.max_cts = m.max_cts.max(seen.max);
            }
            st.late = seen.late;
            // The prepare records open through `applied`: the manifest's;
            // after a cut, or from a manifest that didn't keep them, the
            // store's (its applied index is `top`), with the manifest's
            // floors where it has them and none (0) otherwise.
            let kept: HashMap<(u64, u64), u64> = m
                .open
                .iter()
                .flatten()
                .map(|(a, t, f)| ((*a, *t), *f))
                .collect();
            st.open = match &m.open {
                Some(_) if !cut => kept.into_iter().collect(),
                _ => stored_prepares(engine, *u)?
                    .into_iter()
                    .map(|k| (k, kept.get(&k).copied().unwrap_or(0)))
                    .collect(),
            };
            // The log was trimmed past what the files hold: a gap.
            if applied < top
                && engine
                    .log_first_index_of(unit)
                    .is_none_or(|f| f > applied + 1)
            {
                let held = engine
                    .log_first_index_of(unit)
                    .map_or(top, |f| f - 1)
                    .min(top);
                tracing::warn!(
                    unit = *u,
                    floor = applied,
                    resumed_at = held,
                    "change log: the commit log no longer holds the entries above the change log's floor; \
                     readers before the gap get history lost"
                );
                st.lost_before = held + 1;
                applied = held;
            }
            st.applied = applied;
            st.floored = floors.contains_key(u);
            if cut && floors.get(u).is_some_and(|f| *f > applied) {
                lower.push((unit, applied));
            }
            from.push((unit, applied));
            inner
                .units
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(*u, Arc::new(Mutex::new(st)));
        }
        // A cut is recorded before a file is cut (SE2161): the floor goes
        // down to it, so the commit log keeps the entries the replay gives
        // again, then the manifest names what the files keep. A failed or
        // killed open leaves files at least that long, which the next open
        // cuts back to the manifest.
        if !to_cut.is_empty() || !lower.is_empty() {
            engine.set_log_floors(FLOOR, &lower)?;
            ChangeLog {
                inner: Arc::clone(&inner),
            }
            .flush()?;
            for (f, len) in to_cut {
                f.set_len(len).map_err(|e| io_err("cut segment", &e))?;
            }
        }
        let tops = engine.observe_units(
            Arc::new(Applier(Arc::downgrade(&inner))) as Arc<dyn ApplyObserver>,
            &from,
        )?;
        for (u, top) in tops {
            if let Some(st) = inner.existing(u.0) {
                let mut st = lock(&st);
                st.applied = st.applied.max(top);
            }
        }
        engine.add_snapshot_part(Arc::new(SnapshotPart(Arc::downgrade(&inner))));
        let log = ChangeLog { inner };
        log.flush()?;
        Ok(log)
    }

    /// The engine.
    #[must_use]
    pub fn engine(&self) -> &Engine {
        &self.inner.engine
    }

    /// Syncs what was written since the last pass, writes the manifest and
    /// raises the engine's floors.
    ///
    /// # Errors
    /// A sync or the manifest write failed (the next pass retries).
    #[allow(clippy::too_many_lines)] // sync, manifest, floors, in order
    pub fn flush(&self) -> Result<()> {
        let _one = lock(&self.inner.flushing);
        let units: Vec<(u64, Unit)> = self
            .inner
            .units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (*k, Arc::clone(v)))
            .collect();
        let mut m = Manifest {
            version: 1,
            units: BTreeMap::new(),
        };
        let mut files: Vec<Arc<SealedFile>> = Vec::new();
        let mut dirs: Vec<PathBuf> = Vec::new();
        let mut taken: Vec<(Unit, Vec<(u64, u64)>)> = Vec::new();
        let mut floors: Vec<(UnitId, u64)> = Vec::new();
        // Units whose change log stopped: (index in `floors`, applied, durable).
        let mut stopped: Vec<(usize, u64, u64)> = Vec::new();
        let mut any = false;
        for (u, st) in &units {
            let mut s = lock(st);
            if s.dirty || !s.floored {
                any = true;
            }
            let mut synced = Vec::new();
            let dir = s.dir.clone();
            for seg in &mut s.segs {
                if seg.synced < seg.len {
                    files.push(Arc::clone(&seg.file));
                    if seg.synced == 0 {
                        dirs.push(dir.clone());
                    }
                    synced.push((seg.base, seg.len));
                }
            }
            s.dirty = false;
            m.units.insert(
                *u,
                UnitMeta {
                    applied: s.applied,
                    max_cts: s.max_cts,
                    lost_before: s.lost_before,
                    open: Some(s.open.iter().map(|((a, t), f)| (*a, *t, *f)).collect()),
                    segs: s
                        .segs
                        .iter()
                        .map(|g| SegMeta {
                            base: g.base,
                            len: g.len,
                            created_ms: g.created_ms,
                        })
                        .collect(),
                },
            );
            let durable = self.inner.engine.consensus().durable_index(UnitId(*u));
            floors.push((UnitId(*u), s.applied.min(durable)));
            if s.failed {
                stopped.push((floors.len() - 1, s.applied, durable));
            }
            taken.push((Arc::clone(st), synced));
        }
        // A unit whose change log stopped (a failed write) takes nothing
        // until a restart, which finds the log trimmed past its files and
        // answers "history lost" before the gap. Its floor holds the log
        // only up to FAILED_HOLD_BYTES (asked with no unit's lock held: the
        // Raft group's lock is taken): a stopped change log must not keep
        // the unit's whole log on disk (SE1152).
        for (i, applied, durable) in stopped {
            let u = floors[i].0;
            if durable > applied
                && self
                    .inner
                    .engine
                    .log_bytes_above(u, applied)
                    .is_some_and(|b| b > FAILED_HOLD_BYTES)
            {
                tracing::warn!(
                    unit = u.0,
                    floor = applied,
                    to = durable,
                    "change log: a stopped unit's floor lets the commit log go; after a restart readers before {durable} get history lost"
                );
                floors[i].1 = durable;
            }
        }
        let e = &self.inner.engine;
        let raise = |floors: Vec<(UnitId, u64)>| {
            let raise: Vec<(UnitId, u64)> = floors
                .into_iter()
                .filter(|(u, f)| e.log_floor_of(*u, FLOOR).is_none_or(|x| x < *f))
                .collect();
            e.set_log_floors(FLOOR, &raise)
        };
        let forced = self
            .inner
            .rewrite
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        if !any && !forced && files.is_empty() {
            return raise(floors);
        }
        let restore = |taken: &[(Unit, Vec<(u64, u64)>)]| {
            for (st, _) in taken {
                lock(st).dirty = true;
            }
            if forced {
                self.inner
                    .rewrite
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        };
        let r = (|| -> io::Result<()> {
            for f in &files {
                f.sync_data()?;
            }
            dirs.sort();
            dirs.dedup();
            for d in &dirs {
                sync_dir(d)?;
            }
            if !dirs.is_empty() {
                sync_dir(&self.inner.dir)?;
            }
            Ok(())
        })();
        if let Err(e) = r {
            restore(&taken);
            return Err(io_err("sync", &e));
        }
        {
            // Units seen meanwhile are in this manifest: the list can go,
            // unless a unit was first seen after the snapshot above.
            let _one = lock(&self.inner.units_file);
            if let Err(e) = write_manifest(&self.inner.dir, &m) {
                restore(&taken);
                return Err(e);
            }
            let all_in = fs::read_to_string(self.inner.dir.join(UNITS)).map_or(true, |b| {
                b.lines().all(|l| {
                    l.split(' ')
                        .next()
                        .and_then(|u| u.parse::<u64>().ok())
                        .is_some_and(|u| m.units.contains_key(&u))
                })
            });
            if all_in {
                let _ = fs::remove_file(self.inner.dir.join(UNITS));
            }
        }
        for (st, synced) in &taken {
            let mut s = lock(st);
            for (base, len) in synced {
                if let Some(g) = s.segs.iter_mut().find(|g| g.base == *base) {
                    g.synced = g.synced.max(*len);
                }
            }
            s.floored = true;
        }
        raise(floors)
    }

    /// Forgets `unit` on this node (a dropped tenant's unit, SE2227): its
    /// state goes, the manifest without it is written (synced), and only
    /// then its folder. A crash at any step leaves a manifest that names no
    /// missing file; a folder the manifest doesn't list is removed by the
    /// next open before anything reads it, so the open never needs the key
    /// that sealed its segments. Readers already open keep reading their
    /// open files. The engine's floor `changes` on the unit stays: the
    /// caller drops the unit's floors ([`Engine::forget_log_floors_of`]),
    /// or the next open lists the unit again with no segments. Returns
    /// whether the log held the unit.
    ///
    /// # Errors
    /// The manifest could not be written (the unit's files are kept; a
    /// later call removes them).
    pub fn forget_unit(&self, unit: u64) -> Result<bool> {
        let held = self
            .inner
            .units
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&unit);
        lock(&self.inner.watches).remove(&unit);
        if let Some(st) = &held {
            // An apply already holding the state writes nothing more.
            let mut s = lock(st);
            s.failed = true;
            s.segs.clear();
        }
        self.inner
            .rewrite
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.flush()?;
        let dir = unit_dir(&self.inner.dir, unit);
        match fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_err("remove a forgotten unit's folder", &e)),
        }
        sync_dir(&self.inner.dir).map_err(|e| io_err("sync dir", &e))?;
        Ok(held.is_some())
    }

    /// [`ChangeLog::forget_unit`] for every unit of `tenant` (each unit
    /// whose files its tenant's key seals: its own unit, its shard units,
    /// its partition groups), held or only left on disk. Returns how many
    /// it forgot.
    ///
    /// # Errors
    /// See [`ChangeLog::forget_unit`].
    pub fn forget_tenant(&self, tenant: u64) -> Result<usize> {
        let mine = |u: u64| {
            sprig_engine::crypt::purpose_of_unit(UnitId(u))
                == sprig_engine::crypt::Purpose::Tenant(tenant)
        };
        let mut units: std::collections::BTreeSet<u64> = self
            .inner
            .units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .copied()
            .filter(|u| mine(*u))
            .collect();
        if let Ok(rd) = fs::read_dir(&self.inner.dir) {
            units.extend(rd.flatten().filter_map(|d| {
                let u = d
                    .file_name()
                    .to_str()?
                    .strip_prefix('u')?
                    .parse::<u64>()
                    .ok()?;
                mine(u).then_some(u)
            }));
        }
        for u in &units {
            self.forget_unit(*u)?;
        }
        Ok(units.len())
    }

    /// The units the log holds (tests and checks).
    #[must_use]
    pub fn units(&self) -> Vec<u64> {
        let mut u: Vec<u64> = self
            .inner
            .units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .copied()
            .collect();
        u.sort_unstable();
        u
    }

    /// Drops whole segments past retention, by age or by the unit's bytes
    /// (never a unit's last one).
    ///
    /// # Errors
    /// The manifest could not be written.
    pub fn maintain(&self) -> Result<()> {
        let keep = self.inner.cfg.retention_ms;
        let max_bytes = self.inner.cfg.retention_bytes;
        if keep < 0 && max_bytes == 0 {
            return Ok(());
        }
        let cut = if keep < 0 { i64::MIN } else { now_ms() - keep };
        let units: Vec<Unit> = self
            .inner
            .units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        let mut gone = Vec::new();
        for st in units {
            let mut s = lock(&st);
            let mut held: u64 = s.segs.iter().map(|g| g.len).sum();
            while s.segs.len() > 1
                && (s.segs[1].created_ms < cut || (max_bytes > 0 && held > max_bytes))
            {
                let g = s.segs.remove(0);
                held = held.saturating_sub(g.len);
                s.lost_before = s.lost_before.max(s.segs[0].base);
                let first = s.segs[0].base;
                s.late.retain(|(i, _)| *i >= first);
                s.dirty = true;
                gone.push(g.path);
            }
        }
        if gone.is_empty() {
            return Ok(());
        }
        self.flush()?;
        for p in gone {
            let _ = fs::remove_file(p);
        }
        Ok(())
    }

    /// Runs the flusher and retention on a thread of their own, until the
    /// log is dropped.
    pub fn spawn_background(&self) {
        let w = Arc::downgrade(&self.inner);
        let every = self.inner.cfg.flush_every;
        let maintain = self.inner.cfg.maintain_every;
        let spawned = std::thread::Builder::new()
            .name("change-log-flush".into())
            .spawn(move || {
                let mut last = std::time::Instant::now();
                loop {
                    std::thread::sleep(every);
                    let Some(inner) = w.upgrade() else { return };
                    let log = ChangeLog { inner };
                    let r = if last.elapsed() >= maintain {
                        last = std::time::Instant::now();
                        log.maintain().and_then(|()| log.flush())
                    } else {
                        log.flush()
                    };
                    if let Err(e) = r {
                        tracing::warn!(error = %e, "change log flush failed");
                    }
                }
            });
        if let Err(e) = spawned {
            tracing::error!(error = %e, "change log: the flusher thread did not start");
        }
    }

    /// The unit's newest place: after its last entry seen, and its
    /// resolved timestamp.
    #[must_use]
    pub fn head(&self, unit: u64) -> (Pos, u64) {
        match self.inner.existing(unit) {
            Some(st) => {
                let s = lock(&st);
                (Pos::after_entry(s.applied), s.max_cts.max(s.closed))
            }
            None => (
                Pos::after_entry(self.inner.engine.last_applied_of(UnitId(unit))),
                0,
            ),
        }
    }

    /// The oldest place a reader of `unit` may start from: before the
    /// oldest change the log still holds.
    #[must_use]
    pub fn oldest(&self, unit: u64) -> Pos {
        match self.inner.existing(unit) {
            Some(st) => {
                let s = lock(&st);
                match s.lost_before {
                    0 | 1 => Pos::default(),
                    n => Pos::after_entry(n - 1),
                }
            }
            None => Pos::after_entry(self.inner.engine.last_applied_of(UnitId(unit))),
        }
    }

    /// A place to start reading `unit` from so that every change with a
    /// commit timestamp at or above `cts` comes after it (readers leave
    /// out the earlier ones): before the segment ahead of the last segment
    /// whose first change is older than `cts` (one segment of margin for
    /// the part of a commit across units, which lands in the log later
    /// than commits with higher timestamps), or [`ChangeLog::oldest`].
    #[must_use]
    pub fn place_at(&self, unit: u64, cts: u64) -> Pos {
        let oldest = self.oldest(unit);
        let Some(st) = self.inner.existing(unit) else {
            return oldest;
        };
        let firsts: Vec<(u64, Option<u64>)> = {
            let s = lock(&st);
            s.segs
                .iter()
                .map(|g| {
                    let mut head = [0u8; record::HEAD + 21];
                    let c = (g.len >= head.len() as u64)
                        .then(|| g.file.read_exact_at(&mut head, 0).ok())
                        .flatten()
                        .and_then(|()| record::peek(&head[record::HEAD..]))
                        .map(|(_, c)| c);
                    (g.base, c)
                })
                .collect()
        };
        let older = firsts.iter().rposition(|(_, c)| c.is_some_and(|c| c < cts));
        match older {
            Some(i) if i >= 1 => {
                let base = firsts[i - 1].0;
                oldest.max(Pos::after_entry(base.saturating_sub(1)))
            }
            _ => oldest,
        }
    }

    /// The unit's resolved timestamp: no change with a lower or equal
    /// commit timestamp will still come (on one node; see the module
    /// docs for commits across units). Never goes back.
    #[must_use]
    pub fn resolved(&self, unit: u64) -> u64 {
        self.head(unit).1
    }

    /// A receiver of the unit's last entry seen, changed on every apply.
    #[must_use]
    pub fn watch(&self, unit: u64) -> tokio::sync::watch::Receiver<u64> {
        let mut w = lock(&self.inner.watches);
        if let Some(tx) = w.get(&unit) {
            return tx.subscribe();
        }
        let now = self.head(unit).0.index;
        let (tx, rx) = tokio::sync::watch::channel(now);
        w.insert(unit, tx);
        rx
    }

    /// A reader of `unit` after `after`, holding MVCC versions from
    /// `hold_ts` on (the commit timestamp of `after`, or `None` for now).
    ///
    /// # Errors
    /// [`history_lost`] when the log no longer holds the changes after
    /// `after`.
    pub fn reader(&self, unit: u64, after: Pos, hold_ts: Option<u64>) -> Result<Reader> {
        if let Some(st) = self.inner.existing(unit) {
            let s = lock(&st);
            if after.index.saturating_add(1) < s.lost_before {
                return Err(history_lost(unit, after));
            }
        }
        let shared = self.inner.engine.txn_shared();
        let hold = Ts(hold_ts
            .unwrap_or_else(|| shared.visible_ts().0)
            .saturating_sub(1));
        shared.hold_versions(hold);
        Ok(Reader {
            log: self.clone(),
            unit,
            after,
            cursor: None,
            hold,
            last_cts: hold.0,
        })
    }

    /// Keeps the MVCC versions the changes from commit timestamp `cts` on
    /// need for their before-images, for consumer `name` (an after-commit
    /// trigger: the end of what it read), across restarts of the node;
    /// `None` forgets the consumer. Forward only; a hold not renewed within
    /// the log's retention is dropped at the next open. Written at most
    /// once a second (an older value on disk holds more, never less).
    pub fn hold_for(&self, name: &str, cts: Option<u64>) {
        let mut h = lock(&self.inner.holds);
        let now = now_ms();
        let changed = match cts {
            Some(c) => match h.by.get(name) {
                Some((old, _)) if *old >= c => false,
                had => {
                    let new = had.is_none();
                    h.by.insert(name.to_owned(), (c, now));
                    // A new consumer is written at once; a moved one at
                    // most once a second.
                    new || now.saturating_sub(h.written_ms) >= 1000
                }
            },
            None => h.by.remove(name).is_some(),
        };
        h.apply(&self.inner.engine);
        if changed {
            h.write(&self.inner.dir);
        }
    }

    /// The consumers holding versions ([`ChangeLog::hold_for`]).
    #[must_use]
    pub fn held(&self) -> Vec<String> {
        lock(&self.inner.holds).by.keys().cloned().collect()
    }

    /// The version of `c`'s key just below `c` (its before-image), `None`
    /// when there was none (or it was garbage-collected). Its reader must
    /// still be open.
    ///
    /// # Errors
    /// Store failures.
    pub fn before_image(&self, c: &Change) -> Result<Option<Vec<u8>>> {
        let store = self.inner.engine.store();
        let v =
            sprig_engine::txn::mvcc::read_at(store.as_ref(), &c.key, Ts(c.cts.saturating_sub(1)))?;
        Ok(v.and_then(|v| v.value.map(|b| b.to_vec())))
    }
}

/// A reader of one unit's change log; see [`ChangeLog::reader`].
pub struct Reader {
    log: ChangeLog,
    unit: u64,
    after: Pos,
    /// The segment base and file position of the next record.
    cursor: Option<(u64, u64)>,
    hold: Ts,
    last_cts: u64,
}

impl std::fmt::Debug for Reader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reader")
            .field("unit", &self.unit)
            .field("after", &self.after)
            .finish_non_exhaustive()
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.log
            .inner
            .engine
            .txn_shared()
            .release_versions(self.hold);
    }
}

/// What one [`Reader::read`] gives.
#[derive(Debug, Default)]
pub struct Page {
    /// Changes in log order.
    pub changes: Vec<Change>,
    /// The reader's place after the page: past every change given, and,
    /// when it reached the end, past every entry seen.
    pub pos: Pos,
    /// The commit timestamp of that place (the resolved timestamp when it
    /// reached the end).
    pub cts: u64,
    /// It read to the end of what the log holds.
    pub at_end: bool,
    /// The highest frontier the unit may take at the reader's place
    /// (SE2040; `u64::MAX`: no bound): below every late record ahead of it
    /// (at a late record it is in the middle of, that record's timestamp),
    /// and at most every open prepare record's floor. A merged feed takes
    /// the lower of this and what it read.
    pub cap: u64,
    /// The log held open prepare records when the page was read.
    pub open: bool,
}

impl Reader {
    /// The unit.
    #[must_use]
    pub fn unit(&self) -> u64 {
        self.unit
    }

    /// Its place.
    #[must_use]
    pub fn pos(&self) -> Pos {
        self.after
    }

    /// The next changes after its place, up to about `max_bytes` (at least
    /// one change when there is one), from disk.
    ///
    /// # Errors
    /// [`history_lost`] when retention dropped its place; read failures.
    #[allow(clippy::too_many_lines)] // one pass over the pages of a read
    pub fn read(&mut self, max_bytes: usize) -> Result<Page> {
        // Before-images of the last page are no longer needed.
        let want = Ts(self.last_cts.saturating_sub(1));
        if want > self.hold {
            let sh = self.log.inner.engine.txn_shared();
            sh.hold_versions(want);
            sh.release_versions(self.hold);
            self.hold = want;
        }
        // The log hasn't seen the unit yet: nothing to read, and the place
        // stays (the unit's first entry may be applied and not yet seen).
        let Some(st) = self.log.inner.existing(self.unit) else {
            return Ok(Page {
                changes: Vec::new(),
                pos: self.after,
                cts: 0,
                at_end: true,
                cap: u64::MAX,
                open: false,
            });
        };
        // What is readable now, and where the reader is.
        let (segs, applied, max_cts, floor, late) = {
            let s = lock(&st);
            if s.failed {
                return Err(SprigError::internal(
                    "change log: a write failed on this node; it resumes after a restart",
                ));
            }
            if self.after.index.saturating_add(1) < s.lost_before {
                return Err(history_lost(self.unit, self.after));
            }
            let mut out: Vec<(u64, Arc<SealedFile>, u64, u64)> = Vec::new();
            match self.cursor {
                Some((base, at)) if s.segs.iter().any(|g| g.base == base) => {
                    for g in s.segs.iter().filter(|g| g.base >= base) {
                        let from = if g.base == base { at } else { 0 };
                        out.push((g.base, Arc::clone(&g.file), from, g.len));
                    }
                }
                _ => {
                    let i = s
                        .segs
                        .partition_point(|g| g.base <= self.after.index)
                        .saturating_sub(1);
                    for (n, g) in s.segs.iter().enumerate().skip(i) {
                        let from = if n == i {
                            g.seek(self.after).map_err(|e| io_err("seek", &e))?
                        } else {
                            0
                        };
                        out.push((g.base, Arc::clone(&g.file), from, g.len));
                    }
                }
            }
            // Late records at or after the place and the open prepare
            // records, as of the same `applied` (SE2040).
            let from = s.late.partition_point(|(i, _)| *i < self.after.index);
            (
                out,
                s.applied,
                s.max_cts.max(s.closed),
                s.open.values().copied().min(),
                s.late[from..].to_vec(),
            )
        };
        let mut page = Page::default();
        let mut bytes = 0usize;
        let mut full = false;
        for (base, file, from, len) in segs {
            let mut at = from;
            let mut buf = Vec::new();
            while at < len && !full {
                let want = usize::try_from((len - at).min(1 << 20)).unwrap_or(1 << 20);
                buf.resize(want, 0);
                file.read_exact_at(&mut buf, at)
                    .map_err(|e| io_err("read", &e))?;
                let mut off = 0usize;
                while off + record::HEAD <= buf.len() {
                    let Some((n, crc)) = record::parse_head(&buf[off..]) else {
                        break;
                    };
                    if off + record::HEAD + n > buf.len() {
                        if off == 0 {
                            // One record bigger than the window.
                            let mut big = vec![0u8; record::HEAD + n];
                            file.read_exact_at(&mut big, at)
                                .map_err(|e| io_err("read", &e))?;
                            buf = big;
                            continue;
                        }
                        break;
                    }
                    let body = &buf[off + record::HEAD..off + record::HEAD + n];
                    if !record::crc_ok(body, crc) {
                        return Err(SprigError::internal(format!(
                            "change log: unit {} has a damaged record at {base}:{}",
                            self.unit,
                            at + off as u64
                        )));
                    }
                    let c = Change::decode_body(body)
                        .ok_or_else(|| SprigError::internal("change log: a record is malformed"))?;
                    off += record::HEAD + n;
                    if c.pos() <= self.after {
                        continue;
                    }
                    bytes += record::HEAD + n;
                    self.after = c.pos();
                    if c.last {
                        self.after = Pos::after_entry(c.index);
                    }
                    page.cts = c.cts;
                    self.last_cts = self.last_cts.max(c.cts);
                    page.changes.push(c);
                    if bytes >= max_bytes {
                        full = true;
                        break;
                    }
                }
                at += off as u64;
                self.cursor = Some((base, at));
                if off == 0 {
                    break;
                }
            }
            if full {
                break;
            }
        }
        if !full {
            page.at_end = true;
            self.after = self.after.max(Pos::after_entry(applied));
            page.cts = page.cts.max(max_cts);
        }
        page.pos = self.after;
        let at = self.after;
        page.cap = late
            .iter()
            .filter_map(|(i, cts)| {
                if *i > at.index {
                    Some(cts.saturating_sub(1))
                } else if *i == at.index && at.seq != u32::MAX {
                    Some(*cts)
                } else {
                    None
                }
            })
            .chain(floor)
            .min()
            .unwrap_or(u64::MAX);
        page.open = floor.is_some();
        Ok(page)
    }
}

/// The change log's part of a unit snapshot: the unit's segment files.
struct SnapshotPart(Weak<Inner>);

impl sprig_engine::snapshot::UnitSnapshotPart for SnapshotPart {
    fn name(&self) -> &'static str {
        "changes"
    }

    fn export(&self, unit: UnitId, _index: u64, out: &mut dyn io::Write) -> Result<()> {
        let Some(inner) = self.0.upgrade() else {
            return Ok(());
        };
        let Some(st) = inner.existing(unit.0) else {
            out.write_all(&0u64.to_be_bytes())
                .map_err(|e| io_err("snapshot", &e))?;
            return Ok(());
        };
        // What the files hold now, taken under the unit's lock; the bytes
        // are copied after it is let go. Segments only grow at their end
        // (each is read up to its length here), and one that retention
        // removes meanwhile stays readable through its open file. Holding
        // the lock for the copy held the unit's apply step, and with it the
        // Raft driver, for as long as gigabytes took to copy.
        let (applied, max_cts, lost_before, segs, open) = {
            let s = lock(&st);
            let segs: Vec<(u64, u64, i64, Arc<SealedFile>)> = s
                .segs
                .iter()
                .map(|g| (g.base, g.len, g.created_ms, Arc::clone(&g.file)))
                .collect();
            let open: Vec<(u64, u64, u64)> =
                s.open.iter().map(|((a, t), f)| (*a, *t, *f)).collect();
            (s.applied, s.max_cts, s.lost_before, segs, open)
        };
        let w = |out: &mut dyn io::Write, b: &[u8]| {
            out.write_all(b).map_err(|e| io_err("snapshot", &e))
        };
        w(out, &(segs.len() as u64).to_be_bytes())?;
        w(out, &applied.to_be_bytes())?;
        w(out, &max_cts.to_be_bytes())?;
        w(out, &lost_before.to_be_bytes())?;
        let mut buf = vec![0u8; 1 << 20];
        for (base, len, created_ms, file) in &segs {
            w(out, &base.to_be_bytes())?;
            w(out, &len.to_be_bytes())?;
            w(out, &created_ms.to_be_bytes())?;
            let mut at = 0u64;
            while at < *len {
                let n = usize::try_from((len - at).min(buf.len() as u64)).unwrap_or(0);
                file.read_exact_at(&mut buf[..n], at)
                    .map_err(|e| io_err("snapshot", &e))?;
                w(out, &buf[..n])?;
                at += n as u64;
            }
        }
        // The trailer (SE2040; a reader from before it stops at the
        // segments): the prepare records open through `applied`.
        w(out, &(open.len() as u64).to_be_bytes())?;
        for (a, t, f) in open {
            w(out, &a.to_be_bytes())?;
            w(out, &t.to_be_bytes())?;
            w(out, &f.to_be_bytes())?;
        }
        Ok(())
    }

    fn ingest(&self, unit: UnitId, index: u64, input: &mut dyn io::Read) -> Result<()> {
        let Some(inner) = self.0.upgrade() else {
            return Ok(());
        };
        if !ingest_unit(&inner, unit, index, input)? {
            return Ok(());
        }
        // Durable before the engine's store is: the restore that called
        // this counts as done once the store is flushed, and the replica's
        // log then starts after the snapshot. Files written but not synced
        // and a manifest not yet written would be lost with a crash in the
        // next flusher pass: the unit's history before the snapshot would
        // be gone on this node (readers there: history lost).
        ChangeLog { inner }.flush()
    }
}

/// [`SnapshotPart::ingest`]'s replacement of the unit's segments. False
/// when the files here are newer than the snapshot and were kept.
fn ingest_unit(inner: &Inner, unit: UnitId, index: u64, input: &mut dyn io::Read) -> Result<bool> {
    let u64_of = |input: &mut dyn io::Read| -> Result<u64> {
        let mut b = [0u8; 8];
        input
            .read_exact(&mut b)
            .map_err(|e| io_err("snapshot", &e))?;
        Ok(u64::from_be_bytes(b))
    };
    let n = u64_of(input)?;
    let st = inner.unit(unit.0);
    let mut s = lock(&st);
    if s.applied > index && !s.segs.is_empty() {
        // Older than what the files here hold (a snapshot handed over
        // late, when the log registered after the engine restored it):
        // keep the newer segments.
        tracing::info!(
            unit = unit.0,
            snapshot = index,
            held = s.applied,
            "change log: a unit snapshot older than the segments held here; kept them"
        );
        return Ok(false);
    }
    let _ = fs::remove_dir_all(&s.dir);
    s.segs.clear();
    s.fresh = false;
    s.failed = false;
    s.dirty = true;
    s.late.clear();
    if n == 0 {
        s.applied = index;
        s.lost_before = index + 1;
        s.open = stored_prepares(&inner.engine, unit.0)?
            .into_iter()
            .map(|k| (k, 0))
            .collect();
        return Ok(true);
    }
    let applied = u64_of(input)?;
    s.max_cts = s.max_cts.max(u64_of(input)?);
    s.lost_before = u64_of(input)?;
    fs::create_dir_all(&s.dir).map_err(|e| io_err("snapshot", &e))?;
    let mut seen = LateScan::new(index.max(applied));
    for _ in 0..n {
        let base = u64_of(input)?;
        let len = u64_of(input)?;
        let created = i64::try_from(u64_of(input)?).unwrap_or(0);
        let p = s.dir.join(Seg::name(base));
        {
            let mut f = s
                .seal
                .create(&p)
                .map_err(|e| io_err("snapshot", &e))?
                .into_cursor(0);
            let mut left = len;
            let mut buf = vec![0u8; 1 << 20];
            while left > 0 {
                let k = usize::try_from(left.min(buf.len() as u64)).unwrap_or(0);
                input
                    .read_exact(&mut buf[..k])
                    .map_err(|e| io_err("snapshot", &e))?;
                f.write_all(&buf[..k]).map_err(|e| io_err("snapshot", &e))?;
                left -= k as u64;
            }
        }
        let mut g = Seg::open(
            &p,
            base,
            len,
            created,
            inner.cfg.index_interval,
            &mut seen,
            &s.seal,
        )
        .map_err(|e| io_err("snapshot", &e))?;
        g.synced = 0;
        s.segs.push(g);
    }
    // Entries between the exporter's place and the snapshot's index
    // come again from the log only above `index`: anything the files
    // lack up to it is a gap.
    if applied < index {
        s.lost_before = index + 1;
    }
    s.applied = index.max(applied);
    let top = s.applied;
    if let Some(g) = s.segs.last_mut() {
        g.cut_above(top).map_err(|e| io_err("snapshot", &e))?;
    }
    s.late = seen.late;
    // The open prepare records: the trailer's, or (an exporter from before
    // it) the store's, with no floor.
    let mut first = [0u8; 8];
    s.open = if read_full(input, &mut first)? {
        let k = u64::from_be_bytes(first);
        let mut open = BTreeMap::new();
        for _ in 0..k {
            let (a, t, f) = (u64_of(input)?, u64_of(input)?, u64_of(input)?);
            open.insert((a, t), f);
        }
        open
    } else {
        stored_prepares(&inner.engine, unit.0)?
            .into_iter()
            .map(|k| (k, 0))
            .collect()
    };
    Ok(true)
}

/// Fills `buf` from `input`; false at the input's end before the first
/// byte.
fn read_full(input: &mut dyn io::Read, buf: &mut [u8]) -> Result<bool> {
    let mut got = 0;
    while got < buf.len() {
        match input.read(&mut buf[got..]) {
            Ok(0) if got == 0 => return Ok(false),
            Ok(0) => {
                return Err(SprigError::internal(
                    "change log: a snapshot's trailer is cut",
                ));
            }
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(io_err("snapshot", &e)),
        }
    }
    Ok(true)
}

/// Reads the whole file (tests).
#[doc(hidden)]
pub fn read_all(path: &Path) -> io::Result<Vec<u8>> {
    let mut v = Vec::new();
    File::open(path)?.read_to_end(&mut v)?;
    Ok(v)
}

#[cfg(test)]
mod tests;
