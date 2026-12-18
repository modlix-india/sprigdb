//! The RocksDB sorted store, with the single-node profile.
//!
//! - Column families `data` and `local` (plus RocksDB's unused `default`).
//!   `data` is written with the WAL off (the commit log is its WAL); `local`
//!   with the WAL on.
//! - `atomic_flush`, so a flush never splits one batch across column
//!   families and a flushed `data` file never holds data without the unit's
//!   applied index.
//! - One `HyperClock` block cache shared by both column families. Memtables
//!   are charged to it through a write buffer manager, so the cache's
//!   capacity covers both budgets.
//! - A prefix extractor that strips the 8-byte version suffix, prefix Bloom
//!   filters (whole-key filtering off: every versioned read is a prefix
//!   seek), partitioned index and filters with the top level pinned, and a
//!   memtable prefix Bloom filter.
//! - Leveled compaction with dynamic level sizes; LZ4 on L0–L4 (L0–L1 can
//!   be left uncompressed with `RocksTuning::compress_top_levels`), ZSTD
//!   below.

use std::cell::RefCell;
use std::ffi::CStr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use rust_rocksdb::compaction_filter::CompactionFilter;
use rust_rocksdb::compaction_filter_factory::{CompactionFilterContext, CompactionFilterFactory};
use rust_rocksdb::{
    BlockBasedIndexType, BlockBasedOptions, BottommostLevelCompaction, Cache, ColumnFamily,
    ColumnFamilyDescriptor, CompactOptions, CompactionDecision, DB, DBCompactionStyle,
    DBCompressionType, DBRawIteratorWithThreadMode, ErrorKind, FlushOptions,
    IngestExternalFileOptions, Options, ReadOptions, ReadTier as RocksTier, SliceTransform,
    SstFileWriter, WriteBatch, WriteBufferManager, WriteOptions,
};
use sprig_common::{Result, SprigError};

use super::{
    BatchOp, Cf, GcDecider, GcRule, IterOpts, Read, ReadTier, SortedStore, StoreBatch, StoreIter,
    StoreStats, WalMode,
};
use crate::keys::{self, KeyRange, Ts, VERSION_LEN, strip_version};

/// `SPRIGDB_ENGINE_COMPACTION_MBPS`: RocksDB's flush and compaction writes
/// paced (SE1524, SE1539). Unset or `auto`: at most [`PACE_PCT`] percent of
/// the engine volume's sequential write rate, measured once at start
/// ([`measured_write_mbps`]); `N`: at most N MB/s; `auto:N`: RocksDB's
/// auto-tuned limiter up to N MB/s (it slows to N/20 while the node idles,
/// flushes included, so a burst after an idle spell stalls writes: not a
/// default); `off` or `0`: no cap.
const COMPACTION_MBPS_VAR: &str = "SPRIGDB_ENGINE_COMPACTION_MBPS";

/// Strict write-back (SE2125, SE2127): `on` makes the store's flushes,
/// compactions and staged restore files wait for the previous 1 MiB's
/// write-back before queueing the next (RocksDB's `strict_bytes_per_sync`),
/// so they never have more than about 1 MiB per file queued on the volume
/// ahead of the Raft log's syncs. Unset or `off`: as before (write-back
/// started every 1 MiB, never waited for). Off by default until an OCI window
/// shows it helps.
const STRICT_WRITEBACK_VAR: &str = "SPRIGDB_ENGINE_STRICT_WRITEBACK";

/// Compactions' I/O in the idle class (SE2540, SE2492 (a)): `on` lowers
/// the I/O priority of RocksDB's low-priority thread pool (where compactions
/// run), so on a volume whose I/O scheduler honours priorities (mq-deadline,
/// BFQ) the Raft log's syncs go ahead of compaction writes. Unset or `off`:
/// as before. Off by default until an OCI window shows it helps.
const COMPACTION_IO_IDLE_VAR: &str = "SPRIGDB_ENGINE_COMPACTION_IO_IDLE";

/// Whether [`STRICT_WRITEBACK_VAR`]'s value turns strict write-back on.
fn strict_writeback(v: Option<&str>) -> bool {
    matches!(
        v.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("on" | "1" | "true")
    )
}

/// The store's RocksDB environment: encrypted when there is a keyring, and
/// with compactions' I/O in the idle class when [`COMPACTION_IO_IDLE_VAR`] is
/// on. `None`: RocksDB's default.
fn store_env(
    keyring: Option<&Arc<crate::crypt::Keyring>>,
    path: &Path,
) -> Result<Option<rust_rocksdb::Env>> {
    let mut env = match keyring {
        Some(k) => Some(super::encenv::encrypted_env(k)?),
        None => None,
    };
    if compaction_io_idle(std::env::var(COMPACTION_IO_IDLE_VAR).ok().as_deref()) {
        let mut e = match env.take() {
            Some(e) => e,
            None => rust_rocksdb::Env::new().map_err(|e| rocks_err(&e, "env"))?,
        };
        e.lower_thread_pool_io_priority();
        env = Some(e);
        tracing::info!(path = %path.display(), "engine: compaction I/O at idle priority ({COMPACTION_IO_IDLE_VAR})");
    }
    Ok(env)
}

/// Whether [`COMPACTION_IO_IDLE_VAR`]'s value turns idle compaction I/O on.
fn compaction_io_idle(v: Option<&str>) -> bool {
    strict_writeback(v)
}

/// A cap on RocksDB's flush and compaction writes ([`COMPACTION_MBPS_VAR`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompactionCap {
    None,
    Fixed(i64),
    Auto(i64),
    /// A share of the volume's measured write rate.
    Measure,
}

impl CompactionCap {
    fn parse(v: Option<&str>) -> Self {
        let Some(v) = v.map(str::trim).filter(|v| !v.is_empty()) else {
            return CompactionCap::Measure;
        };
        if v.eq_ignore_ascii_case("auto") {
            return CompactionCap::Measure;
        }
        if v.eq_ignore_ascii_case("off") {
            return CompactionCap::None;
        }
        let (auto, n) = match v.strip_prefix("auto:") {
            Some(n) => (true, n),
            None => (false, v),
        };
        match n.trim().parse::<i64>() {
            Ok(mb) if mb > 0 && auto => CompactionCap::Auto(mb),
            Ok(mb) if mb > 0 => CompactionCap::Fixed(mb),
            Ok(0) => CompactionCap::None,
            _ => {
                tracing::warn!(
                    value = v,
                    "engine: {COMPACTION_MBPS_VAR} isn't a number, auto, auto:N or off; measuring the volume instead"
                );
                CompactionCap::Measure
            }
        }
    }

    /// The cap for a store at `dir`: [`CompactionCap::Measure`] turned into
    /// a fixed cap at [`PACE_PCT`] percent of the volume's rate, or no cap
    /// when it can't be measured (said once per volume in the log).
    fn resolve(self, dir: &Path) -> Self {
        if self != CompactionCap::Measure {
            return self;
        }
        match measured_write_mbps(dir) {
            Ok(mb) => CompactionCap::Fixed((mb * PACE_PCT / 100).max(1)),
            Err(_) => CompactionCap::None,
        }
    }
}

/// Reports the store's flushes and compactions to the process's
/// background-write budget ([`sprig_common::diskpace::background`],
/// SE1966), which paced writers give way to.
struct BackgroundJobs;

impl rust_rocksdb::event_listener::EventListener for BackgroundJobs {
    fn on_flush_begin(&self, _: &rust_rocksdb::event_listener::FlushJobInfo) {
        sprig_common::diskpace::background().flush_began();
    }

    fn on_flush_completed(&self, _: &rust_rocksdb::event_listener::FlushJobInfo) {
        sprig_common::diskpace::background().flush_ended();
    }

    fn on_compaction_begin(&self, _: &rust_rocksdb::event_listener::CompactionJobInfo) {
        sprig_common::diskpace::background().compaction_began();
    }

    fn on_compaction_completed(&self, _: &rust_rocksdb::event_listener::CompactionJobInfo) {
        sprig_common::diskpace::background().compaction_ended();
    }
}

/// The share of the volume's measured write rate RocksDB's flushes and
/// compactions may take by default (SE1539, SE1870): the rest stays the
/// Raft log's. On a 120 MB/s volume, 60% loaded 3 GB no slower than no
/// cap, with its worst log-sync wait at 0.4-0.5 s against 1.6-2.5 s; 80%
/// left longer Raft write windows (up to 300 ms against 75 ms).
const PACE_PCT: i64 = 60;

/// RocksDB's write rate while it slows writes (too many level-0 files or
/// too much compaction debt) is the compaction cap over this, at least
/// [`SLOWDOWN_MIN_MBPS`] (SE2124). Left unset, RocksDB took the rate
/// limiter's rate, the cap itself, so the slowdown let writes in faster
/// than compactions could take them out: on OCI's ~120 MB/s volumes
/// writes were "slowed" to 150-368 MB/s at 20-33 level-0 files (M11 at
/// 10M rows, 11 Dec 2026), and at 20M rows they reached the stop at 36 and
/// a split's writes waited 57 s. A level-0 compaction rewrites what it
/// takes in plus the overlapping level-1 files, so writes taken in at a
/// quarter of its pace leave it room to catch up.
const SLOWDOWN_DIV: i64 = 4;

/// The least write rate a slowdown starts at, MiB/s (RocksDB lowers it
/// further while the debt still grows).
const SLOWDOWN_MIN_MBPS: i64 = 8;

/// The write rate RocksDB slows writes to, bytes/s, under a compaction cap
/// of `cap_mb` MiB/s (SE2124).
fn slowdown_rate(cap_mb: i64) -> u64 {
    u64::try_from((cap_mb / SLOWDOWN_DIV).max(SLOWDOWN_MIN_MBPS)).unwrap_or(8) << 20
}

/// The probe's size: its writes in 1 MiB pieces, synced every 8 MiB. A
/// fast volume (an `NVMe` drive) writes it in well under a second; a cloud
/// volume with burst credits (OCI's block volumes) writes its first tens
/// of MiB at the burst rate and the rest at its sustained rate (SE2120).
const PROBE_BYTES: usize = 512 << 20;
/// The probe stops after this long, whatever it wrote (startup never waits
/// longer for it): long enough to see a short burst run out.
const PROBE_MAX: std::time::Duration = std::time::Duration::from_secs(3);
/// The probe's rate is read in windows of this length.
const PROBE_WINDOW: f64 = 0.25;
/// A volume whose later windows write under this share of its first one
/// ran out of burst credits: its rate is the later windows' (SE2120).
const PROBE_BURST_DROP: f64 = 0.8;
/// The least a probe must write to count.
const PROBE_MIN_BYTES: usize = 4 << 20;
/// Rates outside these are taken for a wrong measurement (a cache that
/// absorbed it, a stalled disk): no cap then.
const PROBE_PLAUSIBLE_MBPS: std::ops::RangeInclusive<i64> = 5..=50_000;
/// Volumes smaller than this aren't probed (a test's or a laptop's small
/// disk image): no cap.
const PROBE_MIN_VOLUME: u64 = 8 << 30;

/// The sequential write rate the volume holding `dir` keeps up, in MB/s,
/// measured once per volume in this process (SE1539, SE2120): up to 512 MiB
/// written in 1 MiB pieces, synced every 8 MiB, for at most 3 s, read in
/// 250 ms windows so a burst at the start doesn't count as the volume's
/// rate ([`sustained_mbps`]). Only block-device file systems of 8 GiB or
/// more on Linux are measured; tmpfs, small or unknown volumes and other
/// systems get an error (no cap), as does a failed or implausible
/// measurement. Logged once per volume.
fn measured_write_mbps(dir: &Path) -> std::result::Result<i64, String> {
    use std::os::unix::fs::MetadataExt as _;
    static SEEN: std::sync::OnceLock<
        Mutex<std::collections::HashMap<u64, std::result::Result<i64, String>>>,
    > = std::sync::OnceLock::new();
    let dev = std::fs::metadata(dir).map_err(|e| format!("{e}"))?.dev();
    let seen = SEEN.get_or_init(|| Mutex::new(std::collections::HashMap::new()));
    let mut seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(r) = seen.get(&dev) {
        return r.clone();
    }
    let began = std::time::Instant::now();
    let probed = probe_volume(dir).and_then(|()| probe_writes(dir));
    let r = probed.as_ref().map(|p| p.mbps).map_err(Clone::clone);
    match &probed {
        Ok(p) => tracing::info!(
            dir = %dir.display(),
            mb_per_s = p.mbps,
            opening_mb_per_s = p.opening_mbps,
            burst = p.burst,
            probe_mib = p.bytes >> 20,
            probe_ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
            "engine: compactions paced to a share of the engine volume's measured write rate ({COMPACTION_MBPS_VAR} overrides)"
        ),
        Err(why) => tracing::info!(
            dir = %dir.display(),
            reason = %why,
            "engine: compactions not paced: the engine volume's write rate wasn't measured ({COMPACTION_MBPS_VAR} sets a cap)"
        ),
    }
    seen.insert(dev, r.clone());
    r
}

/// Whether the volume holding `dir` is worth measuring: a block-device
/// file system (ext4, XFS, btrfs, F2FS) of [`PROBE_MIN_VOLUME`] or more,
/// read from `/proc/self/mounts` and `/sys/class/block` (Linux only).
fn probe_volume(dir: &Path) -> std::result::Result<(), String> {
    let dir = std::fs::canonicalize(dir).map_err(|e| e.to_string())?;
    let mounts = std::fs::read_to_string("/proc/self/mounts")
        .map_err(|_| "no /proc/self/mounts (not Linux)".to_owned())?;
    // The mount whose point is the longest prefix of `dir`.
    let (src, fstype) = mounts
        .lines()
        .filter_map(|l| {
            let mut f = l.split_whitespace();
            let (src, at, fstype) = (f.next()?, f.next()?, f.next()?);
            let at = at.replace("\\040", " ");
            dir.starts_with(&at)
                .then(|| (at.len(), src.to_owned(), fstype.to_owned()))
        })
        .max_by_key(|(n, _, _)| *n)
        .map(|(_, src, fstype)| (src, fstype))
        .ok_or_else(|| "no mount holds the engine directory".to_owned())?;
    if !matches!(fstype.as_str(), "ext4" | "ext3" | "xfs" | "btrfs" | "f2fs") {
        return Err(format!("a {fstype} file system"));
    }
    let dev = std::fs::canonicalize(&src).map_err(|_| format!("device {src} not found"))?;
    let name = dev
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("device {src}"))?;
    let sectors: u64 = std::fs::read_to_string(format!("/sys/class/block/{name}/size"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(|| format!("no size for device {name}"))?;
    let bytes = sectors.saturating_mul(512);
    if bytes < PROBE_MIN_VOLUME {
        return Err(format!("a small volume ({} MiB)", bytes >> 20));
    }
    Ok(())
}

/// What a volume probe measured.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Probed {
    /// The rate the volume keeps up, MB/s (see [`sustained_mbps`]).
    mbps: i64,
    /// Its first window's rate, MB/s.
    opening_mbps: i64,
    /// Whether the later windows wrote slower than the first (burst credits
    /// ran out during the probe).
    burst: bool,
    /// Bytes written.
    bytes: usize,
}

/// Writes the probe file in `dir` and returns what it measured (see
/// [`measured_write_mbps`]); the file goes in any case.
fn probe_writes(dir: &Path) -> std::result::Result<Probed, String> {
    use std::io::Write as _;
    let path = dir.join(".sprig-write-probe");
    let run = || -> std::io::Result<Vec<(f64, usize)>> {
        let mut f = std::fs::File::create(&path)?;
        let piece: Vec<u8> = (0..1u32 << 20)
            .map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes()[2])
            .collect();
        let began = std::time::Instant::now();
        let mut written = 0;
        // (seconds since the start, bytes synced by then), at each sync.
        let mut marks = Vec::new();
        while written < PROBE_BYTES && began.elapsed() < PROBE_MAX {
            f.write_all(&piece)?;
            written += piece.len();
            if written % (8 << 20) == 0 {
                f.sync_data()?;
                marks.push((began.elapsed().as_secs_f64(), written));
            }
        }
        f.sync_data()?;
        marks.push((began.elapsed().as_secs_f64(), written));
        Ok(marks)
    };
    let r = run();
    let _ = std::fs::remove_file(&path);
    let marks = r.map_err(|e| format!("the probe failed: {e}"))?;
    let written = marks.last().map_or(0, |m| m.1);
    if written < PROBE_MIN_BYTES {
        return Err(format!("the probe wrote only {} MiB", written >> 20));
    }
    let p = sustained_mbps(&marks);
    if !PROBE_PLAUSIBLE_MBPS.contains(&p.mbps) {
        return Err(format!("an implausible {} MB/s", p.mbps));
    }
    Ok(p)
}

/// The rate a volume keeps up, from a probe's `marks` (seconds since its
/// start, bytes synced by then), SE2120. The marks are read in windows of
/// [`PROBE_WINDOW`]: with fewer than four (a fast volume) the rate is the
/// probe's overall one; when the median of the later half of the windows
/// is under [`PROBE_BURST_DROP`] of the first window's, the volume wrote
/// its first MiB on burst credits that ran out, and its rate is that
/// median; otherwise the overall rate.
#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
fn sustained_mbps(marks: &[(f64, usize)]) -> Probed {
    let (end, bytes) = marks.last().copied().unwrap_or((0.0, 0));
    let mb = |b: f64, t: f64| b / 1e6 / t.max(1e-6);
    let overall = mb(bytes as f64, end);
    let mut windows = Vec::new();
    let (mut t0, mut b0) = (0.0, 0usize);
    for &(t, b) in marks {
        if t - t0 >= PROBE_WINDOW {
            windows.push(mb((b - b0) as f64, t - t0));
            (t0, b0) = (t, b);
        }
    }
    let opening = windows.first().copied().unwrap_or(overall);
    let mut rate = overall;
    let mut burst = false;
    if windows.len() >= 4 {
        let mut later = windows[windows.len() / 2..].to_vec();
        later.sort_by(f64::total_cmp);
        let median = later[later.len() / 2];
        if median < opening * PROBE_BURST_DROP {
            rate = median;
            burst = true;
        }
    }
    Probed {
        mbps: rate.round() as i64,
        opening_mbps: opening.round() as i64,
        burst,
        bytes,
    }
}

/// What [`RocksStore::open`] needs.
#[derive(Clone)]
pub struct RocksOptions {
    /// Block cache bytes (data, index and filter blocks).
    pub block_cache_bytes: usize,
    /// Memtable bytes, charged to the block cache.
    pub memtable_bytes: usize,
    /// The rest of the tuning.
    pub tuning: crate::config::RocksTuning,
    /// The version GC rule compactions of `data` run, if any.
    pub gc: Option<GcRule>,
    /// The cache is resized live (a node memory governor sizes it): an LRU
    /// cache, which evicts at once when its capacity drops. Otherwise a
    /// `HyperClock` cache, which evicts only when something is inserted
    /// (SE904).
    pub resizable: bool,
    /// Seals every file RocksDB writes with this keyring's node key, through
    /// its encrypted environment (SE2023); `None`: plaintext.
    pub keyring: Option<std::sync::Arc<crate::crypt::Keyring>>,
}

impl std::fmt::Debug for RocksOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RocksOptions")
            .field("block_cache_bytes", &self.block_cache_bytes)
            .field("memtable_bytes", &self.memtable_bytes)
            .field("tuning", &self.tuning)
            .field("gc", &self.gc.is_some())
            .field("resizable", &self.resizable)
            .field("sealed", &self.keyring.is_some())
            .finish()
    }
}

impl Default for RocksOptions {
    fn default() -> Self {
        Self {
            block_cache_bytes: 256 << 20,
            memtable_bytes: 128 << 20,
            tuning: crate::config::RocksTuning::default(),
            gc: None,
            resizable: false,
            keyring: None,
        }
    }
}

/// Runs a [`CompactionGc`] rule as RocksDB's compaction filter.
struct GcFactory(GcRule);

struct GcFilter(GcDecider);

impl CompactionFilter for GcFilter {
    fn filter(&mut self, _level: u32, key: &[u8], value: &[u8]) -> CompactionDecision {
        if (self.0)(key, value) {
            CompactionDecision::Remove
        } else {
            CompactionDecision::Keep
        }
    }

    fn name(&self) -> &CStr {
        c"sprig.version_gc"
    }
}

impl CompactionFilterFactory for GcFactory {
    type Filter = GcFilter;

    fn create(&mut self, context: CompactionFilterContext) -> GcFilter {
        GcFilter(self.0.start(context.is_full_compaction))
    }

    fn name(&self) -> &CStr {
        c"sprig.version_gc"
    }
}

/// RocksDB behind [`SortedStore`].
pub struct RocksStore {
    /// Cursors kept for versioned point reads. Declared before `db`:
    /// fields drop in declaration order, so every kept cursor is destroyed
    /// while the database is still open.
    point_iters: PointIters,
    db: DB,
    cache: Cache,
    wbm: WriteBufferManager,
    /// The data column family's options, for SST files written to be
    /// ingested ([`RocksStore::write_sst`]).
    sst_opts: Options,
    /// The database's options: they hold the statistics the block cache's
    /// hit and miss counts come from.
    db_opts: Options,
    /// The block cache's share of the cache's capacity, bytes.
    block_bytes: AtomicUsize,
    /// The memtables' budget, bytes (also charged to the cache).
    memtable_bytes: AtomicUsize,
    /// Serialises capacity changes.
    resize: Mutex<()>,
}

impl std::fmt::Debug for RocksStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RocksStore")
            .field("path", &self.db.path())
            .finish_non_exhaustive()
    }
}

/// A cursor that outlives the call that built it. It never leaves its
/// [`RocksStore`], which destroys it before the database closes.
type KeptIter = DBRawIteratorWithThreadMode<'static, DB>;

/// How many pools each (column family, read tier) pair has: a thread uses
/// one, so threads rarely share a lock.
const POINT_POOLS: usize = 16;
/// Cursors one pool keeps. More than one only when several threads share a
/// pool.
const POINT_KEEP: usize = 4;

thread_local! {
    /// This thread's pool number.
    static POINT_POOL: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % POINT_POOLS
    };
}

/// Cursors kept between versioned point reads.
///
/// A point read of a versioned key is a seek (the newest version at or
/// below a timestamp), and building a cursor for one seek costs about as
/// much as the seek: RocksDB assembles the merge tree over the memtables
/// and every sorted run each time. A kept cursor is refreshed instead,
/// which only moves its read sequence while no flush or compaction has
/// happened since.
///
/// A kept cursor pins the memtables and files it was built over, so the
/// pools are emptied on every flush, every manual compaction and every
/// checkpointer tick ([`SortedStore::release_idle_reads`]): an idle
/// thread's cursor holds obsolete files for about a second at most.
struct PointIters {
    pools: Vec<Mutex<Vec<KeptIter>>>,
}

impl PointIters {
    fn new() -> Self {
        Self {
            pools: (0..Cf::ALL.len() * 2 * POINT_POOLS)
                .map(|_| Mutex::new(Vec::new()))
                .collect(),
        }
    }

    fn pool(&self, cf: Cf, tier: ReadTier) -> &Mutex<Vec<KeptIter>> {
        let kind = usize::from(cf == Cf::Local) * 2 + usize::from(tier == ReadTier::CacheOnly);
        &self.pools[kind * POINT_POOLS + POINT_POOL.with(|p| *p)]
    }

    fn take(&self, cf: Cf, tier: ReadTier) -> Option<KeptIter> {
        self.pool(cf, tier)
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
    }

    fn keep(&self, cf: Cf, tier: ReadTier, it: KeptIter) {
        let mut pool = self
            .pool(cf, tier)
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if pool.len() < POINT_KEEP {
            pool.push(it);
        }
    }

    /// Destroys every kept cursor.
    fn clear(&self) {
        for pool in &self.pools {
            let kept = std::mem::take(&mut *pool.lock().unwrap_or_else(PoisonError::into_inner));
            drop(kept);
        }
    }
}

fn rocks_err(e: &rust_rocksdb::Error, what: &str) -> SprigError {
    SprigError::internal(format!("storage: {what} failed: {e}"))
}

fn in_domain(k: &[u8]) -> bool {
    k.len() >= VERSION_LEN
}

fn cf_options(
    tuning: &crate::config::RocksTuning,
    memtable_bytes: usize,
    cache: &Cache,
    wbm: &WriteBufferManager,
    gc: Option<&GcRule>,
) -> Options {
    let mut t = BlockBasedOptions::default();
    t.set_block_cache(cache);
    t.set_block_size(tuning.block_size);
    t.set_format_version(6);
    t.set_bloom_filter(tuning.bloom_bits_per_key, false);
    t.set_whole_key_filtering(false);
    t.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
    t.set_partition_filters(true);
    t.set_metadata_block_size(4096);
    t.set_cache_index_and_filter_blocks(true);
    t.set_cache_index_and_filter_blocks_with_high_priority(true);
    t.set_pin_top_level_index_and_filter(true);
    t.set_pin_l0_filter_and_index_blocks_in_cache(true);

    let mut o = Options::default();
    o.set_block_based_table_factory(&t);
    o.set_prefix_extractor(SliceTransform::create(
        "sprig.strip_version",
        strip_version,
        Some(in_domain),
    ));
    o.set_memtable_prefix_bloom_ratio(0.1);
    o.set_write_buffer_manager(wbm);
    // At least four memtables fit in the budget.
    o.set_write_buffer_size(
        tuning
            .write_buffer_size
            .min(memtable_bytes / 4)
            .max(1 << 20),
    );
    o.set_max_write_buffer_number(4);
    o.set_target_file_size_base(tuning.target_file_size);
    o.set_compaction_style(DBCompactionStyle::Level);
    o.set_level_compaction_dynamic_level_bytes(true);
    o.set_level_zero_file_num_compaction_trigger(4);
    o.set_level_zero_slowdown_writes_trigger(20);
    o.set_level_zero_stop_writes_trigger(36);
    let top = if tuning.compress_top_levels {
        DBCompressionType::Lz4
    } else {
        DBCompressionType::None
    };
    o.set_compression_per_level(&[
        top,
        top,
        DBCompressionType::Lz4,
        DBCompressionType::Lz4,
        DBCompressionType::Lz4,
        DBCompressionType::Zstd,
        DBCompressionType::Zstd,
    ]);
    o.set_bottommost_compression_type(DBCompressionType::Zstd);
    if let Some(gc) = gc {
        o.set_compaction_filter_factory(GcFactory(Arc::clone(gc)));
    }
    o
}

thread_local! {
    /// Read options for point reads, one per tier, reused across calls.
    static GET_OPTS: RefCell<Option<[ReadOptions; 2]>> = const { RefCell::new(None) };
}

fn with_get_opts<R>(tier: ReadTier, f: impl FnOnce(&ReadOptions) -> R) -> R {
    GET_OPTS.with(|cell| {
        let mut slot = cell.borrow_mut();
        let opts = slot.get_or_insert_with(|| {
            let all = ReadOptions::default();
            let mut cached = ReadOptions::default();
            cached.set_read_tier(RocksTier::BlockCache);
            [all, cached]
        });
        f(&opts[usize::from(tier == ReadTier::CacheOnly)])
    })
}

impl RocksStore {
    /// Opens (or creates) the store under `path`.
    ///
    /// # Errors
    /// RocksDB failed to open.
    pub fn open(path: &Path, opts: &RocksOptions) -> Result<Self> {
        std::fs::create_dir_all(path).map_err(|e| {
            SprigError::internal(format!("storage: create {}", path.display())).with_source(e)
        })?;
        // The cache's capacity covers the memtables charged to it.
        let capacity = opts.block_cache_bytes + opts.memtable_bytes;
        let cache = if opts.resizable {
            Cache::new_lru_cache(capacity)
        } else {
            Cache::new_hyper_clock_cache(capacity, 0)
        };
        // No write stall: past its budget the manager flushes the largest
        // memtable instead. (A stall waits for a flush, and empty memtables'
        // arena reservations alone can exceed a small budget, so a stall
        // could wait forever.)
        let wbm = WriteBufferManager::new_write_buffer_manager_with_cache(
            opts.memtable_bytes,
            false,
            cache.clone(),
        );

        // Encryption at rest (SE2023): every file through RocksDB's encrypted
        // environment, sealed with the node key.
        let env = store_env(opts.keyring.as_ref(), path)?;
        let mut db_opts = Options::default();
        if let Some(env) = &env {
            db_opts.set_env(env);
        }
        db_opts.create_if_missing(true);
        db_opts.create_missing_column_families(true);
        db_opts.set_atomic_flush(true);
        db_opts.set_max_background_jobs(opts.tuning.background_jobs);
        db_opts.set_max_subcompactions(2);
        db_opts.set_bytes_per_sync(1 << 20);
        let strict = strict_writeback(std::env::var(STRICT_WRITEBACK_VAR).ok().as_deref());
        if strict {
            db_opts.set_strict_bytes_per_sync(true);
            db_opts.set_wal_bytes_per_sync(1 << 20);
            tracing::info!(path = %path.display(), "engine: strict write-back on ({STRICT_WRITEBACK_VAR})");
        }
        // Flush and compaction writes paced (SE1524, SE1539): on a volume
        // with a bandwidth cap (OCI block volumes) an unpaced compaction
        // takes the whole volume for seconds and the node's Raft log syncs
        // wait behind it. By default a share of the volume's measured rate.
        let cap = CompactionCap::parse(std::env::var(COMPACTION_MBPS_VAR).ok().as_deref());
        match cap.resolve(path) {
            CompactionCap::None | CompactionCap::Measure => {}
            CompactionCap::Fixed(mb) => {
                db_opts.set_ratelimiter(mb << 20, 100_000, 10);
                // A slowdown below what compactions take out (SE2124).
                db_opts.set_delayed_write_rate(slowdown_rate(mb));
                // The process's background-write budget learns the volume
                // and the store's share of it (SE1966; measured once per
                // volume, so this reads the result just taken).
                if cap == CompactionCap::Measure
                    && let Ok(vol) = measured_write_mbps(path)
                {
                    sprig_common::diskpace::background().set_volume(
                        u64::try_from(vol).unwrap_or(0) << 20,
                        u64::try_from(mb).unwrap_or(0) << 20,
                    );
                }
            }
            CompactionCap::Auto(mb) => db_opts.set_auto_tuned_ratelimiter(mb << 20, 100_000, 10),
        }
        // Paced background writers (snapshot builds, raft-engine's
        // rewrites, the archive) give way to this store's flushes and
        // compactions (SE1966).
        db_opts.add_event_listener(BackgroundJobs);
        db_opts.set_write_buffer_manager(&wbm);
        db_opts.set_avoid_flush_during_shutdown(opts.tuning.avoid_flush_on_close);
        // Tickers only (cheap): the memory governor reads the block
        // cache's hits, misses and bytes read; `statistics` asks for the
        // histograms and timers too.
        db_opts.enable_statistics();
        db_opts.set_statistics_level(if opts.tuning.statistics {
            rust_rocksdb::statistics::StatsLevel::ExceptTimers
        } else {
            rust_rocksdb::statistics::StatsLevel::ExceptHistogramOrTimers
        });

        let cfs = Cf::ALL
            .iter()
            .map(|cf| {
                let gc = if *cf == Cf::Data {
                    opts.gc.as_ref()
                } else {
                    None
                };
                ColumnFamilyDescriptor::new(
                    cf.name(),
                    cf_options(&opts.tuning, opts.memtable_bytes, &cache, &wbm, gc),
                )
            })
            .collect::<Vec<_>>();
        let db = DB::open_cf_descriptors(&db_opts, path, cfs).map_err(|e| rocks_err(&e, "open"))?;
        let mut sst_opts = cf_options(&opts.tuning, opts.memtable_bytes, &cache, &wbm, None);
        // SST files written for ingestion are sealed like the store's own.
        if let Some(env) = &env {
            sst_opts.set_env(env);
        }
        // SST files written for ingestion (a snapshot restore stages GBs)
        // go to disk as they are written, not in one burst of dirty pages
        // that makes the kernel throttle every writer of the host.
        sst_opts.set_bytes_per_sync(1 << 20);
        sst_opts.set_strict_bytes_per_sync(strict);
        // LZ4 throughout: an SST writer compresses on its caller's thread and
        // would otherwise take the column family's bottom-level zstd (a 3.2 GB
        // staged restore ran at about 56 MB/s). Compactions recompress what
        // reaches the bottom anyway.
        sst_opts.set_compression_per_level(&[]);
        sst_opts.set_compression_type(DBCompressionType::Lz4);
        sst_opts.set_bottommost_compression_type(DBCompressionType::Lz4);
        Ok(Self {
            point_iters: PointIters::new(),
            db,
            cache,
            wbm,
            sst_opts,
            db_opts,
            block_bytes: AtomicUsize::new(opts.block_cache_bytes),
            memtable_bytes: AtomicUsize::new(opts.memtable_bytes),
            resize: Mutex::new(()),
        })
    }

    /// Sets the block cache's size, live: past it the cache evicts at once.
    pub fn set_block_cache_bytes(&self, bytes: usize) {
        let _g = self.resize.lock().unwrap_or_else(PoisonError::into_inner);
        self.block_bytes.store(bytes, Ordering::Relaxed);
        self.apply_capacity();
    }

    /// Sets the memtables' budget, live: past it the write buffer manager
    /// flushes the largest memtable.
    pub fn set_memtable_bytes(&self, bytes: usize) {
        let _g = self.resize.lock().unwrap_or_else(PoisonError::into_inner);
        let bytes = bytes.max(1 << 20);
        self.memtable_bytes.store(bytes, Ordering::Relaxed);
        self.wbm.set_buffer_size(bytes);
        self.apply_capacity();
    }

    fn apply_capacity(&self) {
        // The cache's capacity covers the memtables charged to it.
        let cap =
            self.block_bytes.load(Ordering::Relaxed) + self.memtable_bytes.load(Ordering::Relaxed);
        let mut c = self.cache.clone();
        c.set_capacity(cap);
    }

    /// The block cache's size and the memtables' budget now, bytes.
    #[must_use]
    pub fn memory_limits(&self) -> (usize, usize) {
        (
            self.block_bytes.load(Ordering::Relaxed),
            self.memtable_bytes.load(Ordering::Relaxed),
        )
    }

    /// The block cache for the memory governor: bytes held (without the
    /// memtables' reservations), hits, misses, and bytes read into it.
    #[must_use]
    pub fn block_cache_stats(&self) -> sprig_common::memgov::Stats {
        use rust_rocksdb::statistics::Ticker;
        let used = self
            .cache
            .get_usage()
            .saturating_sub(self.wbm.get_dummy_entries_in_cache_usage());
        sprig_common::memgov::Stats {
            used: used as u64,
            hits: self.db_opts.get_ticker_count(Ticker::BlockCacheHit),
            misses: self.db_opts.get_ticker_count(Ticker::BlockCacheMiss),
            miss_bytes: self.db_opts.get_ticker_count(Ticker::BlockCacheBytesWrite),
        }
    }

    /// The memtables for the memory governor: bytes held.
    #[must_use]
    pub fn memtable_stats(&self) -> sprig_common::memgov::Stats {
        sprig_common::memgov::Stats {
            used: self.wbm.get_usage() as u64,
            ..sprig_common::memgov::Stats::default()
        }
    }

    fn cf(&self, cf: Cf) -> &ColumnFamily {
        // Every Cf is created at open, so the handle exists.
        #[allow(clippy::expect_used)]
        self.db
            .cf_handle(cf.name())
            .expect("column family opened at start")
    }

    /// A cursor for one versioned point read: a kept one moved to the
    /// database's latest state, or a new one.
    fn point_iter(&self, cf: Cf, tier: ReadTier) -> KeptIter {
        if let Some(mut it) = self.point_iters.take(cf, tier)
            && it.refresh().is_ok()
        {
            return it;
        }
        let mut ro = ReadOptions::default();
        ro.set_prefix_same_as_start(true);
        if tier == ReadTier::CacheOnly {
            ro.set_read_tier(RocksTier::BlockCache);
        }
        let it = self.db.raw_iterator_cf_opt(self.cf(cf), ro);
        // SAFETY: only the lifetime changes. The cursor records the
        // database as a `PhantomData` borrow and reads nothing through it;
        // what must hold is that the cursor is destroyed before the
        // database closes. It never leaves this store: it is used inside
        // `get_version` and kept in `point_iters`, which is declared
        // before `db` and so dropped first.
        #[allow(unsafe_code)]
        unsafe {
            std::mem::transmute::<DBRawIteratorWithThreadMode<'_, DB>, KeptIter>(it)
        }
    }

    fn prop(&self, cf: Cf, name: &str) -> u64 {
        self.db
            .property_int_value_cf(self.cf(cf), name)
            .ok()
            .flatten()
            .unwrap_or(0)
    }

    /// Writes `entries` (ascending keys of the data column family) into a
    /// new SST file at `path`, with the data column family's table options,
    /// so the file can be ingested as it is.
    ///
    /// # Errors
    /// RocksDB failed to write the file.
    pub fn write_sst(&self, path: &Path, entries: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        let mut w = SstFileWriter::create(&self.sst_opts);
        w.open(path).map_err(|e| rocks_err(&e, "sst open"))?;
        for (k, v) in entries {
            w.put(k, v).map_err(|e| rocks_err(&e, "sst put"))?;
        }
        w.finish().map_err(|e| rocks_err(&e, "sst finish"))
    }

    /// A new SST file at `path` to fill entry by entry (ascending keys of the
    /// data column family), with the data column family's table options,
    /// so it can be ingested as it is ([`RocksStore::write_sst`] for a
    /// whole list at once).
    ///
    /// # Errors
    /// RocksDB failed to create the file.
    pub fn sst_sink(&self, path: &Path) -> Result<SstSink<'_>> {
        let mut w = SstFileWriter::create(&self.sst_opts);
        w.open(path).map_err(|e| rocks_err(&e, "sst open"))?;
        Ok(SstSink { w })
    }

    /// Moves SST files into `cf` (they become part of the store at once,
    /// durable, without a rewrite).
    ///
    /// # Errors
    /// RocksDB refused the files.
    pub fn ingest_sst(&self, cf: Cf, paths: &[std::path::PathBuf]) -> Result<()> {
        let mut o = IngestExternalFileOptions::default();
        o.set_move_files(true);
        self.db
            .ingest_external_file_cf_opts(self.cf(cf), &o, paths.to_vec())
            .map_err(|e| rocks_err(&e, "ingest"))
    }

    /// RocksDB's statistics dump, when statistics are on.
    #[must_use]
    pub fn statistics(&self) -> Option<String> {
        self.db.property_value("rocksdb.stats").ok().flatten()
    }
}

/// An SST file being written for ingestion ([`RocksStore::sst_sink`]).
pub struct SstSink<'a> {
    w: SstFileWriter<'a>,
}

impl SstSink<'_> {
    /// Adds an entry; keys must come in ascending order.
    ///
    /// # Errors
    /// RocksDB refused it (a key out of order).
    pub fn put(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        self.w.put(k, v).map_err(|e| rocks_err(&e, "sst put"))
    }

    /// Adds a range deletion of `[start, end)`. Once ingested it deletes the
    /// store's older entries there, never this file's own.
    ///
    /// # Errors
    /// RocksDB refused it.
    pub fn delete_range(&mut self, start: &[u8], end: &[u8]) -> Result<()> {
        self.w
            .delete_range(start, end)
            .map_err(|e| rocks_err(&e, "sst delete range"))
    }

    /// Finishes the file.
    ///
    /// # Errors
    /// RocksDB failed to write it.
    pub fn finish(mut self) -> Result<()> {
        self.w.finish().map_err(|e| rocks_err(&e, "sst finish"))
    }
}

fn read_result<T>(r: std::result::Result<T, rust_rocksdb::Error>, what: &str) -> Result<Read<T>> {
    match r {
        Ok(v) => Ok(Read::Ready(v)),
        Err(e) if e.kind() == ErrorKind::Incomplete => Ok(Read::WouldBlock),
        Err(e) => Err(rocks_err(&e, what)),
    }
}

impl SortedStore for RocksStore {
    fn get(&self, cf: Cf, key: &[u8], tier: ReadTier) -> Result<Read<Option<Bytes>>> {
        let h = self.cf(cf);
        with_get_opts(tier, |o| {
            let r = self
                .db
                .get_pinned_cf_opt(h, key, o)
                .map(|v| v.map(|s| Bytes::copy_from_slice(&s)));
            read_result(r, "get")
        })
    }

    fn get_into(
        &self,
        cf: Cf,
        key: &[u8],
        tier: ReadTier,
        out: &mut Vec<u8>,
    ) -> Result<Read<bool>> {
        out.clear();
        let h = self.cf(cf);
        with_get_opts(tier, |o| {
            let r = self.db.get_pinned_cf_opt(h, key, o).map(|v| match v {
                Some(s) => {
                    out.extend_from_slice(&s);
                    true
                }
                None => false,
            });
            read_result(r, "get")
        })
    }

    fn get_version(
        &self,
        cf: Cf,
        logical: &[u8],
        at: Ts,
        tier: ReadTier,
        out: &mut Vec<u8>,
    ) -> Result<Read<Option<Ts>>> {
        let seek = keys::versioned(logical, at);
        let mut it = self.point_iter(cf, tier);
        it.seek(&seek);
        let found = match it.key() {
            Some(k) if k.len() == logical.len() + VERSION_LEN && k.starts_with(logical) => {
                keys::split_version(k).map(|(_, ts)| ts)
            }
            Some(_) => None,
            None => {
                // The end of the prefix, a block outside the cache
                // (`WouldBlock`), or an error. A cursor that failed isn't
                // kept.
                return match read_result(it.status(), "get")? {
                    Read::Ready(()) => {
                        self.point_iters.keep(cf, tier, it);
                        Ok(Read::Ready(None))
                    }
                    Read::WouldBlock => Ok(Read::WouldBlock),
                };
            }
        };
        if found.is_some() {
            out.clear();
            out.extend_from_slice(it.value().unwrap_or(&[]));
        }
        self.point_iters.keep(cf, tier, it);
        Ok(Read::Ready(found))
    }

    fn release_idle_reads(&self) {
        self.point_iters.clear();
    }

    fn get_versions(
        &self,
        cf: Cf,
        logicals: &[&[u8]],
        at: Ts,
        tier: ReadTier,
    ) -> Result<Read<super::Versions>> {
        // One cursor (taken and refreshed once) for every key: the keys'
        // order makes neighbouring seeks share blocks.
        let mut it = self.point_iter(cf, tier);
        let mut out = Vec::with_capacity(logicals.len());
        let mut seek = Vec::new();
        for logical in logicals {
            seek.clear();
            seek.extend_from_slice(&keys::versioned(logical, at));
            it.seek(&seek);
            match it.key() {
                Some(k) if k.len() == logical.len() + VERSION_LEN && k.starts_with(logical) => {
                    let ts = keys::split_version(k).map(|(_, ts)| ts);
                    out.push(ts.map(|ts| (ts, Bytes::copy_from_slice(it.value().unwrap_or(&[])))));
                }
                Some(_) => out.push(None),
                None => match read_result(it.status(), "get")? {
                    Read::Ready(()) => out.push(None),
                    Read::WouldBlock => return Ok(Read::WouldBlock),
                },
            }
        }
        self.point_iters.keep(cf, tier, it);
        Ok(Read::Ready(out))
    }

    fn multi_get(
        &self,
        cf: Cf,
        keys: &[&[u8]],
        tier: ReadTier,
    ) -> Result<Read<Vec<Option<Bytes>>>> {
        let h = self.cf(cf);
        with_get_opts(tier, |o| {
            let res = self
                .db
                .batched_multi_get_cf_opt(h, keys.iter().copied(), false, o);
            let mut out = Vec::with_capacity(keys.len());
            for r in res {
                match read_result(r, "multi_get")? {
                    Read::Ready(v) => out.push(v.map(|s| Bytes::copy_from_slice(&s))),
                    Read::WouldBlock => return Ok(Read::WouldBlock),
                }
            }
            Ok(Read::Ready(out))
        })
    }

    fn iter(&self, cf: Cf, opts: IterOpts) -> Box<dyn StoreIter + '_> {
        let mut ro = ReadOptions::default();
        if let Some(l) = opts.lower {
            ro.set_iterate_lower_bound(l);
        }
        if let Some(u) = opts.upper {
            ro.set_iterate_upper_bound(u);
        }
        if opts.prefix_same_as_start {
            ro.set_prefix_same_as_start(true);
        } else {
            ro.set_total_order_seek(true);
        }
        if opts.tier == ReadTier::CacheOnly {
            ro.set_read_tier(RocksTier::BlockCache);
        }
        if opts.no_cache_fill {
            ro.fill_cache(false);
        }
        Box::new(RocksIter {
            it: self.db.raw_iterator_cf_opt(self.cf(cf), ro),
        })
    }

    fn write(&self, batch: &StoreBatch, wal: WalMode) -> Result<()> {
        let mut wb = WriteBatch::with_capacity_bytes(batch.bytes() + 16 * batch.ops().len());
        for op in batch.ops() {
            match op {
                BatchOp::Put { cf, key, value } => wb.put_cf(self.cf(*cf), key, value),
                BatchOp::Delete { cf, key } => wb.delete_cf(self.cf(*cf), key),
                BatchOp::DeleteRange { cf, start, end } => {
                    if start < end {
                        wb.delete_range_cf(self.cf(*cf), start, end);
                    }
                }
            }
        }
        let mut wo = WriteOptions::default();
        match wal {
            WalMode::Off => wo.disable_wal(true),
            WalMode::On => {}
            WalMode::Sync => wo.set_sync(true),
        }
        self.db
            .write_opt(&wb, &wo)
            .map_err(|e| rocks_err(&e, "write"))
    }

    fn flush_all(&self) -> Result<()> {
        let mut fo = FlushOptions::default();
        fo.set_wait(true);
        let handles: Vec<&ColumnFamily> = Cf::ALL.iter().map(|c| self.cf(*c)).collect();
        let r = self
            .db
            .flush_cfs_opt(&handles, &fo)
            .map_err(|e| rocks_err(&e, "flush"));
        // Kept cursors pin the memtables just flushed.
        self.point_iters.clear();
        r
    }

    fn compact_all(&self) -> Result<()> {
        let mut co = CompactOptions::default();
        co.set_bottommost_level_compaction(BottommostLevelCompaction::Force);
        co.set_exclusive_manual_compaction(false);
        for cf in Cf::ALL {
            self.db
                .compact_range_cf_opt(self.cf(cf), None::<&[u8]>, None::<&[u8]>, &co);
        }
        // Kept cursors pin the files just compacted away.
        self.point_iters.clear();
        Ok(())
    }

    fn compact_range(&self, cf: Cf, range: &KeyRange) -> Result<()> {
        let mut co = CompactOptions::default();
        co.set_bottommost_level_compaction(BottommostLevelCompaction::Force);
        co.set_exclusive_manual_compaction(false);
        // RocksDB flushes the memtables that overlap the range first.
        self.db.compact_range_cf_opt(
            self.cf(cf),
            Some(range.start.as_slice()),
            range.end.as_deref(),
            &co,
        );
        // Kept cursors pin the files just compacted away.
        self.point_iters.clear();
        Ok(())
    }

    fn approx_size(&self, cf: Cf, range: &KeyRange) -> u64 {
        let end = range.end.clone().unwrap_or_else(|| vec![0xFF; 32]);
        self.db
            .get_approximate_sizes_cf(self.cf(cf), &[rust_rocksdb::Range::new(&range.start, &end)])
            .ok()
            .and_then(|v| v.first().copied())
            .unwrap_or(0)
    }

    fn approx_size_all(&self, cf: Cf, range: &KeyRange) -> u64 {
        let end = range.end.clone().unwrap_or_else(|| vec![0xFF; 32]);
        self.db
            .get_approximate_sizes_cf_with_flags(
                self.cf(cf),
                rust_rocksdb::SizeApproximationFlags::INCLUDE_FILES
                    | rust_rocksdb::SizeApproximationFlags::INCLUDE_MEMTABLE,
                &[rust_rocksdb::Range::new(&range.start, &end)],
            )
            .ok()
            .and_then(|v| v.first().copied())
            .unwrap_or(0)
    }

    fn stats(&self) -> StoreStats {
        let mut s = StoreStats {
            block_cache_bytes: self.cache.get_usage() as u64,
            ..StoreStats::default()
        };
        for cf in Cf::ALL {
            s.memtable_bytes += self.prop(cf, "rocksdb.cur-size-all-mem-tables");
            s.table_readers_bytes += self.prop(cf, "rocksdb.estimate-table-readers-mem");
            s.sst_bytes += self.prop(cf, "rocksdb.live-sst-files-size");
            s.keys += self.prop(cf, "rocksdb.estimate-num-keys");
        }
        let _ = self.wbm.get_usage();
        s
    }
}

struct RocksIter<'a> {
    it: DBRawIteratorWithThreadMode<'a, DB>,
}

impl StoreIter for RocksIter<'_> {
    fn seek(&mut self, key: &[u8]) {
        self.it.seek(key);
    }
    fn seek_for_prev(&mut self, key: &[u8]) {
        self.it.seek_for_prev(key);
    }
    fn seek_to_first(&mut self) {
        self.it.seek_to_first();
    }
    fn seek_to_last(&mut self) {
        self.it.seek_to_last();
    }
    fn valid(&self) -> bool {
        self.it.valid()
    }
    fn key(&self) -> &[u8] {
        self.it.key().unwrap_or(&[])
    }
    fn value(&self) -> &[u8] {
        self.it.value().unwrap_or(&[])
    }
    fn next(&mut self) {
        self.it.next();
    }
    fn prev(&mut self) {
        self.it.prev();
    }
    fn status(&self) -> Result<Read<()>> {
        read_result(self.it.status(), "iterate")
    }
}

#[cfg(test)]
mod pacing_tests {
    use super::*;

    /// SE2125: strict write-back is off unless set to on, 1 or true.
    #[test]
    fn compaction_io_idle_is_off_unless_set() {
        assert!(!compaction_io_idle(None));
        assert!(!compaction_io_idle(Some("off")));
        assert!(!compaction_io_idle(Some("idle please")));
        assert!(compaction_io_idle(Some("on")));
        assert!(compaction_io_idle(Some(" TRUE ")));
    }

    #[test]
    fn strict_writeback_is_off_unless_set() {
        assert!(!strict_writeback(None));
        assert!(!strict_writeback(Some("off")));
        assert!(!strict_writeback(Some("yes please")));
        assert!(strict_writeback(Some("on")));
        assert!(strict_writeback(Some(" TRUE ")));
        assert!(strict_writeback(Some("1")));
    }

    /// SE1539: unset and `auto` measure the volume; `auto:N`, `N`, `off`
    /// and `0` are taken as given; anything else measures (and warns).
    #[test]
    fn the_compaction_setting_parses() {
        assert_eq!(CompactionCap::parse(None), CompactionCap::Measure);
        assert_eq!(CompactionCap::parse(Some(" ")), CompactionCap::Measure);
        assert_eq!(CompactionCap::parse(Some("auto")), CompactionCap::Measure);
        assert_eq!(
            CompactionCap::parse(Some("auto:120")),
            CompactionCap::Auto(120)
        );
        assert_eq!(CompactionCap::parse(Some("40")), CompactionCap::Fixed(40));
        assert_eq!(CompactionCap::parse(Some("off")), CompactionCap::None);
        assert_eq!(CompactionCap::parse(Some("0")), CompactionCap::None);
        assert_eq!(CompactionCap::parse(Some("fast")), CompactionCap::Measure);
        // Given caps aren't measured.
        let d = std::env::temp_dir();
        assert_eq!(CompactionCap::Fixed(7).resolve(&d), CompactionCap::Fixed(7));
        assert_eq!(CompactionCap::None.resolve(&d), CompactionCap::None);
    }

    /// SE2120: a probe that ran out of burst credits reads the rate after
    /// them; a steady or fast volume reads its overall rate.
    #[test]
    fn a_probe_reads_the_rate_after_a_burst() {
        // (seconds, bytes) at every 8 MiB sync of a volume at `mbps`.
        let marks = |rates: &[(f64, f64)]| {
            let (mut t, mut b, mut out) = (0.0, 0usize, Vec::new());
            for &(secs, mbps) in rates {
                let end = t + secs;
                while t < end {
                    let dt = 8.0 * 1_048_576.0 / (mbps * 1e6);
                    t += dt;
                    b += 8 << 20;
                    out.push((t, b));
                }
            }
            out
        };
        // OCI's 200 GB / 20 VPU volume as seen 11 Dec: ~330 MB/s for a while,
        // then ~120 MB/s.
        let p = sustained_mbps(&marks(&[(0.6, 330.0), (2.4, 120.0)]));
        assert!(p.burst, "{p:?}");
        assert!((110..=130).contains(&p.mbps), "{p:?}");
        assert!(p.opening_mbps > 300, "{p:?}");
        // A steady volume: its overall rate, no burst.
        let p = sustained_mbps(&marks(&[(3.0, 120.0)]));
        assert!(!p.burst && (115..=125).contains(&p.mbps), "{p:?}");
        // A fast volume (512 MiB in ~0.3 s): too few windows, the overall rate.
        let p = sustained_mbps(&marks(&[(0.3, 1800.0)]));
        assert!(!p.burst && p.mbps > 1500, "{p:?}");
        // A burst that outlasts the probe can't be told from the volume.
        let p = sustained_mbps(&marks(&[(3.0, 330.0)]));
        assert!(!p.burst && p.mbps > 300, "{p:?}");
        assert_eq!(sustained_mbps(&[]).mbps, 0);
    }

    /// SE2124: a slowdown takes writes in at a quarter of the compaction
    /// cap (at least 8 MiB/s), and a store with a cap opens with it, where
    /// before RocksDB took the cap itself.
    #[test]
    fn writes_slow_below_the_compaction_cap() {
        // OCI's ~120 MB/s volume at 60%: 72 MiB/s compactions, 18 MiB/s writes.
        assert_eq!(slowdown_rate(72), 18 << 20);
        assert_eq!(slowdown_rate(1200), 300 << 20);
        assert_eq!(slowdown_rate(20), 8 << 20);
        assert_eq!(slowdown_rate(0), 8 << 20);
        let dir = crate::testutil::TempDir::new("slowdown");
        let opts = RocksOptions {
            block_cache_bytes: 4 << 20,
            memtable_bytes: 4 << 20,
            ..RocksOptions::default()
        };
        drop(RocksStore::open(dir.path(), &opts).unwrap());
        let cap = CompactionCap::parse(std::env::var(COMPACTION_MBPS_VAR).ok().as_deref());
        let CompactionCap::Fixed(mb) = cap.resolve(dir.path()) else {
            // No cap here (a tmpfs, or set off): RocksDB's own default.
            return;
        };
        let log = std::fs::read_to_string(dir.path().join("LOG")).unwrap();
        let want = format!("Options.delayed_write_rate : {}", slowdown_rate(mb));
        assert!(
            log.lines().any(|l| l.trim_end().ends_with(&want)),
            "{want} not in the LOG (cap {mb} MiB/s)"
        );
    }

    /// SE1539: a tmpfs (or any non-block) volume isn't measured, so a test's
    /// or a laptop's store opens without a cap and without a probe; a
    /// measurement, when there is one, is cached per volume and plausible.
    #[test]
    fn only_block_volumes_are_measured_once() {
        if std::path::Path::new("/dev/shm").is_dir()
            && std::fs::read_to_string("/proc/self/mounts")
                .is_ok_and(|m| m.contains(" /dev/shm tmpfs"))
        {
            let e = probe_volume(std::path::Path::new("/dev/shm")).unwrap_err();
            assert!(e.contains("tmpfs"), "{e}");
        }
        let d = std::env::temp_dir();
        let a = measured_write_mbps(&d);
        let b = measured_write_mbps(&d);
        assert_eq!(a, b, "measured once per volume");
        if let Ok(mb) = a {
            assert!(PROBE_PLAUSIBLE_MBPS.contains(&mb));
        }
        assert!(
            !d.join(".sprig-write-probe").exists(),
            "the probe file goes"
        );
    }
}
