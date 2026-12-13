//! The disk form of a vector index ([`sprig_vector::disk`]): the index's
//! copy is a file of node blocks read through a page cache, with only the
//! compressed vectors in memory, and a small in-memory layer of the changes
//! since that file was written.
//!
//! ```text
//! <index dir>/base-g<seq>.vg   the file of one generation (written once, renamed in)
//!             base-g<seq>.new  a generation being written (its temporary: .tmp)
//!             state.bin        the changes since: the in-memory layer and the dead
//!                              marks, with the log index they cover (saved like graph.bin)
//!             cleared          a clear's marker: generations up to the number it
//!                              holds are void (never opened, removed when seen)
//! ```
//!
//! - **Clear** (a range delete over the table, a snapshot install): the
//!   marker is written and synced first, then every voided generation,
//!   `state.bin` and leftover temporaries go; a build under way is
//!   cancelled and its file is never put in place (ED-116).
//!
//! - **When:** an in-memory graph passes [`DISK_AT`] vectors (a small index
//!   stays a graph in memory, saved to `graph.bin`); from then on the index
//!   stays in the disk form.
//! - **Merges:** when the changes since the file pass a quarter of it (at
//!   least [`MERGE_MIN`]), a thread writes the next generation from the
//!   live nodes and the in-memory layer while the worker goes on; the
//!   changes made meanwhile are replayed onto it before it replaces the old
//!   one, as an in-memory graph's rebuild does.
//! - **Restart:** the latest generation is opened (only its compressed
//!   vectors and key index are read) and `state.bin` loaded; the log is
//!   replayed from the index it covers.

use std::path::{Path, PathBuf};

use sprig_vector::Metric;
use sprig_vector::disk::{BuildOpts, DiskIndex, OpenOpts, Rebuild};
use sprig_vector::hnsw::Graph;
use sprig_vector::quant::CodeKind;
use sprig_vector::store::{self, Store};
use sprig_vector::vamana;

/// Vectors past which an in-memory graph moves to the disk form
/// (`SPRIG_VECTOR_DISK_AT` sets it for live tests). Back on since a clear
/// voids and removes the disk form's files (ai-review18 H1, ED-116).
pub(crate) const DISK_AT: usize = 100_000;
/// The fewest changes a merge waits for.
pub(crate) const MERGE_MIN: usize = 10_000;
/// The changes reach a quarter of the file's nodes before a merge.
const MERGE_SHARE_INV: usize = 4;
/// The state file's name.
pub(crate) const STATE: &str = "state.bin";

/// Tests: smaller limits per tenant `(tenant, disk at, merge min)`.
#[cfg(test)]
pub(crate) static TEST_LIMITS: std::sync::Mutex<Vec<(u64, usize, usize)>> =
    std::sync::Mutex::new(Vec::new());

/// Vectors past which a graph of `tenant` moves to the disk form
/// (`SPRIG_VECTOR_DISK_AT` sets it for live tests), and the fewest changes
/// a merge waits for.
pub(crate) fn limits(tenant: u64) -> (usize, usize) {
    #[cfg(test)]
    if let Some((_, at, min)) = TEST_LIMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|x| x.0 == tenant)
    {
        return (*at, *min);
    }
    let _ = tenant;
    let at = std::env::var("SPRIG_VECTOR_DISK_AT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DISK_AT)
        .max(1);
    (at, MERGE_MIN)
}

/// How a generation is built: Vamana R 64, L 100, α 1.2, one pass, PQ codes
/// of one byte per 8 dimensions.
pub(crate) fn build_opts(metric: Metric, threads: usize) -> BuildOpts {
    let mut o = BuildOpts::new(metric);
    o.graph = vamana::Params {
        r: 64,
        l: 100,
        alpha: 1.2,
        passes: 1,
        threads,
    };
    o.codes = vec![CodeKind::Pq];
    o.budget = 2 << 30;
    o
}

fn open_opts() -> OpenOpts {
    OpenOpts {
        codes: CodeKind::Pq,
        resident: false,
        cache: sprig_vector::disk::DEFAULT_CACHE,
    }
}

/// The path of generation `seq`'s file.
pub(crate) fn base_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("base-g{seq}.vg"))
}

/// The marker of a clear: every generation up to the number it holds is
/// void, whatever is still on disk.
pub(crate) const CLEARED: &str = "cleared";

/// Tests: generation writes into these directories fail (as on a full
/// disk).
#[cfg(test)]
pub(crate) static FAIL_BUILDS: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// Tests: generation writes into these directories wait this long first,
/// as on a busy host (rows keep coming while a generation builds).
#[cfg(test)]
pub(crate) static SLOW_BUILDS: std::sync::Mutex<Vec<(PathBuf, std::time::Duration)>> =
    std::sync::Mutex::new(Vec::new());

/// Tests: stop a clear right after its marker, as a kill would.
#[cfg(test)]
pub(crate) static STOP_AFTER_MARKER: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The generation a file of a generation belongs to: `base-g<n>.vg`, its
/// staging name `base-g<n>.new` and their temporaries `base-g<n>.tmp`.
fn seq_of(name: &str) -> Option<u64> {
    let r = name.strip_prefix("base-g")?;
    let n = r
        .strip_suffix(".vg")
        .or_else(|| r.strip_suffix(".new"))
        .or_else(|| r.strip_suffix(".tmp"))?;
    n.parse().ok()
}

/// The generation a clear voided up to (0: none).
pub(crate) fn cleared_through(dir: &Path) -> u64 {
    std::fs::read_to_string(dir.join(CLEARED))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

/// The highest generation any file in `dir` belongs to.
fn max_listed(dir: &Path) -> u64 {
    std::fs::read_dir(dir).map_or(0, |rd| {
        rd.flatten()
            .filter_map(|e| seq_of(&e.file_name().to_string_lossy()))
            .max()
            .unwrap_or(0)
    })
}

fn sync_dir(dir: &Path) {
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
}

/// The newest generation's file in `dir` that no clear voided, and its number.
pub(crate) fn latest_base(dir: &Path) -> Option<(u64, PathBuf)> {
    let void = cleared_through(dir);
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let seq = name
                .strip_prefix("base-g")?
                .strip_suffix(".vg")?
                .parse()
                .ok()?;
            (seq > void).then(|| (seq, e.path()))
        })
        .max_by_key(|x| x.0)
}

/// Removes every generation's file but `keep`'s, the in-memory graph's
/// file, and what a killed build left.
pub(crate) fn remove_old(dir: &Path, keep: u64) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let old = seq_of(&name).is_some_and(|n| n != keep);
        if old || name == "graph.bin" || name == "graph.tmp" {
            let _ = std::fs::remove_file(e.path());
        }
    }
    sync_dir(dir);
}

/// Removes what a clear voided (generations up to its marker) and what no
/// running build owns any more (staging and temporary files); the state
/// goes too when no generation is left. Called at a clear and at open.
fn remove_void(dir: &Path) {
    let void = cleared_through(dir);
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let ext = Path::new(&name).extension().and_then(|x| x.to_str());
        let leftover = ext == Some("new")
            || (name.starts_with("base-g") && ext == Some("tmp"))
            || name == "cleared.tmp";
        if seq_of(&name).is_some_and(|n| n <= void) || leftover {
            let _ = std::fs::remove_file(e.path());
        }
    }
    if latest_base(dir).is_none() {
        let _ = std::fs::remove_file(dir.join(STATE));
    }
    sync_dir(dir);
}

/// Voids the disk form in `dir` durably, then removes its files: a marker
/// naming the highest generation present (or `building`, a build under
/// way) is written and synced first, so a kill before the removals can't
/// bring the old generation back (an open honours the marker). Nothing to
/// do when no generation was ever written.
///
/// # Errors
/// The marker couldn't be written (the clear fails, and the index with it).
pub(crate) fn clear_files(dir: &Path, building: u64) -> std::io::Result<()> {
    let upto = max_listed(dir).max(cleared_through(dir)).max(building);
    if upto == 0 && !dir.join(STATE).exists() {
        return Ok(());
    }
    let tmp = dir.join("cleared.tmp");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(upto.to_string().as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, dir.join(CLEARED))?;
    sync_dir(dir);
    #[cfg(test)]
    if STOP_AFTER_MARKER.load(std::sync::atomic::Ordering::SeqCst) {
        return Ok(());
    }
    remove_void(dir);
    Ok(())
}

/// The disk form saved in `dir`, with the log index its state covers (0:
/// no state, the rows are read again over it). Generations a clear voided
/// are removed first, and never opened.
///
/// # Errors
/// The newest file is damaged or can't be read.
pub(crate) fn open(dir: &Path) -> std::io::Result<Option<(Store, u64)>> {
    remove_void(dir);
    let Some((_, path)) = latest_base(dir) else {
        return Ok(None);
    };
    let mut d = DiskIndex::open(&path, &open_opts())?;
    let saved = match d.load_state(&dir.join(STATE)) {
        Ok(meta) => <[u8; 8]>::try_from(meta.as_slice()).map_or(0, u64::from_le_bytes),
        Err(e) => {
            tracing::info!(dir = %dir.display(), error = %e, "vector index: no usable state beside its file; its rows are read again");
            0
        }
    };
    Ok(Some((Store::Disk(Box::new(d)), saved)))
}

/// What a background job builds a generation from.
pub(crate) enum Source {
    /// An in-memory graph's copy (it moves to the disk form).
    Graph(Box<Graph>),
    /// A disk form's live nodes and in-memory layer (a merge).
    Disk(Rebuild),
}

/// Whether `g` (of `tenant`) should become, or be merged into, a new
/// generation now.
pub(crate) fn due(g: &Store, tenant: u64) -> bool {
    let (at, min) = limits(tenant);
    match g {
        Store::Mem(m) => m.len() >= at,
        Store::Disk(d) => {
            let changes = d.delta_len() + d.dead();
            changes >= min && changes.saturating_mul(MERGE_SHARE_INV) >= d.base_len()
        }
    }
}

/// The source of the next generation of `g`.
pub(crate) fn source_of(g: &Store) -> Source {
    match g {
        Store::Mem(m) => Source::Graph(Box::new(m.snapshot())),
        Store::Disk(d) => Source::Disk(d.rebuild_source()),
    }
}

/// The next generation's number in `dir`: past every file present and
/// every generation a clear voided.
pub(crate) fn next_seq(dir: &Path) -> u64 {
    max_listed(dir).max(cleared_through(dir)) + 1
}

/// Builds generation `seq` in `dir` from `src` and opens it. The file is
/// written under a staging name and put in place under `files` only if the
/// build wasn't `cancel`led and no clear voided `seq` meanwhile.
///
/// # Errors
/// The file couldn't be written or opened, or the build was cancelled.
pub(crate) fn build(
    dir: &Path,
    seq: u64,
    src: Source,
    metric: Metric,
    threads: usize,
    cancel: &std::sync::atomic::AtomicBool,
    files: &std::sync::Mutex<()>,
) -> std::io::Result<Store> {
    #[cfg(test)]
    if FAIL_BUILDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .any(|d| d == dir)
    {
        return Err(std::io::Error::other("test: no space left on device"));
    }
    #[cfg(test)]
    {
        let slow = SLOW_BUILDS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|(d, _)| d == dir)
            .map(|x| x.1);
        if let Some(t) = slow {
            std::thread::sleep(t);
        }
    }
    let staging = dir.join(format!("base-g{seq}.new"));
    let path = base_path(dir, seq);
    let o = build_opts(metric, threads);
    let t = std::time::Instant::now();
    match src {
        Source::Graph(g) => {
            store::write_disk(&g, &staging, &o)?;
        }
        Source::Disk(r) => {
            r.build(&staging, &o, None)?;
        }
    }
    {
        let _hold = files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cancel.load(std::sync::atomic::Ordering::SeqCst) || seq <= cleared_through(dir) {
            let _ = std::fs::remove_file(&staging);
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "vector index generation cancelled (the index was cleared or dropped)",
            ));
        }
        std::fs::rename(&staging, &path)?;
        sync_dir(dir);
    }
    let d = DiskIndex::open(&path, &open_opts())?;
    tracing::info!(file = %path.display(), vectors = d.len(), secs = t.elapsed().as_secs_f64(),
        "vector index generation written");
    Ok(Store::Disk(Box::new(d)))
}
