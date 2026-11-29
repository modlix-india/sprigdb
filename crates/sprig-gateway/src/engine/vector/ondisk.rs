//! The disk form of a vector index ([`sprig_vector::disk`]): the index's
//! copy is a file of node blocks read through a page cache, with only the
//! compressed vectors in memory, and a small in-memory layer of the changes
//! since that file was written.
//!
//! ```text
//! <index dir>/base-g<seq>.vg   the file of one generation (written once, renamed in)
//!             state.bin        the changes since: the in-memory layer and the dead
//!                              marks, with the log index they cover (saved like graph.bin)
//! ```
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

/// Vectors past which an in-memory graph moves to the disk form.
///
/// Off (`usize::MAX`) until ai-review18's H1 is fixed: `Store::clear`
/// leaves a generation's files, so TRUNCATE or a snapshot install followed
/// by a restart brings the old generation back. The designed value is
/// 100_000; `SPRIG_VECTOR_DISK_AT` still sets it for live tests.
pub(crate) const DISK_AT: usize = usize::MAX;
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

/// The newest generation's file in `dir` and its number.
pub(crate) fn latest_base(dir: &Path) -> Option<(u64, PathBuf)> {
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
            Some((seq, e.path()))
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
        let old = name
            .strip_prefix("base-g")
            .and_then(|r| r.strip_suffix(".vg").or_else(|| r.strip_suffix(".tmp")))
            .and_then(|n| n.parse::<u64>().ok())
            .is_some_and(|n| n != keep);
        if old || name == "graph.bin" || name == "graph.tmp" {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// The disk form saved in `dir`, with the log index its state covers (0:
/// no state, the rows are read again over it).
///
/// # Errors
/// The newest file is damaged or can't be read.
pub(crate) fn open(dir: &Path) -> std::io::Result<Option<(Store, u64)>> {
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

/// The next generation's number in `dir`.
pub(crate) fn next_seq(dir: &Path) -> u64 {
    latest_base(dir).map_or(1, |x| x.0 + 1)
}

/// Builds generation `seq` in `dir` from `src` and opens it.
///
/// # Errors
/// The file couldn't be written or opened.
pub(crate) fn build(
    dir: &Path,
    seq: u64,
    src: Source,
    metric: Metric,
    threads: usize,
) -> std::io::Result<Store> {
    let path = base_path(dir, seq);
    let o = build_opts(metric, threads);
    let t = std::time::Instant::now();
    let d = match src {
        Source::Graph(g) => store::to_disk(&g, &path, &o, &open_opts())?.0,
        Source::Disk(r) => {
            r.build(&path, &o, None)?;
            DiskIndex::open(&path, &open_opts())?
        }
    };
    tracing::info!(file = %path.display(), vectors = d.len(), secs = t.elapsed().as_secs_f64(),
        "vector index generation written");
    Ok(Store::Disk(Box::new(d)))
}
