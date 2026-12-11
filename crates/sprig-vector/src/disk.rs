//! A vector index that lives in a file and is read through a page cache:
//! a Vamana graph ([`crate::vamana`]) whose nodes, each with its full
//! vector, its links and its key, sit in 4 KiB-aligned blocks, and short
//! codes of every vector ([`crate::quant`]) held in memory to choose which
//! nodes to read next. So an index of tens of millions of vectors needs in
//! memory only its codes (tens of bytes a vector) and whatever cache the
//! node can spare.
//!
//! ```text
//! file (one per generation, written once, renamed into place):
//!   block 0      header: dims, metric, R, n, record layout, medoid, sections, meta, checksum
//!   node blocks  [record record ... | checksum]  record = f32·dims | u16 deg | u32·R | u16 klen | key
//!   sections     codes (a quantiser + n codes) per kind; links only (n·(2 + 4R)); key index
//! state file:    the delta graph (vectors written since the build) with the dead marks
//!
//! search(q):  paged     beam of L by code distance from the medoid; read the W nearest
//!                       unexpanded nodes' blocks, rank each by its exact distance, add its
//!                       links' codes; at most max_reads blocks; best k by exact distance
//!             resident  the same walk over links held in memory (no reads), then the best
//!                       `rerank` candidates' blocks read for the exact distance
//!             + the delta graph's own search, merged by distance
//! ```
//!
//! - **Changes after the build** go to a small in-memory HNSW graph (the
//!   delta, [`crate::hnsw::Graph`]); a removed or changed key's node in the
//!   file is marked dead. [`DiskIndex::rebuild`] writes a new generation
//!   from the live nodes and the delta (the caller decides when: past a
//!   share of dead nodes or delta vectors).
//! - **Resident or paged**: resident keeps the links section in memory
//!   (walks read nothing; only the re-rank reads blocks); paged keeps only
//!   the codes. Either can change at any time ([`memgov::Elastic`]): the
//!   node's memory governor pages a resident index out under pressure and
//!   brings it back when there is room, and moves every page cache's limit.
//! - **Damage**: the header, every section and every node block carry a
//!   checksum. A damaged header or section refuses the open; a damaged
//!   block fails the search that reads it. A kill during a build leaves the
//!   temporary file (removed at the next build), never a half file under
//!   the index's name.
//! - **Encryption at rest** (SE2073): files are read and written through
//!   [`sprig_common::seal::files_for`], so under an encrypted engine's
//!   data directory they are sealed with the unit's key (positions are
//!   plaintext ones; blocks stay 4 KiB-aligned on disk).

mod cache;

use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Instant;

pub use cache::{CacheStats, PageCache};
use sprig_common::seal::{SealedIo, SeqWriter, files_for};

use crate::hnsw::{self, Inserted, Keep};
use crate::index::Metric;
use crate::memgov::{Elastic, Governor, IndexMemory, Priority, Unmetered, Usage};
use crate::quant::{CodeKind, Quantizer, QueryTable, l2sq};
use crate::vamana::{self, Beam, Links, Near, VecSource};

/// Disk blocks are read and cached in units of this many bytes.
pub const BLOCK: usize = 4096;
const MAGIC: &[u8; 8] = b"SPRGVAMA";
const STATE_MAGIC: &[u8; 4] = b"SVS1";
const VERSION: u32 = 1;
const MAX_SECTIONS: usize = 8;
/// Bytes of the caller's own data the header holds.
pub const META_MAX: usize = 3_600;
const SEC_CODES: u8 = 1;
const SEC_LINKS: u8 = 2;
const SEC_KEYS: u8 = 3;
/// The page cache an index starts with until the governor moves it.
pub const DEFAULT_CACHE: u64 = 64 << 20;
/// The smallest cache the governor leaves an index.
pub const CACHE_FLOOR: u64 = 4 << 20;

fn bad(what: impl Into<String>) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("vector index file: {}", what.into()),
    )
}

/// A multiply-xor checksum over 8-byte words, with the length.
#[must_use]
pub fn sum64(b: &[u8]) -> u64 {
    const K: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ b.len() as u64;
    let w = b.chunks_exact(8);
    let rest = w.remainder();
    for c in w {
        let x = u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]);
        h = (h ^ x).wrapping_mul(K).rotate_left(29);
    }
    let mut t = [0u8; 8];
    t[..rest.len()].copy_from_slice(rest);
    (h ^ u64::from_le_bytes(t)).wrapping_mul(K).rotate_left(29)
}

/// A key's 64-bit hash (FNV-1a, then mixed).
#[must_use]
pub fn key_hash(k: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in k {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^ (h >> 33)
}

/// `v` as an index of `metric` stores it (unit length for cosine); `None`
/// when it can't be indexed (another length, a value that isn't finite, a
/// zero vector under cosine).
#[must_use]
pub fn prepare(metric: Metric, dims: usize, v: &[f32]) -> Option<Vec<f32>> {
    if v.len() != dims || v.iter().any(|x| !x.is_finite()) {
        return None;
    }
    match metric {
        Metric::Euclidean => Some(v.to_vec()),
        Metric::Cosine => {
            let n = v
                .iter()
                .map(|x| f64::from(*x) * f64::from(*x))
                .sum::<f64>()
                .sqrt();
            if n == 0.0 || !n.is_finite() {
                return None;
            }
            Some(v.iter().map(|x| (f64::from(*x) / n) as f32).collect())
        }
    }
}

/// The metric's own distance from a squared distance between stored vectors.
fn metric_distance(metric: Metric, sq: f32) -> f32 {
    match metric {
        // Unit vectors: |a − b|² = 2 − 2·cos.
        Metric::Cosine => sq * 0.5,
        Metric::Euclidean => sq.max(0.0).sqrt(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Section {
    kind: u8,
    sub: u8,
    off: u64,
    len: u64,
    sum: u64,
}

/// The header of an index file.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Header {
    dims: usize,
    metric: Metric,
    r: usize,
    n: u64,
    rec: usize,
    per_unit: usize,
    unit_bytes: usize,
    key_slot: usize,
    medoid: u32,
    units: u64,
    sections: Vec<Section>,
    meta: Vec<u8>,
    /// The header's checksum: the file's identity.
    id: u64,
}

impl Header {
    fn layout(dims: usize, r: usize, key_slot: usize) -> (usize, usize, usize) {
        let rec = 4 * dims + 2 + 4 * r + 2 + key_slot;
        if rec + 8 <= BLOCK {
            (rec, (BLOCK - 8) / rec, BLOCK)
        } else {
            (rec, 1, (rec + 8).div_ceil(BLOCK) * BLOCK)
        }
    }

    fn nodes_off() -> u64 {
        BLOCK as u64
    }

    fn encode(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(BLOCK);
        b.extend_from_slice(MAGIC);
        b.extend_from_slice(&VERSION.to_le_bytes());
        b.extend_from_slice(&(self.dims as u32).to_le_bytes());
        b.push(match self.metric {
            Metric::Euclidean => 0,
            Metric::Cosine => 1,
        });
        b.extend_from_slice(&[0; 3]);
        b.extend_from_slice(&(self.r as u32).to_le_bytes());
        b.extend_from_slice(&self.n.to_le_bytes());
        b.extend_from_slice(&(self.rec as u32).to_le_bytes());
        b.extend_from_slice(&(self.per_unit as u32).to_le_bytes());
        b.extend_from_slice(&(self.unit_bytes as u32).to_le_bytes());
        b.extend_from_slice(&(self.key_slot as u32).to_le_bytes());
        b.extend_from_slice(&u64::from(self.medoid).to_le_bytes());
        b.extend_from_slice(&self.units.to_le_bytes());
        b.extend_from_slice(&(self.sections.len() as u32).to_le_bytes());
        for s in &self.sections {
            b.push(s.kind);
            b.push(s.sub);
            b.extend_from_slice(&[0; 6]);
            b.extend_from_slice(&s.off.to_le_bytes());
            b.extend_from_slice(&s.len.to_le_bytes());
            b.extend_from_slice(&s.sum.to_le_bytes());
        }
        b.extend_from_slice(&(self.meta.len() as u32).to_le_bytes());
        b.extend_from_slice(&self.meta);
        b.resize(BLOCK - 8, 0);
        let s = sum64(&b);
        b.extend_from_slice(&s.to_le_bytes());
        b
    }

    fn decode(b: &[u8], file_len: u64) -> io::Result<Self> {
        if b.len() != BLOCK {
            return Err(bad("short header"));
        }
        let stored = u64::from_le_bytes(b[BLOCK - 8..].try_into().map_err(|_| bad("header"))?);
        if &b[..8] != MAGIC {
            return Err(bad("not an index file"));
        }
        if sum64(&b[..BLOCK - 8]) != stored {
            return Err(bad("header checksum mismatch"));
        }
        let mut r = Cur { b, at: 8 };
        if r.u32()? != VERSION {
            return Err(bad("another version"));
        }
        let dims = r.u32()? as usize;
        let metric = match r.u8()? {
            0 => Metric::Euclidean,
            1 => Metric::Cosine,
            _ => return Err(bad("unknown metric")),
        };
        r.at += 3;
        let rr = r.u32()? as usize;
        let n = r.u64()?;
        let rec = r.u32()? as usize;
        let per_unit = r.u32()? as usize;
        let unit_bytes = r.u32()? as usize;
        let key_slot = r.u32()? as usize;
        let medoid = u32::try_from(r.u64()?).map_err(|_| bad("medoid"))?;
        let units = r.u64()?;
        let ns = r.u32()? as usize;
        if ns > MAX_SECTIONS {
            return Err(bad("too many sections"));
        }
        let mut sections = Vec::with_capacity(ns);
        for _ in 0..ns {
            let kind = r.u8()?;
            let sub = r.u8()?;
            r.at += 6;
            let off = r.u64()?;
            let len = r.u64()?;
            let sum = r.u64()?;
            if off.checked_add(len).is_none_or(|e| e > file_len) {
                return Err(bad("a section past the end of the file (cut short?)"));
            }
            sections.push(Section {
                kind,
                sub,
                off,
                len,
                sum,
            });
        }
        let ml = r.u32()? as usize;
        if ml > META_MAX {
            return Err(bad("meta too long"));
        }
        let meta = r.take(ml)?.to_vec();
        let (rec2, per2, ub2) = Self::layout(dims, rr, key_slot);
        if !(1..=65_536).contains(&dims)
            || !(2..=1_024).contains(&rr)
            || key_slot > 1 << 16
            || (rec, per_unit, unit_bytes) != (rec2, per2, ub2)
            || units != n.div_ceil(per_unit as u64)
            || u32::try_from(n).is_err()
            || (n > 0 && u64::from(medoid) >= n)
        {
            return Err(bad("impossible header"));
        }
        let end = Self::nodes_off() + units * unit_bytes as u64;
        if end > file_len {
            return Err(bad("node blocks past the end of the file (cut short?)"));
        }
        Ok(Self {
            dims,
            metric,
            r: rr,
            n,
            rec,
            per_unit,
            unit_bytes,
            key_slot,
            medoid,
            units,
            sections,
            meta,
            id: stored,
        })
    }

    fn section(&self, kind: u8, sub: u8) -> Option<Section> {
        self.sections
            .iter()
            .copied()
            .find(|s| s.kind == kind && s.sub == sub)
    }

    fn unit_of(&self, node: u32) -> (u64, usize) {
        let u = u64::from(node) / self.per_unit as u64;
        let at = (node as usize % self.per_unit) * self.rec;
        (u, at)
    }
}

struct Cur<'a> {
    b: &'a [u8],
    at: usize,
}

impl Cur<'_> {
    fn take(&mut self, n: usize) -> io::Result<&[u8]> {
        let e = self.at.checked_add(n).ok_or_else(|| bad("short"))?;
        let s = self.b.get(self.at..e).ok_or_else(|| bad("short"))?;
        self.at = e;
        Ok(s)
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> io::Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> io::Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
}

/// Reads node block `u` of `file` (`ub` bytes a block), checks its sum,
/// and folds the read's time into `read_ns`.
fn read_block(
    file: &dyn SealedIo,
    u: u64,
    ub: usize,
    read_ns: &AtomicU64,
) -> io::Result<Arc<[u8]>> {
    let mut buf = vec![0u8; ub];
    let t = Instant::now();
    file.read_exact_at(&mut buf, Header::nodes_off() + u * ub as u64)?;
    let ns = u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let old = read_ns.load(Ordering::Relaxed);
    read_ns.store(
        (old.saturating_mul(7) / 8).saturating_add(ns / 8),
        Ordering::Relaxed,
    );
    let stored = u64::from_le_bytes(buf[ub - 8..].try_into().map_err(|_| bad("block"))?);
    if sum64(&buf[..ub - 8]) != stored {
        return Err(bad(format!("node block {u} damaged (checksum mismatch)")));
    }
    Ok(Arc::from(buf))
}

/// A read job for the pool: the block, where its answer goes, its place.
type ReadJob = (
    u64,
    std::sync::mpsc::Sender<(usize, io::Result<Arc<[u8]>>)>,
    usize,
);

/// Threads that read blocks for the searches of one index, so the reads of
/// one step overlap without a thread started per read. They end when the
/// index is dropped (the sender goes).
#[derive(Debug)]
struct ReadPool {
    tx: Mutex<std::sync::mpsc::Sender<ReadJob>>,
}

/// Readers per index: enough for the widest beam (16), so one step's
/// reads all go out at once.
const READERS: usize = 16;

impl ReadPool {
    fn new(file: &Arc<dyn SealedIo>, ub: usize, read_ns: &Arc<AtomicU64>) -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<ReadJob>();
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..READERS {
            let (rx, file, read_ns) = (Arc::clone(&rx), Arc::clone(file), Arc::clone(read_ns));
            let _ = std::thread::Builder::new()
                .name(format!("sprig-vec-read-{i}"))
                .spawn(move || {
                    loop {
                        let job = rx.lock().unwrap_or_else(PoisonError::into_inner).recv();
                        let Ok((u, back, at)) = job else {
                            return;
                        };
                        let _ = back.send((at, read_block(&*file, u, ub, &read_ns)));
                    }
                });
        }
        Self { tx: Mutex::new(tx) }
    }
}

/// One node record inside a block.
struct Rec<'a> {
    b: &'a [u8],
    dims: usize,
    r: usize,
}

impl Rec<'_> {
    fn vec_into(&self, out: &mut [f32]) {
        for (o, c) in out.iter_mut().zip(self.b[..4 * self.dims].chunks_exact(4)) {
            *o = f32::from_le_bytes([c[0], c[1], c[2], c[3]]);
        }
    }

    fn l2sq(&self, q: &[f32]) -> f32 {
        let mut acc = [0.0f32; 8];
        let raw = &self.b[..4 * self.dims];
        let (cq, cr) = (q.chunks_exact(8), raw.chunks_exact(32));
        let (rq, rr) = (cq.remainder(), cr.remainder());
        for (x, y) in cq.zip(cr) {
            for (j, (s, a)) in acc.iter_mut().zip(x).enumerate() {
                let v = f32::from_le_bytes([y[4 * j], y[4 * j + 1], y[4 * j + 2], y[4 * j + 3]]);
                let d = a - v;
                *s += d * d;
            }
        }
        let mut s: f32 = acc.iter().sum();
        for (a, c) in rq.iter().zip(rr.chunks_exact(4)) {
            let d = a - f32::from_le_bytes([c[0], c[1], c[2], c[3]]);
            s += d * d;
        }
        s
    }

    fn links(&self) -> impl Iterator<Item = u32> + '_ {
        let at = 4 * self.dims;
        let deg = usize::from(u16::from_le_bytes([self.b[at], self.b[at + 1]])).min(self.r);
        self.b[at + 2..at + 2 + 4 * deg]
            .chunks_exact(4)
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
    }

    fn key(&self) -> &[u8] {
        let at = 4 * self.dims + 2 + 4 * self.r;
        let kl = usize::from(u16::from_le_bytes([self.b[at], self.b[at + 1]]));
        &self.b[at + 2..at + 2 + kl]
    }
}

/// A callback given each vector's number, key and values.
pub type KeyedFn<'a> = dyn FnMut(usize, &[u8], &[f32]) + 'a;

/// Vectors with their keys, for a build.
pub trait Items: VecSource {
    /// The key of vector `i`.
    fn key(&self, i: usize) -> Vec<u8>;
    /// Vectors `lo..hi` with their keys, in order.
    fn scan_keyed(&self, lo: usize, hi: usize, f: &mut KeyedFn<'_>) {
        self.scan(lo, hi, &mut |i, v| f(i, &self.key(i), v));
    }
    /// The longest key.
    fn max_key(&self) -> usize {
        (0..self.len())
            .map(|i| self.key(i).len())
            .max()
            .unwrap_or(0)
    }
    /// Whether the vectors are already as the index stores them.
    fn prepared(&self) -> bool {
        false
    }
}

/// The items' vectors as the index stores them.
struct Prep<'a> {
    items: &'a dyn Items,
    metric: Metric,
    bad: &'a AtomicBool,
}

impl Prep<'_> {
    fn fix(&self, v: &mut [f32]) {
        if self.items.prepared() {
            if v.iter().any(|x| !x.is_finite()) {
                self.bad.store(true, Ordering::Relaxed);
            }
            return;
        }
        match prepare(self.metric, v.len(), v) {
            Some(p) => v.copy_from_slice(&p),
            None => self.bad.store(true, Ordering::Relaxed),
        }
    }
}

impl VecSource for Prep<'_> {
    fn dims(&self) -> usize {
        self.items.dims()
    }

    fn len(&self) -> usize {
        self.items.len()
    }

    fn get(&self, i: usize, out: &mut [f32]) {
        self.items.get(i, out);
        self.fix(out);
    }

    fn scan(&self, lo: usize, hi: usize, f: &mut dyn FnMut(usize, &[f32])) {
        let mut buf = vec![0.0f32; self.dims()];
        self.items.scan(lo, hi, &mut |i, v| {
            buf.copy_from_slice(v);
            self.fix(&mut buf);
            f(i, &buf);
        });
    }
}

/// How an index file is built.
#[derive(Debug, Clone)]
pub struct BuildOpts {
    /// The distance.
    pub metric: Metric,
    /// The graph.
    pub graph: vamana::Params,
    /// The code kinds the file carries (the first is the default to open).
    pub codes: Vec<CodeKind>,
    /// PQ sub-vectors (0: one per 8 dimensions, at least 32 or half the
    /// dimensions).
    pub pq_m: usize,
    /// Bytes of vectors and links the build may hold at a time (past it
    /// the build goes part by part).
    pub budget: usize,
    /// The caller's own bytes, kept in the header (at most [`META_MAX`]).
    pub meta: Vec<u8>,
}

impl BuildOpts {
    /// Defaults for `metric`: R 64, L 100, α 1.2, PQ and int8 codes, 4 GiB.
    #[must_use]
    pub fn new(metric: Metric) -> Self {
        Self {
            metric,
            graph: vamana::Params::default(),
            codes: vec![CodeKind::Pq, CodeKind::Int8],
            pq_m: 0,
            budget: 4 << 30,
            meta: Vec::new(),
        }
    }
}

/// What a build did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BuildStats {
    /// Vectors.
    pub n: usize,
    /// Seconds training quantisers and coding every vector.
    pub codes_s: f64,
    /// Seconds building the graph.
    pub graph_s: f64,
    /// Seconds writing the file.
    pub write_s: f64,
    /// Parts of a partitioned build (1: whole).
    pub parts: usize,
    /// Mean links per node.
    pub mean_degree: f64,
    /// The file's bytes.
    pub file_bytes: u64,
}

fn pq_m(o: &BuildOpts, dims: usize) -> usize {
    if o.pq_m > 0 {
        o.pq_m.min(dims)
    } else {
        // One byte per 8 dimensions, but at least 32 bytes (or one per two
        // dimensions below 64): short vectors need finer codes to steer.
        (dims / 8).max(32.min(dims / 2)).max(1).min(dims)
    }
}

/// Tests: slow the write down so a kill lands in the middle of it.
#[cfg(test)]
static SLOW_WRITE: AtomicBool = AtomicBool::new(false);

/// Removes a temporary file a killed build left beside `path`.
fn clear_tmp(path: &Path) {
    let _ = std::fs::remove_file(path.with_extension("tmp"));
}

/// Builds an index file of `items` at `path` (through a temporary file,
/// renamed when complete).
///
/// # Errors
/// The file couldn't be written, or an item can't be indexed (another
/// length, a value that isn't finite, a zero vector under cosine).
#[allow(clippy::too_many_lines)] // one phase after another
pub fn build(
    items: &dyn Items,
    path: &Path,
    o: &BuildOpts,
    progress: Option<&AtomicUsize>,
) -> io::Result<BuildStats> {
    if o.meta.len() > META_MAX {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "meta too long"));
    }
    if o.codes.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "no code kind"));
    }
    clear_tmp(path);
    let (n, dims) = (items.len(), items.dims());
    if u32::try_from(n).is_err() || n == u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many vectors for one file",
        ));
    }
    let threads = o.graph.threads.max(1);
    let badv = AtomicBool::new(false);
    let src = Prep {
        items,
        metric: o.metric,
        bad: &badv,
    };
    let t0 = Instant::now();
    // 1. Quantisers from a sample, then every vector's codes.
    let take = n.min(100_000);
    let mut sample = vec![0.0f32; take * dims];
    for (j, out) in sample.chunks_exact_mut(dims).enumerate() {
        src.get(j * n / take.max(1), out);
    }
    let quants: Vec<Quantizer> = o
        .codes
        .iter()
        .map(|k| Quantizer::train(*k, dims, &sample, pq_m(o, dims), threads))
        .collect();
    drop(sample);
    let mut codes: Vec<Vec<u8>> = quants
        .iter()
        .map(|q| vec![0u8; n * q.code_bytes()])
        .collect();
    {
        let per = n.div_ceil(threads).max(1);
        let mut parts: Vec<Vec<&mut [u8]>> = (0..threads).map(|_| Vec::new()).collect();
        for (q, c) in quants.iter().zip(codes.iter_mut()) {
            for (t, ch) in c.chunks_mut(per * q.code_bytes()).enumerate() {
                parts[t].push(ch);
            }
        }
        let quants = &quants;
        let src = &src;
        std::thread::scope(|s| {
            for (t, mut mine) in parts.into_iter().enumerate() {
                s.spawn(move || {
                    let lo = t * per;
                    let hi = (lo + per).min(n);
                    if lo >= hi {
                        return;
                    }
                    src.scan(lo, hi, &mut |i, v| {
                        for (q, out) in quants.iter().zip(mine.iter_mut()) {
                            let cb = q.code_bytes();
                            q.encode(v, &mut out[(i - lo) * cb..(i - lo + 1) * cb]);
                        }
                    });
                });
            }
        });
    }
    if badv.load(Ordering::Relaxed) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a vector that can't be indexed (length, a value that isn't finite, or zero under cosine)",
        ));
    }
    let codes_s = t0.elapsed().as_secs_f64();
    // 2. The graph.
    let t1 = Instant::now();
    let (pq, pc) = {
        // The pair distance a partitioned merge prunes with: the finest codes.
        let at = quants
            .iter()
            .position(|q| q.kind() == CodeKind::Int8)
            .or_else(|| quants.iter().position(|q| q.kind() == CodeKind::Pq))
            .unwrap_or(0);
        (&quants[at], &codes[at])
    };
    let cb = pq.code_bytes();
    let pair = |a: u32, b: u32| {
        let (mut x, mut y) = (vec![0.0f32; dims], vec![0.0f32; dims]);
        pq.decode(&pc[a as usize * cb..(a as usize + 1) * cb], &mut x);
        pq.decode(&pc[b as usize * cb..(b as usize + 1) * cb], &mut y);
        l2sq(&x, &y)
    };
    let (links, medoid, parts) = if n == 0 {
        (Links::new(0, o.graph.r), 0, 1)
    } else {
        let (l, m, st) = vamana::build_partitioned(&src, &o.graph, o.budget, &pair, progress);
        (l, m, st.parts)
    };
    let graph_s = t1.elapsed().as_secs_f64();
    // 3. The file.
    let t2 = Instant::now();
    let key_slot = items.max_key();
    if key_slot > u16::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a key longer than 65,535 bytes",
        ));
    }
    let r = o.graph.r;
    let (rec, per_unit, unit_bytes) = Header::layout(dims, r, key_slot);
    let units = (n as u64).div_ceil(per_unit as u64);
    let tmp = path.with_extension("tmp");
    let file: Arc<dyn SealedIo> = Arc::from(files_for(&tmp).create(&tmp)?);
    let mut w = BufWriter::with_capacity(8 << 20, SeqWriter::new(Arc::clone(&file)));
    w.write_all(&[0u8; BLOCK])?;
    let mut hashes: Vec<(u64, u32)> = Vec::with_capacity(n);
    let chunk_units = (16_384 / per_unit).max(1);
    let mut u0 = 0u64;
    while u0 < units {
        let u1 = (u0 + chunk_units as u64).min(units);
        let lo = (u0 as usize) * per_unit;
        let hi = ((u1 as usize) * per_unit).min(n);
        let mut buf = vec![0u8; (u1 - u0) as usize * unit_bytes];
        let per_t = (u1 - u0).div_ceil(threads as u64).max(1) as usize;
        let hs: Vec<Vec<(u64, u32)>> = std::thread::scope(|s| {
            let hs: Vec<_> = buf
                .chunks_mut(per_t * unit_bytes)
                .enumerate()
                .map(|(t, part)| {
                    let links = &links;
                    let src = &src;
                    s.spawn(move || {
                        let a = lo + t * per_t * per_unit;
                        let b = (a + per_t * per_unit).min(hi);
                        let mut hs = Vec::with_capacity(b.saturating_sub(a));
                        if a >= b {
                            return hs;
                        }
                        let mut vbuf = vec![0.0f32; dims];
                        items.scan_keyed(a, b, &mut |i, key, v| {
                            vbuf.copy_from_slice(v);
                            src.fix(&mut vbuf);
                            let k = i - a;
                            let (uu, at) = (k / per_unit, (k % per_unit) * rec);
                            let base = uu * unit_bytes + at;
                            let recb = &mut part[base..base + rec];
                            for (o, x) in recb[..4 * dims].chunks_exact_mut(4).zip(&vbuf) {
                                o.copy_from_slice(&x.to_le_bytes());
                            }
                            let l = links.of(i as u32);
                            recb[4 * dims..4 * dims + 2]
                                .copy_from_slice(&(l.len() as u16).to_le_bytes());
                            for (o, x) in recb[4 * dims + 2..4 * dims + 2 + 4 * l.len()]
                                .chunks_exact_mut(4)
                                .zip(l)
                            {
                                o.copy_from_slice(&x.to_le_bytes());
                            }
                            let ka = 4 * dims + 2 + 4 * r;
                            recb[ka..ka + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
                            recb[ka + 2..ka + 2 + key.len()].copy_from_slice(key);
                            hs.push((key_hash(key), i as u32));
                        });
                        for u in part.chunks_exact_mut(unit_bytes) {
                            let s = sum64(&u[..unit_bytes - 8]);
                            u[unit_bytes - 8..].copy_from_slice(&s.to_le_bytes());
                        }
                        hs
                    })
                })
                .collect();
            hs.into_iter()
                .map(|h| h.join().unwrap_or_default())
                .collect()
        });
        for h in hs {
            hashes.extend(h);
        }
        w.write_all(&buf)?;
        #[cfg(test)]
        if SLOW_WRITE.load(Ordering::Relaxed) {
            w.flush()?;
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        u0 = u1;
    }
    if badv.load(Ordering::Relaxed) {
        drop(w);
        let _ = std::fs::remove_file(&tmp);
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a vector that can't be indexed",
        ));
    }
    // Sections, each from a block boundary.
    let mut off = Header::nodes_off() + units * unit_bytes as u64;
    let mut sections = Vec::new();
    let mut put = |w: &mut BufWriter<SeqWriter<Arc<dyn SealedIo>>>,
                   kind: u8,
                   sub: u8,
                   parts: &[&[u8]],
                   off: &mut u64|
     -> io::Result<()> {
        let pad = (BLOCK as u64 - *off % BLOCK as u64) % BLOCK as u64;
        w.write_all(&vec![0u8; pad as usize])?;
        *off += pad;
        let mut all = Vec::new();
        for p in parts {
            all.extend_from_slice(p);
        }
        w.write_all(&all)?;
        sections.push(Section {
            kind,
            sub,
            off: *off,
            len: all.len() as u64,
            sum: sum64(&all),
        });
        *off += all.len() as u64;
        Ok(())
    };
    for (q, c) in quants.iter().zip(&codes) {
        let qb = q.to_bytes();
        put(
            &mut w,
            SEC_CODES,
            q.kind() as u8,
            &[&(qb.len() as u64).to_le_bytes(), &qb, c],
            &mut off,
        )?;
    }
    drop(codes);
    {
        let mut lb = vec![0u8; n * (2 + 4 * r)];
        for (i, rec) in lb.chunks_exact_mut(2 + 4 * r).enumerate() {
            let l = links.of(i as u32);
            rec[..2].copy_from_slice(&(l.len() as u16).to_le_bytes());
            for (o, x) in rec[2..2 + 4 * l.len()].chunks_exact_mut(4).zip(l) {
                o.copy_from_slice(&x.to_le_bytes());
            }
        }
        put(&mut w, SEC_LINKS, 0, &[&lb], &mut off)?;
    }
    let mean_degree = links.mean_degree();
    drop(links);
    hashes.sort_unstable();
    {
        let mut kb = Vec::with_capacity(hashes.len() * 12);
        for (h, i) in &hashes {
            kb.extend_from_slice(&h.to_le_bytes());
            kb.extend_from_slice(&i.to_le_bytes());
        }
        put(&mut w, SEC_KEYS, 0, &[&kb], &mut off)?;
    }
    w.flush()?;
    drop(w);
    let h = Header {
        dims,
        metric: o.metric,
        r,
        n: n as u64,
        rec,
        per_unit,
        unit_bytes,
        key_slot,
        medoid,
        units,
        sections,
        meta: o.meta.clone(),
        id: 0,
    };
    file.write_all_at(&h.encode(), 0)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent()
        && let Ok(d) = std::fs::File::open(dir)
    {
        let _ = d.sync_all();
    }
    Ok(BuildStats {
        n,
        codes_s,
        graph_s,
        write_s: t2.elapsed().as_secs_f64(),
        parts,
        mean_degree,
        file_bytes: off,
    })
}

/// How an index file is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOpts {
    /// The codes the walk compares (the file must carry them).
    pub codes: CodeKind,
    /// Links in memory from the start.
    pub resident: bool,
    /// The page cache's starting limit.
    pub cache: u64,
}

impl Default for OpenOpts {
    fn default() -> Self {
        Self {
            codes: CodeKind::Pq,
            resident: false,
            cache: DEFAULT_CACHE,
        }
    }
}

/// A set of node numbers for one search (open addressing, cleared after).
#[derive(Debug)]
struct Seen {
    t: Vec<u32>,
    n: usize,
}

impl Seen {
    fn new() -> Self {
        Self {
            t: vec![u32::MAX; 1 << 14],
            n: 0,
        }
    }

    fn reset(&mut self) {
        if self.n > 0 {
            self.t.fill(u32::MAX);
            self.n = 0;
        }
    }

    fn slot(t: &[u32], x: u32) -> usize {
        let mask = t.len() - 1;
        let mut h = (u64::from(x).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize & mask;
        while t[h] != u32::MAX && t[h] != x {
            h = (h + 1) & mask;
        }
        h
    }

    fn first(&mut self, x: u32) -> bool {
        if (self.n + 1) * 2 > self.t.len() {
            let mut t = vec![u32::MAX; self.t.len() * 2];
            for &y in self.t.iter().filter(|y| **y != u32::MAX) {
                let s = Self::slot(&t, y);
                t[s] = y;
            }
            self.t = t;
        }
        let s = Self::slot(&self.t, x);
        if self.t[s] == x {
            return false;
        }
        self.t[s] = x;
        self.n += 1;
        true
    }
}

/// What a search can spend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchOpts {
    /// The candidate list (`ef`).
    pub l: usize,
    /// Blocks read together per step (paged).
    pub beam: usize,
    /// The most node records a search looks at (0: 2·L + 64).
    pub max_reads: usize,
    /// Resident walks: candidates re-ranked by their exact distance (0: L).
    pub rerank: usize,
    /// Reads of one step run in parallel.
    pub parallel_io: bool,
    /// Paged walks keep `beam` reads in flight and rank each block as it
    /// arrives, instead of waiting for a whole step's reads (no step waits
    /// for its slowest read).
    pub pipeline: bool,
}

impl SearchOpts {
    /// For `k` results with a list of `ef`: a beam of a quarter of the
    /// list (4 to 16) with its reads kept in flight. At 10M x 768 with a
    /// cold cache this took the p95 at ef 64 from 21.2 ms (beam 4, a step
    /// at a time) to 9.3 ms (SE1460).
    #[must_use]
    pub fn new(k: usize, ef: usize) -> Self {
        let l = ef.max(k);
        Self {
            l,
            beam: (l / 4).clamp(4, 16),
            max_reads: 0,
            rerank: 0,
            parallel_io: true,
            pipeline: true,
        }
    }
}

/// What one search did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SearchStats {
    /// Nodes expanded.
    pub expanded: usize,
    /// Node records looked at.
    pub records: usize,
    /// Blocks read from the file (cache misses).
    pub reads: usize,
    /// Blocks found among the pinned ones.
    pub pinned: usize,
}

/// Blocks kept in memory for good (the static cache): the medoid's
/// nearest hops, which every walk starts through.
#[derive(Default)]
struct Pinned {
    blocks: std::collections::HashMap<u64, Arc<[u8]>>,
    bytes: u64,
}

impl std::fmt::Debug for Pinned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pinned")
            .field("blocks", &self.blocks.len())
            .field("bytes", &self.bytes)
            .finish()
    }
}

/// The read-only, shared part: the file, codes, key index, links when
/// resident, the cache.
#[derive(Debug)]
pub struct Shared {
    path: PathBuf,
    file: Arc<dyn SealedIo>,
    h: Header,
    quant: Quantizer,
    codes: Vec<u8>,
    cb: usize,
    keys: Vec<(u64, u32)>,
    links: RwLock<Option<Arc<Links>>>,
    want_resident: AtomicBool,
    cache: PageCache,
    pool: Mutex<Vec<Seen>>,
    /// A moving average of a block read's time, ns: reads go in parallel
    /// only when they are slow (a disk), not when the OS has the block.
    read_ns: Arc<AtomicU64>,
    /// Readers for steps with several misses, started at the first.
    readers: std::sync::OnceLock<ReadPool>,
    /// Where its memory comes from.
    mem: RwLock<Arc<dyn IndexMemory>>,
    /// Pinned blocks (never evicted, charged with the codes).
    pinned: RwLock<Arc<Pinned>>,
    /// Held while memory moves to another source or pinned blocks are
    /// charged, so a pin and a `set_memory` never charge different sources.
    charging: Mutex<()>,
    /// Nodes a walk compares by code at its start besides the medoid.
    entries: RwLock<Arc<[u32]>>,
}

/// Block reads slower than this on average go in parallel.
const PARALLEL_READ_NS: u64 = 100_000;

impl Shared {
    fn code(&self, n: u32) -> &[u8] {
        &self.codes[n as usize * self.cb..(n as usize + 1) * self.cb]
    }

    fn read_unit_uncached(&self, u: u64) -> io::Result<Arc<[u8]>> {
        read_block(&*self.file, u, self.h.unit_bytes, &self.read_ns)
    }

    fn pinned_now(&self) -> Arc<Pinned> {
        Arc::clone(&self.pinned.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Block `u` if memory holds it: pinned, or in the cache.
    fn held(&self, pin: &Pinned, u: u64, st: &mut SearchStats) -> Option<Arc<[u8]>> {
        if let Some(b) = pin.blocks.get(&u) {
            st.pinned += 1;
            return Some(Arc::clone(b));
        }
        self.cache.get(u)
    }

    fn unit(&self, u: u64, st: &mut SearchStats) -> io::Result<Arc<[u8]>> {
        if let Some(b) = self.held(&self.pinned_now(), u, st) {
            return Ok(b);
        }
        let b = self.read_unit_uncached(u)?;
        self.cache.counted_read();
        st.reads += 1;
        self.cache.put(u, Arc::clone(&b));
        Ok(b)
    }

    /// The blocks of `nodes`, misses read in parallel when asked.
    fn units(&self, nodes: &[u32], par: bool, st: &mut SearchStats) -> io::Result<Vec<Arc<[u8]>>> {
        let pin = self.pinned_now();
        let mut out: Vec<Option<Arc<[u8]>>> = nodes
            .iter()
            .map(|n| self.held(&pin, self.h.unit_of(*n).0, st))
            .collect();
        let miss: Vec<usize> = (0..nodes.len()).filter(|i| out[*i].is_none()).collect();
        if par && miss.len() > 1 && self.read_ns.load(Ordering::Relaxed) > PARALLEL_READ_NS {
            let pool = self
                .readers
                .get_or_init(|| ReadPool::new(&self.file, self.h.unit_bytes, &self.read_ns));
            let (btx, brx) = std::sync::mpsc::channel();
            {
                let tx = pool.tx.lock().unwrap_or_else(PoisonError::into_inner);
                for (j, &i) in miss.iter().enumerate() {
                    tx.send((self.h.unit_of(nodes[i]).0, btx.clone(), j))
                        .map_err(|_| bad("block readers gone"))?;
                }
            }
            drop(btx);
            let mut got: Vec<Option<io::Result<Arc<[u8]>>>> =
                (0..miss.len()).map(|_| None).collect();
            for (j, r) in brx {
                got[j] = Some(r);
            }
            let got: Vec<io::Result<Arc<[u8]>>> = got
                .into_iter()
                .map(|g| g.unwrap_or_else(|| Err(bad("a block read was lost"))))
                .collect();
            for (&i, g) in miss.iter().zip(got) {
                let b = g?;
                self.cache.counted_read();
                st.reads += 1;
                self.cache.put(self.h.unit_of(nodes[i]).0, Arc::clone(&b));
                out[i] = Some(b);
            }
        } else {
            for &i in &miss {
                let u = self.h.unit_of(nodes[i]).0;
                let b = self.read_unit_uncached(u)?;
                self.cache.counted_read();
                st.reads += 1;
                self.cache.put(u, Arc::clone(&b));
                out[i] = Some(b);
            }
        }
        Ok(out.into_iter().flatten().collect())
    }

    fn rec<'a>(&self, unit: &'a [u8], node: u32) -> Rec<'a> {
        let at = self.h.unit_of(node).1;
        Rec {
            b: &unit[at..at + self.h.rec],
            dims: self.h.dims,
            r: self.h.r,
        }
    }

    fn read_links(&self) -> io::Result<Links> {
        let s = self
            .h
            .section(SEC_LINKS, 0)
            .ok_or_else(|| bad("no links section"))?;
        let mut b = vec![0u8; s.len as usize];
        self.file.read_exact_at(&mut b, s.off)?;
        if sum64(&b) != s.sum {
            return Err(bad("links section damaged"));
        }
        let r = self.h.r;
        let n = self.h.n as usize;
        if b.len() != n * (2 + 4 * r) {
            return Err(bad("links section size"));
        }
        let mut l = Links::new(n, r);
        let mut tmp: Vec<u32> = Vec::with_capacity(r);
        for (i, rec) in b.chunks_exact(2 + 4 * r).enumerate() {
            let d = usize::from(u16::from_le_bytes([rec[0], rec[1]])).min(r);
            tmp.clear();
            tmp.extend(
                rec[2..2 + 4 * d]
                    .chunks_exact(4)
                    .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                    .filter(|x| (*x as usize) < n),
            );
            l.set(i as u32, &tmp);
        }
        Ok(l)
    }

    fn memory(&self) -> Arc<dyn IndexMemory> {
        Arc::clone(&self.mem.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// The medoid and the nodes within `hops` links of it, nearest hops
    /// first, as many as `max_bytes` of blocks hold.
    ///
    /// # Errors
    /// A block can't be read or is damaged.
    fn hop_nodes(&self, hops: usize, max_bytes: u64) -> io::Result<Vec<u32>> {
        let ub = self.h.unit_bytes as u64;
        let most = usize::try_from(max_bytes / ub.max(1)).unwrap_or(usize::MAX);
        let mut nodes: Vec<u32> = Vec::new();
        if hops > 0 && self.h.n > 0 && most > 0 {
            let mut seen = std::collections::HashSet::new();
            let mut level = vec![self.h.medoid];
            seen.insert(self.h.medoid);
            nodes.push(self.h.medoid);
            for _ in 0..hops {
                if nodes.len() >= most {
                    break;
                }
                let units: Vec<u64> = level.iter().map(|n| self.h.unit_of(*n).0).collect();
                let blocks = self.read_many(&units)?;
                let mut next = Vec::new();
                for (n, b) in level.iter().zip(&blocks) {
                    for nb in self.rec(b, *n).links() {
                        if u64::from(nb) < self.h.n && seen.insert(nb) {
                            next.push(nb);
                        }
                    }
                }
                nodes.extend_from_slice(&next);
                level = next;
            }
            nodes.truncate(most);
        }
        Ok(nodes)
    }

    /// Pins the blocks of `nodes` (see [`DiskIndex::pin_hops`]); empty
    /// unpins. Returns the bytes pinned.
    ///
    /// # Errors
    /// A block can't be read or is damaged (nothing is pinned then).
    fn pin_nodes(&self, nodes: &[u32]) -> io::Result<u64> {
        let mut units: Vec<u64> = nodes
            .iter()
            .filter(|n| u64::from(**n) < self.h.n)
            .map(|n| self.h.unit_of(*n).0)
            .collect();
        units.sort_unstable();
        units.dedup();
        let bytes = units.len() as u64 * self.h.unit_bytes as u64;
        let blocks = self.read_many(&units)?;
        let _charging = self.charging.lock().unwrap_or_else(PoisonError::into_inner);
        let m = self.memory();
        if bytes > 0 && !m.request(bytes, Priority::Compressed) {
            tracing::warn!(index = %self.label(), bytes, "vector index: no memory to pin its first hops");
            return Ok(0);
        }
        let p = Pinned {
            blocks: units.into_iter().zip(blocks).collect(),
            bytes,
        };
        let old = std::mem::replace(
            &mut *self.pinned.write().unwrap_or_else(PoisonError::into_inner),
            Arc::new(p),
        );
        m.release(old.bytes, Priority::Compressed);
        Ok(bytes)
    }

    /// What a search needs at least: codes, key index, dead marks.
    fn compressed_bytes(&self) -> u64 {
        (self.codes.len() + self.keys.len() * 12) as u64
            + self.h.n.div_ceil(8)
            + self.pinned_now().bytes
    }

    /// Blocks `units`, read from the file on up to [`READERS`] threads
    /// (not through the cache).
    fn read_many(&self, units: &[u64]) -> io::Result<Vec<Arc<[u8]>>> {
        if units.is_empty() {
            return Ok(Vec::new());
        }
        let per = units.len().div_ceil(READERS);
        std::thread::scope(|sc| {
            let hs: Vec<_> = units
                .chunks(per)
                .map(|c| {
                    sc.spawn(move || {
                        c.iter()
                            .map(|u| self.read_unit_uncached(*u))
                            .collect::<io::Result<Vec<_>>>()
                    })
                })
                .collect();
            let mut out = Vec::with_capacity(units.len());
            for h in hs {
                out.extend(h.join().map_err(|_| bad("a block reader panicked"))??);
            }
            Ok(out)
        })
    }

    /// Ranks node `n` of block `b` by its exact distance (a result unless
    /// dead or filtered out) and adds its links by code distance.
    #[allow(clippy::too_many_arguments)] // the walk's state
    fn visit(
        &self,
        b: &[u8],
        n: u32,
        q: &[f32],
        qt: &QueryTable,
        beam: &mut Beam,
        seen: &mut Seen,
        keep: Option<Keep<'_>>,
        dead: &dyn Fn(u32) -> bool,
        res: &mut Vec<(f32, Arc<[u8]>)>,
    ) {
        let r = self.rec(b, n);
        if !dead(n) && keep.is_none_or(|f| f(r.key())) {
            res.push((r.l2sq(q), Arc::from(r.key())));
        }
        for nb in r.links() {
            if u64::from(nb) < self.h.n && seen.first(nb) {
                let d = qt.dist(self.code(nb));
                if beam.admits(d) {
                    beam.push(Near { d, n: nb });
                }
            }
        }
    }

    /// The paged walk with up to `w` reads in flight: the nearest
    /// unexpanded node goes out as soon as a read comes back, and each
    /// block is ranked as it arrives. Blocks in memory are ranked at once.
    #[allow(clippy::too_many_arguments)] // the walk's state
    fn walk_pipelined(
        &self,
        q: &[f32],
        qt: &QueryTable,
        beam: &mut Beam,
        seen: &mut Seen,
        w: usize,
        max_reads: usize,
        keep: Option<Keep<'_>>,
        dead: &dyn Fn(u32) -> bool,
        res: &mut Vec<(f32, Arc<[u8]>)>,
        st: &mut SearchStats,
    ) -> io::Result<()> {
        let pin = self.pinned_now();
        let pool = self
            .readers
            .get_or_init(|| ReadPool::new(&self.file, self.h.unit_bytes, &self.read_ns));
        let (btx, brx) = std::sync::mpsc::channel();
        let mut next: Vec<Near> = Vec::with_capacity(1);
        let mut flying = 0usize;
        loop {
            while flying < w && st.records < max_reads {
                beam.next_w(1, &mut next);
                let Some(x) = next.first().copied() else {
                    break;
                };
                st.records += 1;
                st.expanded += 1;
                let u = self.h.unit_of(x.n).0;
                if let Some(b) = self.held(&pin, u, st) {
                    self.visit(&b, x.n, q, qt, beam, seen, keep, dead, res);
                    continue;
                }
                pool.tx
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .send((u, btx.clone(), x.n as usize))
                    .map_err(|_| bad("block readers gone"))?;
                flying += 1;
            }
            if flying == 0 {
                return Ok(());
            }
            let (at, got) = brx.recv().map_err(|_| bad("block readers gone"))?;
            flying -= 1;
            // A failed read ends the search (the readers' answers still in
            // flight go nowhere).
            let b = got?;
            let n = u32::try_from(at).map_err(|_| bad("node"))?;
            self.cache.counted_read();
            st.reads += 1;
            self.cache.put(self.h.unit_of(n).0, Arc::clone(&b));
            self.visit(&b, n, q, qt, beam, seen, keep, dead, res);
        }
    }

    fn links_bytes(&self) -> u64 {
        self.h.n * (2 + 4 * self.h.r as u64)
    }

    /// Searches the file's nodes; `dead` marks removed ones. Squared
    /// distances to `q` (prepared), nearest first.
    #[allow(clippy::too_many_lines)] // the two walks
    fn search(
        &self,
        q: &[f32],
        k: usize,
        o: &SearchOpts,
        keep: Option<Keep<'_>>,
        dead: &dyn Fn(u32) -> bool,
        st: &mut SearchStats,
    ) -> io::Result<Vec<(f32, Arc<[u8]>)>> {
        if self.h.n == 0 || k == 0 {
            return Ok(Vec::new());
        }
        let l = o.l.max(k);
        let qt: QueryTable = self.quant.query(q);
        let mut seen = self
            .pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_else(Seen::new);
        seen.reset();
        let mut beam = Beam::new(l);
        let m = self.h.medoid;
        seen.first(m);
        beam.push(Near {
            d: qt.dist(self.code(m)),
            n: m,
        });
        let entries = Arc::clone(&self.entries.read().unwrap_or_else(PoisonError::into_inner));
        for &e in entries.iter() {
            if u64::from(e) < self.h.n && seen.first(e) {
                let d = qt.dist(self.code(e));
                if beam.admits(d) {
                    beam.push(Near { d, n: e });
                }
            }
        }
        let links = self
            .links
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let max_reads = if o.max_reads == 0 {
            2 * l + 64
        } else {
            o.max_reads
        };
        let mut res: Vec<(f32, Arc<[u8]>)> = Vec::new();
        let out = if let Some(links) = links {
            // Resident: walk the links in memory, then re-rank.
            while let Some(c) = beam.pop_nearest() {
                st.expanded += 1;
                for &nb in links.of(c.n) {
                    if seen.first(nb) {
                        let d = qt.dist(self.code(nb));
                        if beam.admits(d) {
                            beam.push(Near { d, n: nb });
                        }
                    }
                }
            }
            let rr = if o.rerank == 0 { l } else { o.rerank.max(k) };
            let cands: Vec<u32> = beam
                .items()
                .map(|x| x.n)
                .filter(|n| !dead(*n))
                .take(rr.min(max_reads))
                .collect();
            let blocks = self.units(&cands, o.parallel_io, st)?;
            st.records += cands.len();
            for (n, b) in cands.iter().zip(&blocks) {
                let r = self.rec(b, *n);
                if keep.is_none_or(|f| f(r.key())) {
                    res.push((r.l2sq(q), Arc::from(r.key())));
                }
            }
            Ok(())
        } else if o.pipeline
            && o.parallel_io
            && self.read_ns.load(Ordering::Relaxed) > PARALLEL_READ_NS
        {
            self.walk_pipelined(
                q,
                &qt,
                &mut beam,
                &mut seen,
                o.beam.max(1),
                max_reads,
                keep,
                dead,
                &mut res,
                st,
            )
        } else {
            // Paged: read the W nearest unexpanded blocks a step.
            let mut step: Vec<Near> = Vec::with_capacity(o.beam.max(1));
            loop {
                beam.next_w(o.beam.max(1), &mut step);
                if step.is_empty() || st.records >= max_reads {
                    break Ok(());
                }
                step.truncate(max_reads - st.records);
                let ids: Vec<u32> = step.iter().map(|x| x.n).collect();
                let blocks = match self.units(&ids, o.parallel_io, st) {
                    Ok(b) => b,
                    Err(e) => {
                        break Err(e);
                    }
                };
                st.records += ids.len();
                st.expanded += ids.len();
                for (n, b) in ids.iter().zip(&blocks) {
                    self.visit(b, *n, q, &qt, &mut beam, &mut seen, keep, dead, &mut res);
                }
            }
        };
        {
            let mut p = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
            if p.len() < 32 {
                p.push(seen);
            }
        }
        out?;
        res.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        res.truncate(k);
        Ok(res)
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        let m = self.memory();
        m.release(self.compressed_bytes(), Priority::Compressed);
        if self
            .links
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
        {
            m.release(self.links_bytes(), Priority::Links);
        }
    }
}

impl Elastic for Shared {
    fn label(&self) -> String {
        self.path.display().to_string()
    }

    fn usage(&self) -> Usage {
        let st = self.cache.stats();
        let resident = self
            .links
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(0, |l| l.bytes() as u64);
        let want = self.want_resident.load(Ordering::Relaxed);
        Usage {
            cache: self.cache.bytes(),
            cache_cap: self.cache.capacity(),
            cache_floor: CACHE_FLOOR,
            cache_max: self.h.units * self.h.unit_bytes as u64,
            resident,
            promote: if resident == 0 && want {
                self.links_bytes()
            } else {
                0
            },
            hits: st.hits,
            misses: st.reads,
            read_bytes: st.reads * self.h.unit_bytes as u64,
        }
    }

    fn set_cache(&self, bytes: u64) {
        self.cache.set_capacity(bytes);
    }

    fn set_resident(&self, on: bool) -> bool {
        let is = self
            .links
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some();
        if is == on {
            return false;
        }
        let bytes = self.links_bytes();
        if on {
            if !self.memory().request(bytes, Priority::Links) {
                return false;
            }
            match self.read_links() {
                Ok(l) => {
                    *self.links.write().unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(l));
                    true
                }
                Err(e) => {
                    self.memory().release(bytes, Priority::Links);
                    tracing::warn!(index = %self.label(), error = %e, "vector index links not loaded");
                    false
                }
            }
        } else {
            *self.links.write().unwrap_or_else(PoisonError::into_inner) = None;
            self.memory().release(bytes, Priority::Links);
            true
        }
    }
}

/// A disk-resident vector index: the file of one generation, its dead
/// marks, and the delta graph of vectors written since.
#[derive(Debug)]
pub struct DiskIndex {
    s: Arc<Shared>,
    dead: Vec<u64>,
    n_dead: usize,
    delta: hnsw::Graph,
}

/// The changes since a file was built, ready to save.
#[derive(Debug)]
pub struct State {
    base: u64,
    dead: Vec<u64>,
    delta: hnsw::Graph,
}

impl State {
    /// Writes the state (through a temporary name) with `meta`.
    ///
    /// # Errors
    /// The file couldn't be written.
    pub fn save(&self, path: &Path, meta: &[u8]) -> io::Result<()> {
        let mut m = Vec::with_capacity(32 + self.dead.len() * 8 + meta.len());
        m.extend_from_slice(STATE_MAGIC);
        m.extend_from_slice(&self.base.to_le_bytes());
        m.extend_from_slice(&(self.dead.len() as u64).to_le_bytes());
        for w in &self.dead {
            m.extend_from_slice(&w.to_le_bytes());
        }
        m.extend_from_slice(&(meta.len() as u32).to_le_bytes());
        m.extend_from_slice(meta);
        self.delta.save(path, &m)
    }
}

impl DiskIndex {
    /// Opens the index file at `path`.
    ///
    /// # Errors
    /// The file is missing, cut short, damaged, of another version, or
    /// doesn't carry the codes asked for.
    pub fn open(path: &Path, o: &OpenOpts) -> io::Result<Self> {
        let file: Arc<dyn SealedIo> = Arc::from(files_for(path).open(path)?);
        let len = file.len()?;
        let mut hb = vec![0u8; BLOCK];
        file.read_exact_at(&mut hb, 0)?;
        let h = Header::decode(&hb, len)?;
        let sec = h
            .section(SEC_CODES, o.codes as u8)
            .ok_or_else(|| bad(format!("no {} codes in the file", o.codes.name())))?;
        let mut b = vec![0u8; sec.len as usize];
        file.read_exact_at(&mut b, sec.off)?;
        if sum64(&b) != sec.sum {
            return Err(bad("codes section damaged"));
        }
        let ql = usize::try_from(u64::from_le_bytes(
            b.get(..8)
                .ok_or_else(|| bad("codes"))?
                .try_into()
                .map_err(|_| bad("codes"))?,
        ))
        .map_err(|_| bad("codes"))?;
        let qb = b.get(8..8 + ql).ok_or_else(|| bad("codes"))?;
        let quant = Quantizer::from_bytes(qb)?;
        if quant.dims() != h.dims || quant.kind() != o.codes {
            return Err(bad("codes of another shape"));
        }
        let cb = quant.code_bytes();
        let codes = b[8 + ql..].to_vec();
        drop(b);
        if codes.len() != h.n as usize * cb {
            return Err(bad("codes section size"));
        }
        let ks = h.section(SEC_KEYS, 0).ok_or_else(|| bad("no key index"))?;
        let mut kb = vec![0u8; ks.len as usize];
        file.read_exact_at(&mut kb, ks.off)?;
        if sum64(&kb) != ks.sum || kb.len() != h.n as usize * 12 {
            return Err(bad("key index damaged"));
        }
        let keys: Vec<(u64, u32)> = kb
            .chunks_exact(12)
            .map(|c| {
                (
                    u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]),
                    u32::from_le_bytes([c[8], c[9], c[10], c[11]]),
                )
            })
            .collect();
        if keys.windows(2).any(|w| w[1] < w[0]) || keys.iter().any(|x| u64::from(x.1) >= h.n) {
            return Err(bad("key index out of order"));
        }
        let dims = h.dims;
        let metric = h.metric;
        let nw = (h.n as usize).div_ceil(64);
        let s = Arc::new(Shared {
            path: path.to_path_buf(),
            file,
            h,
            quant,
            codes,
            cb,
            keys,
            links: RwLock::new(None),
            want_resident: AtomicBool::new(o.resident),
            cache: PageCache::new(o.cache),
            pool: Mutex::new(Vec::new()),
            read_ns: Arc::new(AtomicU64::new(PARALLEL_READ_NS * 2)),
            readers: std::sync::OnceLock::new(),
            mem: RwLock::new(Arc::new(Unmetered)),
            pinned: RwLock::new(Arc::new(Pinned::default())),
            charging: Mutex::new(()),
            entries: RwLock::new(Arc::from(Vec::new())),
        });
        if o.resident && !s.set_resident(true) {
            return Err(bad("links section damaged"));
        }
        Ok(Self {
            s,
            dead: vec![0; nw],
            n_dead: 0,
            delta: hnsw::Graph::new(hnsw::Params::new(dims, metric)),
        })
    }

    /// Takes its memory from `m` from now on (the node's governor): the
    /// compressed vectors and key index at [`Priority::Compressed`] (a no is
    /// logged, never a failure: they are the least a search needs), links at
    /// [`Priority::Links`] (a no pages them out), cached blocks at
    /// [`Priority::HotBlocks`].
    pub fn set_memory(&self, m: Arc<dyn IndexMemory>) {
        let s = &self.s;
        let _charging = s.charging.lock().unwrap_or_else(PoisonError::into_inner);
        let resident = self.is_resident();
        let old = std::mem::replace(
            &mut *s.mem.write().unwrap_or_else(PoisonError::into_inner),
            Arc::clone(&m),
        );
        old.release(s.compressed_bytes(), Priority::Compressed);
        if resident {
            old.release(s.links_bytes(), Priority::Links);
        }
        if !m.request(s.compressed_bytes(), Priority::Compressed) {
            tracing::warn!(index = %s.label(), bytes = s.compressed_bytes(), "vector index: the node is short of memory for its compressed vectors; serving anyway");
        }
        if resident && !m.request(s.links_bytes(), Priority::Links) {
            *s.links.write().unwrap_or_else(PoisonError::into_inner) = None;
        }
        s.cache.set_memory(m);
    }

    /// Joins `g`, the node's memory governor (it then moves the cache's
    /// limit and pages the links in and out).
    pub fn join(&self, g: &Governor) {
        let w: std::sync::Weak<dyn Elastic> =
            Arc::downgrade(&(Arc::clone(&self.s) as Arc<dyn Elastic>));
        g.join(w);
    }

    /// Pins the blocks of the medoid and of the nodes within `hops` links
    /// of it, at most `max_bytes` of them (nearest hops first): every walk
    /// starts there, so they are read from memory. The blocks are charged
    /// with the codes ([`Priority::Compressed`]); a no from the node pins
    /// nothing. `hops` 0 unpins. Returns the bytes pinned.
    ///
    /// # Errors
    /// A block can't be read or is damaged (nothing is pinned then).
    pub fn pin_hops(&self, hops: usize, max_bytes: u64) -> io::Result<u64> {
        let nodes = self.hop_nodes(hops, max_bytes)?;
        self.pin_nodes(&nodes)
    }

    /// The medoid and the nodes within `hops` links of it, nearest hops
    /// first, as many as `max_bytes` of blocks hold.
    ///
    /// # Errors
    /// A block can't be read or is damaged.
    pub fn hop_nodes(&self, hops: usize, max_bytes: u64) -> io::Result<Vec<u32>> {
        self.s.hop_nodes(hops, max_bytes)
    }

    /// Pins the blocks of `nodes` (see [`DiskIndex::pin_hops`]); empty
    /// unpins. Returns the bytes pinned.
    ///
    /// # Errors
    /// A block can't be read or is damaged (nothing is pinned then).
    pub fn pin_nodes(&self, nodes: &[u32]) -> io::Result<u64> {
        self.s.pin_nodes(nodes)
    }

    /// [`DiskIndex::pin_hops`] on a thread of its own, so an open doesn't
    /// wait for the reads (searches meanwhile read those blocks as before).
    pub fn pin_hops_soon(&self, hops: usize, max_bytes: u64) {
        let s = Arc::clone(&self.s);
        let _ = std::thread::Builder::new()
            .name("sprig-vec-pin".into())
            .spawn(move || {
                if let Err(e) = s.hop_nodes(hops, max_bytes).and_then(|n| s.pin_nodes(&n)) {
                    tracing::warn!(index = %s.label(), error = %e, "vector index: its first hops not pinned");
                }
            });
    }

    /// Bytes of pinned blocks.
    #[must_use]
    pub fn pinned_bytes(&self) -> u64 {
        self.s.pinned_now().bytes
    }

    /// Walks also start from `nodes` (compared by code first, the nearest
    /// kept in the list): a spread sample brings a walk near its query in
    /// fewer hops than the medoid alone.
    pub fn set_entries(&self, nodes: &[u32]) {
        let n = self.s.h.n;
        let v: Vec<u32> = nodes
            .iter()
            .copied()
            .filter(|x| u64::from(*x) < n)
            .collect();
        *self
            .s
            .entries
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::from(v);
    }

    /// `count` nodes spread evenly over the file (a sample for
    /// [`DiskIndex::set_entries`]).
    #[must_use]
    pub fn spread(&self, count: usize) -> Vec<u32> {
        let n = self.s.h.n;
        if count == 0 || n == 0 {
            return Vec::new();
        }
        let c = (count as u64).min(n);
        (0..c)
            .map(|i| u32::try_from(i * n / c + n / (2 * c)).unwrap_or(0))
            .collect()
    }

    /// The shared part (for the governor and tests).
    #[must_use]
    pub fn shared(&self) -> &Arc<Shared> {
        &self.s
    }

    /// The file's own data given at the build.
    #[must_use]
    pub fn meta(&self) -> &[u8] {
        &self.s.h.meta
    }

    /// Values per vector.
    #[must_use]
    pub fn dims(&self) -> usize {
        self.s.h.dims
    }

    /// The distance.
    #[must_use]
    pub fn metric(&self) -> Metric {
        self.s.h.metric
    }

    /// Nodes in the file.
    #[must_use]
    pub fn base_len(&self) -> usize {
        self.s.h.n as usize
    }

    /// Live keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.base_len() - self.n_dead + self.delta.len()
    }

    /// No live key.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Dead nodes in the file and in the delta.
    #[must_use]
    pub fn dead(&self) -> usize {
        self.n_dead + self.delta.dead()
    }

    /// Vectors in the delta graph.
    #[must_use]
    pub fn delta_len(&self) -> usize {
        self.delta.len()
    }

    /// The share of the index a rebuild would change: dead nodes and delta
    /// vectors over the file's nodes.
    #[must_use]
    pub fn churn(&self) -> f64 {
        (self.dead() + self.delta.len()) as f64 / self.base_len().max(1) as f64
    }

    /// Whether the links are in memory.
    #[must_use]
    pub fn is_resident(&self) -> bool {
        self.s
            .links
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Links in memory (`true`) or read from the file; the wish is kept, so
    /// the governor brings a resident index back when there is room.
    pub fn set_resident(&self, on: bool) -> bool {
        self.s.want_resident.store(on, Ordering::Relaxed);
        self.s.set_resident(on)
    }

    /// The page cache.
    #[must_use]
    pub fn cache(&self) -> &PageCache {
        &self.s.cache
    }

    /// Memory held, bytes: codes, key index, dead marks, links when
    /// resident, the page cache and the delta graph.
    #[must_use]
    pub fn bytes(&self) -> usize {
        let links = self
            .s
            .links
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(0, |l| l.bytes());
        self.s.codes.len()
            + self.s.keys.len() * 12
            + self.dead.len() * 8
            + links
            + self.s.cache.bytes() as usize
            + self.delta.bytes()
            + self.pinned_bytes() as usize
    }

    /// The memory the index needs at least (paged, no cache), bytes.
    #[must_use]
    pub fn min_bytes(&self) -> usize {
        self.s.codes.len()
            + self.s.keys.len() * 12
            + self.dead.len() * 8
            + self.delta.bytes()
            + self.pinned_bytes() as usize
    }

    /// The file's size, bytes.
    #[must_use]
    pub fn disk_bytes(&self) -> u64 {
        self.s.file.len().unwrap_or(0)
    }

    fn is_dead(&self, n: u32) -> bool {
        self.dead[n as usize / 64] >> (n % 64) & 1 == 1
    }

    fn mark_dead(&mut self, n: u32) {
        if !self.is_dead(n) {
            self.dead[n as usize / 64] |= 1 << (n % 64);
            self.n_dead += 1;
        }
    }

    /// The file's live node of `key`.
    fn lookup(&self, key: &[u8]) -> io::Result<Option<u32>> {
        let h = key_hash(key);
        let keys = &self.s.keys;
        let mut i = keys.partition_point(|x| x.0 < h);
        let mut st = SearchStats::default();
        while i < keys.len() && keys[i].0 == h {
            let n = keys[i].1;
            if !self.is_dead(n) {
                let b = self.s.unit(self.s.h.unit_of(n).0, &mut st)?;
                if self.s.rec(&b, n).key() == key {
                    return Ok(Some(n));
                }
            }
            i += 1;
        }
        Ok(None)
    }

    /// Whether `key` has a live vector.
    ///
    /// # Errors
    /// A block of the file can't be read.
    pub fn contains(&self, key: &[u8]) -> io::Result<bool> {
        Ok(self.delta.contains(key) || self.lookup(key)?.is_some())
    }

    /// Adds or replaces the vectors of `items` (a key given twice: the
    /// last one): a key whose vector is the file's stays as it is; others
    /// go to the delta graph, their old node in the file marked dead.
    ///
    /// # Errors
    /// A block of the file can't be read.
    pub fn insert_batch<K: AsRef<[u8]>>(
        &mut self,
        items: &[(K, &[f32])],
        threads: usize,
    ) -> io::Result<Inserted> {
        let (dims, metric) = (self.dims(), self.metric());
        let mut last: std::collections::HashMap<&[u8], usize> =
            std::collections::HashMap::with_capacity(items.len());
        for (i, (k, _)) in items.iter().enumerate() {
            last.insert(k.as_ref(), i);
        }
        let mut out = Inserted::default();
        let mut rest: Vec<(&[u8], &[f32])> = Vec::new();
        let mut st = SearchStats::default();
        let mut buf = vec![0.0f32; dims];
        for (i, (k, v)) in items.iter().enumerate() {
            let k = k.as_ref();
            if last.get(k) != Some(&i) {
                continue;
            }
            if let Some(n) = self.lookup(k)? {
                let p = prepare(metric, dims, v);
                let b = self.s.unit(self.s.h.unit_of(n).0, &mut st)?;
                self.s.rec(&b, n).vec_into(&mut buf);
                if p.as_deref() == Some(buf.as_slice()) {
                    out.same += 1;
                    continue;
                }
                self.mark_dead(n);
            }
            rest.push((k, v));
        }
        let d = self.delta.insert_batch(&rest, threads);
        out.added += d.added;
        out.same += d.same;
        out.refused += d.refused;
        Ok(out)
    }

    /// Removes `key`'s vector; false when it has none.
    ///
    /// # Errors
    /// A block of the file can't be read.
    pub fn remove(&mut self, key: &[u8]) -> io::Result<bool> {
        if self.delta.remove(key) {
            return Ok(true);
        }
        if let Some(n) = self.lookup(key)? {
            self.mark_dead(n);
            return Ok(true);
        }
        Ok(false)
    }

    /// The `k` live keys nearest `q` that `keep` takes, nearest first, with
    /// the metric's distance (`1 − cos`, or Euclidean), exact: from the
    /// file's full vectors and the delta's.
    ///
    /// # Errors
    /// A block of the file can't be read or is damaged.
    pub fn search(
        &self,
        q: &[f32],
        k: usize,
        ef: usize,
        keep: Option<Keep<'_>>,
    ) -> io::Result<Vec<(Arc<[u8]>, f32)>> {
        let mut st = SearchStats::default();
        self.search_with(q, k, &SearchOpts::new(k, ef), keep, &mut st)
    }

    /// [`DiskIndex::search`] with every knob, counting what it did in `st`.
    ///
    /// # Errors
    /// A block of the file can't be read or is damaged.
    pub fn search_with(
        &self,
        q: &[f32],
        k: usize,
        o: &SearchOpts,
        keep: Option<Keep<'_>>,
        st: &mut SearchStats,
    ) -> io::Result<Vec<(Arc<[u8]>, f32)>> {
        let metric = self.metric();
        let Some(qp) = prepare(metric, self.dims(), q) else {
            return Ok(Vec::new());
        };
        let dead = |n: u32| self.is_dead(n);
        let base = self.s.search(&qp, k, o, keep, &dead, st)?;
        let mut all: Vec<(Arc<[u8]>, f32)> = base
            .into_iter()
            .map(|(d, key)| (key, metric_distance(metric, d)))
            .collect();
        if !self.delta.is_empty() {
            all.extend(self.delta.search(q, k, o.l.max(k), keep));
            all.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            all.truncate(k);
        }
        Ok(all)
    }

    /// A copy of the changes since the build, to save while the index goes on.
    #[must_use]
    pub fn state(&self) -> State {
        State {
            base: self.s.h.id,
            dead: self.dead.clone(),
            delta: self.delta.snapshot(),
        }
    }

    /// Reads the changes [`State::save`] wrote for this file, returning its
    /// meta.
    ///
    /// # Errors
    /// The state file is missing or damaged, or belongs to another file
    /// (another generation).
    pub fn load_state(&mut self, path: &Path) -> io::Result<Vec<u8>> {
        let (g, m) = hnsw::Graph::load(path)?;
        let mut c = Cur { b: &m, at: 0 };
        if c.take(4)? != STATE_MAGIC {
            return Err(bad("not a state file"));
        }
        if c.u64()? != self.s.h.id {
            return Err(bad("the state of another generation"));
        }
        let nw = usize::try_from(c.u64()?).map_err(|_| bad("state"))?;
        if nw != self.dead.len() {
            return Err(bad("state of another size"));
        }
        let mut dead = Vec::with_capacity(nw);
        for _ in 0..nw {
            dead.push(c.u64()?);
        }
        let ml = c.u32()? as usize;
        let meta = c.take(ml)?.to_vec();
        if g.params().dims != self.dims() || g.params().metric != self.metric() {
            return Err(bad("a delta of another shape"));
        }
        self.n_dead = dead.iter().map(|w| w.count_ones() as usize).sum();
        self.dead = dead;
        self.delta = g;
        Ok(meta)
    }

    /// Every live key: the file's (read in order, a block at a time) and
    /// the delta's.
    ///
    /// # Errors
    /// A block can't be read.
    pub fn live_keys(&self) -> io::Result<Vec<Arc<[u8]>>> {
        let mut out: Vec<Arc<[u8]>> = Vec::with_capacity(self.len());
        let mut held: Option<(u64, Arc<[u8]>)> = None;
        for n in 0..self.base_len() as u32 {
            if self.is_dead(n) {
                continue;
            }
            let u = self.s.h.unit_of(n).0;
            if held.as_ref().is_none_or(|h| h.0 != u) {
                held = Some((u, self.s.read_unit_uncached(u)?));
            }
            if let Some((_, b)) = &held {
                out.push(Arc::from(self.s.rec(b, n).key()));
            }
        }
        out.extend(self.delta.live().map(|(k, _)| Arc::clone(k)));
        Ok(out)
    }

    /// What a new generation is built from: the live nodes and a copy of
    /// the delta, owned, so the build can run on a thread of its own while
    /// this index goes on taking changes.
    #[must_use]
    pub fn rebuild_source(&self) -> Rebuild {
        let nodes: Vec<u32> = (0..self.base_len() as u32)
            .filter(|n| !self.is_dead(*n))
            .collect();
        let delta: Vec<(Arc<[u8]>, Vec<f32>)> = self
            .delta
            .live()
            .map(|(k, v)| (Arc::clone(k), v.to_vec()))
            .collect();
        let max_key = delta
            .iter()
            .map(|x| x.0.len())
            .max()
            .unwrap_or(0)
            .max(self.s.h.key_slot);
        Rebuild(Live {
            s: Arc::clone(&self.s),
            nodes,
            delta,
            max_key,
        })
    }

    /// Writes a new generation at `path` from the live nodes and the delta.
    ///
    /// # Errors
    /// A block can't be read, or the new file can't be written.
    pub fn rebuild(
        &self,
        path: &Path,
        o: &BuildOpts,
        progress: Option<&AtomicUsize>,
    ) -> io::Result<BuildStats> {
        self.rebuild_source().build(path, o, progress)
    }
}

/// The input of a new generation ([`DiskIndex::rebuild_source`]).
#[derive(Debug)]
pub struct Rebuild(Live);

impl Rebuild {
    /// Vectors the new generation will hold.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.nodes.len() + self.0.delta.len()
    }

    /// No vector.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Builds it at `path`.
    ///
    /// # Errors
    /// A block can't be read, or the file can't be written.
    pub fn build(
        &self,
        path: &Path,
        o: &BuildOpts,
        progress: Option<&AtomicUsize>,
    ) -> io::Result<BuildStats> {
        let mut o = o.clone();
        o.metric = self.0.s.h.metric;
        build(&self.0, path, &o, progress)
    }
}

/// A file's live nodes and a delta's vectors, as build items.
#[derive(Debug)]
struct Live {
    s: Arc<Shared>,
    nodes: Vec<u32>,
    delta: Vec<(Arc<[u8]>, Vec<f32>)>,
    max_key: usize,
}

impl Live {
    fn each(&self, lo: usize, hi: usize, f: &mut KeyedFn<'_>) {
        let mut buf = vec![0.0f32; self.s.h.dims];
        let mut held: Option<(u64, Arc<[u8]>)> = None;
        let nb = self.nodes.len();
        for i in lo..hi {
            if i < nb {
                let n = self.nodes[i];
                let u = self.s.h.unit_of(n).0;
                if held.as_ref().is_none_or(|h| h.0 != u) {
                    match self.s.read_unit_uncached(u) {
                        Ok(b) => held = Some((u, b)),
                        Err(e) => {
                            tracing::warn!(error = %e, "vector index rebuild: block unreadable");
                            buf.fill(f32::NAN);
                            f(i, &[], &buf);
                            continue;
                        }
                    }
                }
                if let Some((_, b)) = &held {
                    let r = self.s.rec(b, n);
                    r.vec_into(&mut buf);
                    f(i, r.key(), &buf);
                }
            } else {
                let (k, v) = &self.delta[i - nb];
                f(i, k, v);
            }
        }
    }
}

impl VecSource for Live {
    fn dims(&self) -> usize {
        self.s.h.dims
    }

    fn len(&self) -> usize {
        self.nodes.len() + self.delta.len()
    }

    fn get(&self, i: usize, out: &mut [f32]) {
        self.each(i, i + 1, &mut |_, _, v| out.copy_from_slice(v));
    }

    fn scan(&self, lo: usize, hi: usize, f: &mut dyn FnMut(usize, &[f32])) {
        self.each(lo, hi, &mut |i, _, v| f(i, v));
    }
}

impl Items for Live {
    fn key(&self, i: usize) -> Vec<u8> {
        let mut k = Vec::new();
        self.each(i, i + 1, &mut |_, key, _| k = key.to_vec());
        k
    }

    fn scan_keyed(&self, lo: usize, hi: usize, f: &mut KeyedFn<'_>) {
        self.each(lo, hi, f);
    }

    fn max_key(&self) -> usize {
        self.max_key
    }

    fn prepared(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests;
