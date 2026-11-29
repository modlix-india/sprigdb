//! What a vector index takes, estimated before it exists: bytes on disk,
//! the memory it needs at least to answer (resident), and the memory it
//! could use as an optional cache. Placement, the node's memory and an
//! automatic graph's recommendation reason about these for an index that
//! isn't built yet, or a unit about to move to a node that must build its
//! indexes. The representation is a parameter, never a fixed size per
//! vector.
//!
//! Two layouts:
//!
//! ```text
//! memory (today's crate::hnsw graph, held whole):
//!   resident = n · (values · 1.2 + 48 + 4·(2M + 1) + (24 + 4·(M + 1))/(M − 1) + key + 32 + 52)
//!   disk     = n · (values + links + key + 16)      its saved file
//!   cache    = 0
//! disk (a disk graph is the source of truth, memory holds what searches need):
//!   node     = 4·dims + 4·R + key + 8               full vector, R neighbours, key, count
//!   disk     = nodes packed in 4 KiB blocks, none straddling a block
//!   resident = n · (codes + 16)                     compressed vectors steering the search, id map
//!            + 256 nodes near the entry points
//!            + fresh · today's per-vector memory      the in-memory layer of new writes
//!   cache    = disk                                  hot blocks, up to the whole graph
//! codes: f32 4·dims, int8 dims + 8, binary dims/8, PQ its code bytes
//! ```
//!
//! The memory layout's terms follow [`crate::hnsw::Graph::bytes`], which
//! counts what a built graph holds (a growing `Vec` keeps spare room, the
//! 1.2). Measured (release, 384 dimensions, M = 16): 2,315 bytes a vector
//! at 100k vectors, 1,935 at 1M; the estimate gives about 2,100. The disk
//! layout follows the disk-first design (DiskANN-style blocks, compressed
//! vectors in memory, a fresh layer); its figures are estimates until that
//! index is built and measured.

use crate::hnsw::DEFAULT_M;

/// Bytes of a row key when the caller doesn't know it (an integer primary
/// key in key order takes 5 to 9).
pub const DEFAULT_KEY_BYTES: usize = 9;
/// Disk block size.
pub const BLOCK: u64 = 4096;
/// Nodes near the entry points a disk graph keeps in memory.
pub const ENTRY_NODES: u64 = 256;

/// How vectors are kept in memory to steer a search (the exact distance is
/// always taken from the full vector).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codes {
    /// 32-bit floats (today's in-memory graph).
    F32,
    /// One byte a value, with a scale and offset per vector.
    Int8,
    /// One bit a value.
    Binary,
    /// Product quantisation codes of this many bytes.
    Pq(u16),
}

impl Codes {
    /// Bytes one vector's codes take.
    #[must_use]
    pub fn bytes(self, dims: usize) -> u64 {
        match self {
            Self::F32 => 4 * dims as u64,
            Self::Int8 => dims as u64 + 8,
            Self::Binary => (dims as u64).div_ceil(8),
            Self::Pq(b) => u64::from(b),
        }
    }

    /// `f32`, `int8`, `binary` or `pq<bytes>`.
    #[must_use]
    pub fn name(self) -> String {
        match self {
            Self::F32 => "f32".into(),
            Self::Int8 => "int8".into(),
            Self::Binary => "binary".into(),
            Self::Pq(b) => format!("pq{b}"),
        }
    }
}

/// Where the index lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// Held whole in memory, saved to a file (today's graph).
    Memory,
    /// A disk graph of `degree` neighbours a node; memory holds codes,
    /// entry points and the fresh layer.
    Disk {
        /// Neighbours per node (R).
        degree: usize,
    },
}

/// What an estimate is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Repr {
    /// How vectors are kept in memory.
    pub codes: Codes,
    /// Where the index lives.
    pub layout: Layout,
    /// Links per level of the in-memory graph (at least [`DEFAULT_M`], as
    /// the engine builds them; also the fresh layer's).
    pub m: usize,
    /// Bytes of a row key.
    pub key_bytes: usize,
    /// Vectors in the fresh layer (disk layout).
    pub fresh: u64,
}

impl Repr {
    /// What the engine builds today: `f32`, held in memory, `m` links.
    #[must_use]
    pub const fn today(m: usize) -> Self {
        Self {
            codes: Codes::F32,
            layout: Layout::Memory,
            m,
            key_bytes: DEFAULT_KEY_BYTES,
            fresh: 0,
        }
    }

    /// A disk graph of degree 64 steered by `codes`, with `fresh` vectors
    /// in its fresh layer.
    #[must_use]
    pub const fn disk(codes: Codes, fresh: u64) -> Self {
        Self {
            codes,
            layout: Layout::Disk { degree: 64 },
            m: DEFAULT_M,
            key_bytes: DEFAULT_KEY_BYTES,
            fresh,
        }
    }
}

/// An index's estimated footprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Footprint {
    /// Bytes on disk.
    pub disk: u64,
    /// Bytes it needs in memory to answer at all.
    pub resident: u64,
    /// Bytes more it could use as a cache (hot blocks), at most.
    pub cache: u64,
}

/// Bytes one vector takes in today's in-memory graph.
fn in_memory(dims: usize, m: usize, key_bytes: usize) -> f64 {
    let m = m.max(DEFAULT_M) as f64;
    let values = 4.0 * dims as f64;
    let level0 = 48.0 + 4.0 * (2.0 * m + 1.0);
    let upper = (24.0 + 4.0 * (m + 1.0)) / (m - 1.0);
    values * 1.2 + level0 + upper + key_bytes as f64 + 32.0 + 52.0
}

/// The estimated footprint of an index of `n` vectors of `dims` values
/// (module docs).
#[must_use]
pub fn estimate(n: u64, dims: usize, r: Repr) -> Footprint {
    let key = r.key_bytes as u64;
    match r.layout {
        Layout::Memory => {
            let m = r.m.max(DEFAULT_M) as u64;
            let file = 4 * dims as u64 + 4 * (2 * m + 1) + 4 * (m + 1) / (m - 1) + key + 16;
            Footprint {
                disk: n.saturating_mul(file),
                resident: (n as f64 * in_memory(dims, r.m, r.key_bytes)).ceil() as u64,
                cache: 0,
            }
        }
        Layout::Disk { degree } => {
            let node = 4 * dims as u64 + 4 * degree as u64 + key + 8;
            let disk = if node <= BLOCK {
                n.div_ceil(BLOCK / node).saturating_mul(BLOCK)
            } else {
                n.saturating_mul(node.div_ceil(BLOCK) * BLOCK)
            };
            let fresh = (r.fresh as f64 * in_memory(dims, r.m, r.key_bytes)).ceil() as u64;
            let resident = n
                .saturating_mul(r.codes.bytes(dims) + 16)
                .saturating_add(ENTRY_NODES.min(n) * node)
                .saturating_add(fresh);
            Footprint {
                disk,
                resident,
                cache: disk,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Metric;
    use crate::hnsw::{Graph, Params};

    fn vector(i: u64, dims: usize) -> Vec<f32> {
        let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..dims)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                ((x >> 40) as f32 / (1u64 << 24) as f32) - 0.5
            })
            .collect()
    }

    #[test]
    fn the_measured_384_dimension_figures_are_in_range() {
        let one = estimate(1, 384, Repr::today(16));
        assert!((1_900..=2_300).contains(&one.resident), "{one:?}");
        assert_eq!(one.cache, 0);
        // A declared M below the engine's floor builds with 16 links.
        assert_eq!(estimate(1, 384, Repr::today(6)), one);
        assert!(estimate(1, 384, Repr::today(32)).resident > one.resident);
        let big = estimate(1_000_000, 384, Repr::today(16));
        assert!(
            (1_900_000_000..=2_300_000_000).contains(&big.resident),
            "{big:?}"
        );
    }

    #[test]
    fn a_disk_graph_keeps_codes_in_memory_and_the_rest_on_disk() {
        // The design's example: 10M at 384 dimensions with 32-byte PQ codes.
        let pq = estimate(10_000_000, 384, Repr::disk(Codes::Pq(32), 0));
        assert!(pq.resident < 600 << 20, "{pq:?}");
        assert!(pq.disk > 15 << 30 && pq.cache == pq.disk, "{pq:?}");
        // Against today's graph: about 17-23 GB in memory.
        let held = estimate(10_000_000, 384, Repr::today(16));
        assert!(held.resident > 15 << 30);
        // int8 and binary codes, and the fresh layer's cost.
        let bytes8 = estimate(10_000_000, 768, Repr::disk(Codes::Int8, 0));
        let bits = estimate(10_000_000, 768, Repr::disk(Codes::Binary, 0));
        assert!(bytes8.resident > bits.resident);
        let fresh = estimate(10_000_000, 768, Repr::disk(Codes::Binary, 100_000));
        assert!(fresh.resident > bits.resident + 100_000 * 3_000);
        // A node larger than a block takes whole blocks.
        let wide = estimate(10, 2048, Repr::disk(Codes::Int8, 0));
        assert_eq!(wide.disk, 10 * 3 * BLOCK);
        assert_eq!(Codes::Binary.bytes(768), 96);
        assert_eq!(Codes::Pq(32).name(), "pq32");
        assert_eq!(
            estimate(0, 384, Repr::disk(Codes::Int8, 0)),
            Footprint::default()
        );
    }

    #[test]
    fn the_estimate_is_near_what_a_built_graph_holds() {
        for (n, dims) in [(2_000u64, 32usize), (3_000, 96)] {
            let items: Vec<(Vec<u8>, Vec<f32>)> = (0..n)
                .map(|i| (i.to_be_bytes().to_vec(), vector(i, dims)))
                .collect();
            let refs: Vec<(&[u8], &[f32])> = items
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            let mut g = Graph::new(Params::new(dims, Metric::Euclidean));
            g.insert_batch(&refs, 2);
            let held = g.bytes() as f64;
            let est = estimate(
                n,
                dims,
                Repr {
                    key_bytes: 8,
                    ..Repr::today(16)
                },
            )
            .resident as f64;
            let r = est / held;
            assert!(
                (0.7..=1.4).contains(&r),
                "n {n} dims {dims}: estimate {est} held {held}"
            );
        }
    }
}
