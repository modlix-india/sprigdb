//! One vector index's graph in either form: held in memory
//! ([`crate::hnsw::Graph`], `f32`) or in a file ([`crate::disk::DiskIndex`]),
//! behind the calls the engine's apply-time index makes. An index starts in
//! memory and moves to a file when it grows large or the node can't hold
//! it ([`to_disk`]); from then on its changes go to the file's delta, and a
//! rebuild writes a new generation.

use std::io;
use std::path::Path;
use std::sync::Arc;

use crate::disk::{self, BuildOpts, BuildStats, DiskIndex, Items, OpenOpts};
use crate::hnsw::{Graph, Inserted, Keep};
use crate::index::Metric;
use crate::vamana::VecSource;

/// A graph in memory or in a file.
#[derive(Debug)]
pub enum Store {
    /// Held in memory whole.
    Mem(Box<Graph>),
    /// In a file, read through a page cache.
    Disk(Box<DiskIndex>),
}

impl Store {
    /// Values per vector.
    #[must_use]
    pub fn dims(&self) -> usize {
        match self {
            Self::Mem(g) => g.params().dims,
            Self::Disk(d) => d.dims(),
        }
    }

    /// The distance.
    #[must_use]
    pub fn metric(&self) -> Metric {
        match self {
            Self::Mem(g) => g.params().metric,
            Self::Disk(d) => d.metric(),
        }
    }

    /// Live keys.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Mem(g) => g.len(),
            Self::Disk(d) => d.len(),
        }
    }

    /// No live key.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Dead nodes.
    #[must_use]
    pub fn dead(&self) -> usize {
        match self {
            Self::Mem(g) => g.dead(),
            Self::Disk(d) => d.dead(),
        }
    }

    /// Memory held, bytes.
    #[must_use]
    pub fn bytes(&self) -> usize {
        match self {
            Self::Mem(g) => g.bytes(),
            Self::Disk(d) => d.bytes(),
        }
    }

    /// How its graph is built (the disk form: its dimensions and metric with
    /// the default links).
    #[must_use]
    pub fn params(&self) -> crate::hnsw::Params {
        match self {
            Self::Mem(g) => g.params(),
            Self::Disk(d) => crate::hnsw::Params::new(d.dims(), d.metric()),
        }
    }

    /// The in-memory graph (`None` for the disk form).
    #[must_use]
    pub fn as_mem(&self) -> Option<&Graph> {
        match self {
            Self::Mem(g) => Some(g),
            Self::Disk(_) => None,
        }
    }

    /// Whether it is in a file.
    #[must_use]
    pub fn is_disk(&self) -> bool {
        matches!(self, Self::Disk(_))
    }

    /// The memory it needs whatever the node's load: an in-memory graph
    /// all of it; the disk form its compressed vectors, key index, dead
    /// marks and delta (its cache and links come and go with the node's
    /// memory).
    #[must_use]
    pub fn charged_bytes(&self) -> usize {
        match self {
            Self::Mem(g) => g.bytes(),
            Self::Disk(d) => d.min_bytes(),
        }
    }

    /// Every live key.
    ///
    /// # Errors
    /// A block of the file can't be read.
    pub fn live_keys(&self) -> io::Result<Vec<Arc<[u8]>>> {
        match self {
            Self::Mem(g) => Ok(g.live().map(|(k, _)| Arc::clone(k)).collect()),
            Self::Disk(d) => d.live_keys(),
        }
    }

    /// Nodes in the graph or the file, dead ones included.
    #[must_use]
    pub fn nodes(&self) -> usize {
        match self {
            Self::Mem(g) => g.nodes(),
            Self::Disk(d) => d.base_len() + d.delta_len(),
        }
    }

    /// Removes every vector (the disk form becomes an empty graph in
    /// memory). The disk form's files stay: the caller voids and removes
    /// them (the gateway's `ondisk::clear_files`), or a restart would open
    /// them again.
    pub fn clear(&mut self) {
        match self {
            Self::Mem(g) => g.clear(),
            Self::Disk(d) => {
                let p = crate::hnsw::Params::new(d.dims(), d.metric());
                *self = Self::Mem(Box::new(Graph::new(p)));
            }
        }
    }

    /// Adds or replaces vectors.
    ///
    /// # Errors
    /// A block of the file can't be read.
    pub fn insert_batch<K: AsRef<[u8]>>(
        &mut self,
        items: &[(K, &[f32])],
        threads: usize,
    ) -> io::Result<Inserted> {
        match self {
            Self::Mem(g) => Ok(g.insert_batch(items, threads)),
            Self::Disk(d) => d.insert_batch(items, threads),
        }
    }

    /// Removes a key's vector.
    ///
    /// # Errors
    /// A block of the file can't be read.
    pub fn remove(&mut self, key: &[u8]) -> io::Result<bool> {
        match self {
            Self::Mem(g) => Ok(g.remove(key)),
            Self::Disk(d) => d.remove(key),
        }
    }

    /// The `k` nearest live keys `keep` takes, with the metric's distance.
    ///
    /// # Errors
    /// A block of the file can't be read or is damaged (the caller then
    /// answers exactly).
    pub fn search(
        &self,
        q: &[f32],
        k: usize,
        ef: usize,
        keep: Option<Keep<'_>>,
    ) -> io::Result<Vec<(Arc<[u8]>, f32)>> {
        match self {
            Self::Mem(g) => Ok(g.search(q, k, ef, keep)),
            Self::Disk(d) => d.search(q, k, ef, keep),
        }
    }
}

/// A graph's live vectors as build items (already as the index stores them).
struct GraphItems<'a> {
    dims: usize,
    items: Vec<(&'a Arc<[u8]>, &'a [f32])>,
}

impl VecSource for GraphItems<'_> {
    fn dims(&self) -> usize {
        self.dims
    }

    fn len(&self) -> usize {
        self.items.len()
    }

    fn get(&self, i: usize, out: &mut [f32]) {
        out.copy_from_slice(self.items[i].1);
    }
}

impl Items for GraphItems<'_> {
    fn key(&self, i: usize) -> Vec<u8> {
        self.items[i].0.to_vec()
    }

    fn max_key(&self) -> usize {
        self.items.iter().map(|x| x.0.len()).max().unwrap_or(0)
    }

    fn prepared(&self) -> bool {
        true
    }
}

/// Writes the live vectors of an in-memory graph as an index file at
/// `path` (through a temporary name, renamed when complete).
///
/// # Errors
/// The file couldn't be written.
pub fn write_disk(g: &Graph, path: &Path, o: &BuildOpts) -> io::Result<BuildStats> {
    let p = g.params();
    let items = GraphItems {
        dims: p.dims,
        items: g.live().collect(),
    };
    let mut o = o.clone();
    o.metric = p.metric;
    disk::build(&items, path, &o, None)
}

/// Writes the live vectors of an in-memory graph as an index file at
/// `path` and opens it (`open`: the codes and mode to open with).
///
/// # Errors
/// The file couldn't be written or opened.
pub fn to_disk(
    g: &Graph,
    path: &Path,
    o: &BuildOpts,
    open: &OpenOpts,
) -> io::Result<(DiskIndex, BuildStats)> {
    let st = write_disk(g, path, o)?;
    Ok((DiskIndex::open(path, open)?, st))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hnsw::Params;
    use crate::quant::CodeKind;

    #[test]
    fn a_graph_moves_to_a_file_and_answers_the_same() {
        let (n, d) = (3_000, 16);
        let xs = crate::vamana::tests::data(n, d, 21);
        let keys: Vec<[u8; 8]> = (0..n as u64).map(u64::to_be_bytes).collect();
        let items: Vec<(&[u8], &[f32])> = keys
            .iter()
            .zip(xs.chunks_exact(d))
            .map(|(k, v)| (k.as_slice(), v))
            .collect();
        for metric in [Metric::Cosine, Metric::Euclidean] {
            let mut g = Graph::new(Params::new(d, metric));
            g.insert_batch(&items, 2);
            g.remove(&keys[5]);
            let dir =
                std::env::temp_dir().join(format!("sprig-store-{}-{metric:?}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let mut o = BuildOpts::new(metric);
            o.graph.threads = 2;
            o.codes = vec![CodeKind::Int8];
            let (ix, st) = to_disk(
                &g,
                &dir.join("base.vg"),
                &o,
                &OpenOpts {
                    codes: CodeKind::Int8,
                    resident: true,
                    cache: 1 << 20,
                },
            )
            .unwrap();
            assert_eq!(st.n, n - 1);
            let mut s = Store::Disk(Box::new(ix));
            let m = Store::Mem(Box::new(g));
            assert_eq!(s.len(), m.len());
            let mut same = 0;
            for q in xs.chunks_exact(d).step_by(97) {
                let a = m.search(q, 5, 64, None).unwrap();
                let b = s.search(q, 5, 64, None).unwrap();
                assert!(
                    (a[0].1 - b[0].1).abs() < 1e-4,
                    "{metric:?}: {} vs {}",
                    a[0].1,
                    b[0].1
                );
                same += usize::from(a[0].0 == b[0].0);
            }
            assert!(same >= 28, "{same} of 31 tops differ");
            assert!(
                !s.search(&xs[5 * d..6 * d], 3, 64, None)
                    .unwrap()
                    .iter()
                    .any(|x| x.0.as_ref() == keys[5])
            );
            assert!(s.remove(&keys[6]).unwrap());
            assert_eq!(s.len(), n - 2);
        }
    }
}
