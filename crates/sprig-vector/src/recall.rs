//! Recall of an HNSW graph ([`crate::hnsw`]) for one query: the graph's
//! walk against an exact scan of the same live vectors.
//!
//! ```text
//! recall(g, q, k, ef, skip):
//!   walk  := g.search(q, k (+1 when a key is skipped), ef), without skip
//!   exact := distance of q to every live vector (brute::distance)
//!   kk    := min(k, live vectors other than skip)
//!   t     := the kk-th smallest exact distance
//!   recall = |walk keys whose exact distance <= t| / kk
//! ```
//!
//! Ties at the `kk`-th distance count for either side, so a walk that
//! returns another of several equally near vectors isn't a miss. The graph
//! ranks by the stored vectors (unit length under cosine), so the exact
//! distances are of the same vectors the walk compares.

use std::collections::HashSet;

use crate::brute;
use crate::hnsw::Graph;

/// The recall at `k` of `g`'s walk with `ef` candidates for `q` (`skip`:
/// a key left out of both lists, the query's own row when the query is a
/// stored vector). `None` when the graph holds no other vector or `q` is
/// not one it can search (other dimensions, not finite).
#[must_use]
pub fn graph_recall(g: &Graph, q: &[f32], k: usize, ef: usize, skip: Option<&[u8]>) -> Option<f64> {
    if k == 0 || q.len() != g.params().dims || q.iter().any(|x| !x.is_finite()) {
        return None;
    }
    let extra = usize::from(skip.is_some());
    let walk: Vec<_> = g
        .search(q, k + extra, ef.max(k + extra), None)
        .into_iter()
        .filter(|(key, _)| skip != Some(key.as_ref()))
        .take(k)
        .collect();
    let metric = g.params().metric;
    let wanted: HashSet<&[u8]> = walk.iter().map(|(key, _)| key.as_ref()).collect();
    let mut all: Vec<f64> = Vec::with_capacity(g.len());
    let mut found: Vec<f64> = Vec::with_capacity(walk.len());
    for (key, v) in g.live() {
        if skip == Some(key.as_ref()) {
            continue;
        }
        let d = brute::distance(metric, q, v);
        if wanted.contains(key.as_ref()) {
            found.push(d);
        }
        all.push(d);
    }
    let kk = k.min(all.len());
    if kk == 0 {
        return None;
    }
    let (_, t, _) = all.select_nth_unstable_by(kk - 1, f64::total_cmp);
    let t = *t + 1e-9 + t.abs() * 1e-6;
    let hits = found.iter().filter(|d| **d <= t).count().min(kk);
    Some(hits as f64 / kk as f64)
}

/// The mean of `xs` (`None` when empty).
#[must_use]
pub fn mean(xs: &[f64]) -> Option<f64> {
    (!xs.is_empty()).then(|| xs.iter().sum::<f64>() / xs.len() as f64)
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

    fn graph(n: u64, dims: usize, metric: Metric) -> Graph {
        let items: Vec<(Vec<u8>, Vec<f32>)> = (0..n)
            .map(|i| (i.to_be_bytes().to_vec(), vector(i, dims)))
            .collect();
        let refs: Vec<(&[u8], &[f32])> = items
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        let mut g = Graph::new(Params::new(dims, metric));
        g.insert_batch(&refs, 2);
        g
    }

    #[test]
    fn a_small_graph_walks_everything_and_recall_is_one() {
        let g = graph(200, 8, Metric::Euclidean);
        for i in 0..20u64 {
            let q = vector(10_000 + i, 8);
            assert_eq!(graph_recall(&g, &q, 10, 400, None), Some(1.0));
        }
    }

    #[test]
    fn a_stored_vector_as_the_query_skips_itself() {
        let g = graph(500, 16, Metric::Cosine);
        let me = 7u64.to_be_bytes();
        let q = vector(7, 16);
        let r = graph_recall(&g, &q, 10, 500, Some(&me)).unwrap_or(0.0);
        assert!((r - 1.0).abs() < 1e-9, "{r}");
        // Without the skip the query's own row is its nearest.
        let walk = g.search(&q, 1, 64, None);
        assert_eq!(walk.first().map(|(k, _)| k.to_vec()), Some(me.to_vec()));
    }

    #[test]
    fn a_narrow_walk_on_a_large_graph_misses_some_and_a_wider_one_fewer() {
        let g = graph(8_000, 32, Metric::Euclidean);
        let at = |ef: usize| {
            let rs: Vec<f64> = (0..30u64)
                .filter_map(|i| graph_recall(&g, &vector(1_000_000 + i, 32), 10, ef, None))
                .collect();
            mean(&rs).unwrap_or(0.0)
        };
        let (narrow, wide) = (at(10), at(400));
        assert!(narrow < wide, "{narrow} {wide}");
        assert!(wide > 0.9, "{wide}");
    }

    #[test]
    fn nothing_to_measure() {
        let g = graph(1, 4, Metric::Euclidean);
        let me = 0u64.to_be_bytes();
        assert_eq!(graph_recall(&g, &vector(0, 4), 10, 10, Some(&me)), None);
        assert_eq!(graph_recall(&g, &[1.0, 2.0], 10, 10, None), None);
        assert_eq!(graph_recall(&g, &[f32::NAN; 4], 10, 10, None), None);
        assert_eq!(mean(&[]), None);
    }
}
