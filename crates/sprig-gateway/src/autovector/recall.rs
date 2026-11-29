//! Recall validation of every vector index the node searches: one graph
//! search in `1 / vector.recall_sample_rate` keeps its query ([`offer`]),
//! and the loop's tick re-runs those queries exactly against the same
//! graph, off the query path ([`measure_all`]).
//!
//! ```text
//! offer(index, q, k, ef)        on the search path: one atomic add; the
//!                               sampled one copies q (at most 32 kept per
//!                               index; never logged or stored)
//! measure_all(manager)          each tick: per index, as many kept queries
//!                               as ~64M distance terms allow (at least 1):
//!                               sprig_vector::recall::graph_recall(graph,
//!                               q, k, ef) = the walk against an exact scan
//!                               of the graph's live vectors
//! figures                       per index, the last 200 measurements: the
//!                               mean is sprig_vector_recall_ratio and
//!                               SHOW SPRIG VECTOR INDEXES' RECALL; an
//!                               automatic graph's loop also takes the ones
//!                               measured at its current ef
//! ```
//!
//! The exact side is the graph's own live vectors, so the figure is the
//! graph's recall for unfiltered searches; a filtered search re-ranks the
//! same candidates by exact distance and grows its list, so it never does
//! worse than this per candidate read.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use super::settings;
use crate::engine::vector::{Manager, VecIndex};

/// Queries kept per index between ticks.
const KEEP: usize = 32;
/// Measurements kept per index for its figure.
const WINDOW: usize = 200;
/// Distance terms (vectors x dimensions) one index's measurements may
/// cost per tick.
const TERMS_PER_TICK: u64 = 64 << 20;

type Key = (u64, u32, String);

/// A sampled search.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Sample {
    pub q: Vec<f32>,
    pub k: usize,
    pub ef: usize,
}

#[derive(Debug, Default)]
struct State {
    kept: HashMap<Key, VecDeque<Sample>>,
    /// Per index: the last measurements (recall, ef), and those the loop
    /// hasn't taken yet.
    window: HashMap<Key, VecDeque<(f64, usize)>>,
    fresh: HashMap<Key, Vec<(f64, usize)>>,
    at_us: HashMap<Key, u64>,
}

fn state() -> MutexGuard<'static, State> {
    static S: OnceLock<Mutex<State>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(State::default()))
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

static SEEN: AtomicU64 = AtomicU64::new(0);

/// A graph search of `index` (table `object` of `tenant`) for the `k`
/// nearest `q` at `ef`: kept for measuring at the sample rate.
pub(crate) fn offer(tenant: u64, object: u32, index: &str, q: &[f32], k: usize, ef: usize) {
    offer_every(
        settings::sample_every_for(tenant),
        tenant,
        object,
        index,
        q,
        k,
        ef,
    );
}

/// [`offer`] at one search in `every` (0: none).
fn offer_every(every: u64, tenant: u64, object: u32, index: &str, q: &[f32], k: usize, ef: usize) {
    if every == 0 || !SEEN.fetch_add(1, Ordering::Relaxed).is_multiple_of(every) {
        return;
    }
    let mut s = state();
    let kept = s
        .kept
        .entry((tenant, object, index.to_owned()))
        .or_default();
    if kept.len() >= KEEP {
        kept.pop_front();
    }
    kept.push_back(Sample {
        q: q.to_vec(),
        k,
        ef,
    });
}

/// Measures `samples` on `ix` (as many as the per-tick cost allows).
pub(crate) fn measure(ix: &VecIndex, samples: &[Sample]) -> Vec<(f64, usize)> {
    let (n, dims) = ix
        .with_graph(|g| (g.len() as u64, g.params().dims as u64))
        .unwrap_or((0, 0));
    if n == 0 {
        return Vec::new();
    }
    let per = n.saturating_mul(dims.max(1));
    let room = usize::try_from((TERMS_PER_TICK / per.max(1)).clamp(1, 16)).unwrap_or(1);
    samples
        .iter()
        .take(room)
        .filter_map(|s| {
            ix.with_graph(|g| sprig_vector::recall::graph_recall(g, &s.q, s.k, s.ef, None))
                .flatten()
                .map(|r| (r, s.ef))
        })
        .collect()
}

/// Notes measurements of one index.
pub(crate) fn note(tenant: u64, object: u32, index: &str, got: &[(f64, usize)], now_us: u64) {
    if got.is_empty() {
        return;
    }
    let key = (tenant, object, index.to_owned());
    let mut s = state();
    let w = s.window.entry(key.clone()).or_default();
    for x in got {
        if w.len() >= WINDOW {
            w.pop_front();
        }
        w.push_back(*x);
    }
    s.fresh
        .entry(key.clone())
        .or_default()
        .extend_from_slice(got);
    s.at_us.insert(key, now_us);
}

/// Measures the kept queries of every index `m` holds, on a blocking
/// thread; returns per index the new measurements.
pub(crate) async fn measure_all(m: &Arc<Manager>, now_us: u64) -> Vec<(Key, Vec<(f64, usize)>)> {
    let work: Vec<(Key, Vec<Sample>)> = {
        let mut s = state();
        let keys: Vec<Key> = s.kept.keys().cloned().collect();
        keys.into_iter()
            .filter_map(|k| {
                let v: Vec<Sample> = s.kept.remove(&k)?.into_iter().collect();
                (!v.is_empty()).then_some((k, v))
            })
            .collect()
    };
    if work.is_empty() {
        return Vec::new();
    }
    let m = Arc::clone(m);
    let done = tokio::task::spawn_blocking(move || {
        work.into_iter()
            .filter_map(|(key, samples)| {
                let ix = m.find(key.0, key.1, &key.2)?;
                let got = measure(&ix, &samples);
                Some((key, got))
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();
    for (k, got) in &done {
        note(k.0, k.1, &k.2, got, now_us);
    }
    done
}

/// An index's figure: mean recall over its last measurements, how many,
/// the last one's time.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Figure {
    pub recall: f64,
    pub samples: usize,
    pub at_us: u64,
}

/// The figure of `index`, if it was measured.
pub(crate) fn figure(tenant: u64, object: u32, index: &str) -> Option<Figure> {
    let key = (tenant, object, index.to_owned());
    let s = state();
    let w = s.window.get(&key)?;
    let xs: Vec<f64> = w.iter().map(|x| x.0).collect();
    Some(Figure {
        recall: sprig_vector::recall::mean(&xs)?,
        samples: xs.len(),
        at_us: s.at_us.get(&key).copied().unwrap_or(0),
    })
}

/// The measurements of `index` the loop hasn't taken, at `ef` or wider:
/// (sum, count).
pub(crate) fn take_fresh(tenant: u64, object: u32, index: &str, ef: usize) -> (f64, u64) {
    let key = (tenant, object, index.to_owned());
    state()
        .fresh
        .remove(&key)
        .unwrap_or_default()
        .iter()
        .filter(|x| x.1 >= ef)
        .fold((0.0, 0), |(s, n), x| (s + x.0, n + 1))
}

/// Forgets `index`'s figures (a new graph replaces it).
pub(crate) fn forget(tenant: u64, object: u32, index: &str) {
    let key = (tenant, object, index.to_owned());
    let mut s = state();
    s.kept.remove(&key);
    s.window.remove(&key);
    s.fresh.remove(&key);
    s.at_us.remove(&key);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampling_follows_the_rate_and_figures_follow_the_measurements() {
        let t = 92_000_000_001;
        for i in 0..40 {
            offer_every(1, t, 3, "ix", &[i as f32], 10, 128);
        }
        assert_eq!(
            state().kept.get(&(t, 3, "ix".into())).map(VecDeque::len),
            Some(KEEP)
        );
        offer_every(0, t, 4, "ix", &[1.0], 10, 128);
        assert!(!state().kept.contains_key(&(t, 4, "ix".into())));
        note(t, 3, "ix", &[(1.0, 128), (0.5, 128), (0.9, 256)], 7);
        let f = figure(t, 3, "ix").unwrap_or_else(|| panic!("figure"));
        assert_eq!((f.samples, f.at_us), (3, 7));
        assert!((f.recall - 0.8).abs() < 1e-9);
        let (sum, n) = take_fresh(t, 3, "ix", 256);
        assert_eq!(n, 1);
        assert!((sum - 0.9).abs() < 1e-9);
        assert_eq!(take_fresh(t, 3, "ix", 128).1, 0);
        forget(t, 3, "ix");
        assert!(figure(t, 3, "ix").is_none());
    }
}
