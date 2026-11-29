//! Whether plans read an automatic graph, and with which walk: the one
//! check the planner's vector search makes ([`admit`]), set by the loop
//! from the graph records on the node that leads the tenant's unit.
//!
//! ```text
//! admit(tenant, object, index, ef, q):
//!   not an automatic graph's name  -> Some(ef)      (declared and other own indexes)
//!   serving                        -> Some(max(ef, the record's ef)), a read counted
//!   validating                     -> None (exact), q kept as a validation query
//!   anything else, unknown         -> None (exact)
//! ```
//!
//! A restart or a new leader starts with nothing open: searches are exact
//! until the loop's first tick there reads the records.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

use sprig_advisor::autoindex::model::is_auto_name;

/// Validation queries kept per graph.
pub(crate) const KEEP_QUERIES: usize = 64;

/// What plans may do with one automatic graph.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Open {
    /// Read it, walking at least this wide.
    Serve(usize),
    /// Not yet: keep the queries searches bring, for validation.
    Collect,
}

#[derive(Debug, Default)]
struct Entry {
    open: Option<Open>,
    reads: u64,
    last_read_us: Option<u64>,
    /// Queries seen while collecting: (vector, k).
    queries: VecDeque<(Vec<f32>, usize)>,
}

type Key = (u64, u32, String);

fn map() -> MutexGuard<'static, HashMap<Key, Entry>> {
    static M: OnceLock<Mutex<HashMap<Key, Entry>>> = OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

fn now_us() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros(),
    )
    .unwrap_or(u64::MAX)
}

/// The walk a search of `index` (table `object` of `tenant`) may take
/// for `k` rows nearest `q` at `ef`, or `None`: search exactly (module
/// docs).
pub(crate) fn admit(
    tenant: u64,
    object: u32,
    index: &str,
    ef: usize,
    q: &[f32],
    k: usize,
) -> Option<usize> {
    if !is_auto_name(index) {
        return Some(ef);
    }
    let mut m = map();
    let e = m.get_mut(&(tenant, object, index.to_owned()))?;
    match e.open.as_ref()? {
        Open::Serve(min) => {
            let ef = ef.max(*min);
            e.reads += 1;
            e.last_read_us = Some(now_us());
            Some(ef)
        }
        Open::Collect => {
            if e.queries.len() >= KEEP_QUERIES {
                e.queries.pop_front();
            }
            e.queries.push_back((q.to_vec(), k));
            None
        }
    }
}

/// Sets what plans may do with `index` (`None`: nothing).
pub(crate) fn set(tenant: u64, object: u32, index: &str, open: Option<Open>) {
    let mut m = map();
    let key = (tenant, object, index.to_owned());
    match open {
        Some(o) => {
            let e = m.entry(key).or_default();
            if e.open.as_ref() != Some(&o) {
                if !matches!(o, Open::Collect) {
                    e.queries.clear();
                }
                e.open = Some(o);
            }
        }
        None => {
            m.remove(&key);
        }
    }
}

/// Forgets every graph of `tenant` but those `keep` names (the loop's
/// view after a pass; a tenant that left the node: none).
pub(crate) fn retain(tenant: u64, keep: &dyn Fn(u32, &str) -> bool) {
    map().retain(|(t, o, n), _| *t != tenant || keep(*o, n));
}

/// The reads counted since the last call, and the last read's time.
pub(crate) fn take_reads(tenant: u64, object: u32, index: &str) -> (u64, Option<u64>) {
    map()
        .get_mut(&(tenant, object, index.to_owned()))
        .map_or((0, None), |e| {
            (std::mem::take(&mut e.reads), e.last_read_us)
        })
}

/// The queries kept for validation (taken).
pub(crate) fn take_queries(tenant: u64, object: u32, index: &str) -> Vec<(Vec<f32>, usize)> {
    map()
        .get_mut(&(tenant, object, index.to_owned()))
        .map(|e| e.queries.drain(..).collect())
        .unwrap_or_default()
}

/// Tenants with any automatic graph open here.
pub(crate) fn tenants() -> Vec<u64> {
    let mut t: Vec<u64> = map().keys().map(|k| k.0).collect();
    t.sort_unstable();
    t.dedup();
    t
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_automatic_graphs_are_gated() {
        let t = 91_000_000_001;
        assert_eq!(admit(t, 7, "my_vector_index", 128, &[1.0], 10), Some(128));
        assert_eq!(admit(t, 7, "embedding", 1000, &[1.0], 1000), Some(1000));
        let n = "sprig_auto_v0011aabb";
        assert_eq!(admit(t, 7, n, 128, &[1.0], 10), None);
        set(t, 7, n, Some(Open::Collect));
        for i in 0..(KEEP_QUERIES + 5) {
            assert_eq!(admit(t, 7, n, 128, &[i as f32], 10), None);
        }
        let qs = take_queries(t, 7, n);
        assert_eq!(qs.len(), KEEP_QUERIES);
        assert_eq!(qs[0].0, vec![5.0]);
        assert!(take_queries(t, 7, n).is_empty());
        set(t, 7, n, Some(Open::Serve(256)));
        assert_eq!(admit(t, 7, n, 128, &[1.0], 10), Some(256));
        assert_eq!(admit(t, 7, n, 512, &[1.0], 10), Some(512));
        let (reads, last) = take_reads(t, 7, n);
        assert_eq!(reads, 2);
        assert!(last.is_some());
        assert_eq!(take_reads(t, 7, n).0, 0);
        assert!(tenants().contains(&t));
        retain(t, &|_, _| false);
        assert_eq!(admit(t, 7, n, 128, &[1.0], 10), None);
        set(t, 8, n, Some(Open::Serve(128)));
        set(t, 8, n, None);
        assert_eq!(admit(t, 8, n, 128, &[1.0], 10), None);
    }
}
