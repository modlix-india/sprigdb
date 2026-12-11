//! An HNSW graph (hierarchical navigable small world): approximate nearest
//! neighbours over `f32` vectors, written here rather than taken from a
//! library.
//!
//! ```text
//! level 2   e ─────────────── x            a node's level is drawn at insert
//! level 1   e ──── a ──── x ──── b         (−ln U / ln M), so each level up
//! level 0   e ─ c ─ a ─ d ─ x ─ f ─ b ─ g  holds about 1/M of the one below
//!
//! search(q): greedy from the entry e down to level 1, then a beam of ef
//! candidates at level 0; the best k that pass the filter come back.
//! ```
//!
//! - **Nodes** carry a key (the row key of the index's source), the vector,
//!   a level and their links (at most `M` per level, `2M` at level 0).
//!   Cosine graphs keep unit vectors, so both metrics compare by a cheap
//!   distance (`1 − a·b`, squared Euclidean) with the same order as the
//!   real one.
//! - **Removal** marks a node dead: walks still pass through it (the links
//!   around it stay good), but it is never a result and never a new node's
//!   neighbour. A key written again with another vector gets a new node.
//!   [`Graph::compacted`] builds the graph again without the dead.
//! - **Inserts come in batches** ([`Graph::insert_batch`]): each batch of
//!   up to 256 new nodes finds its neighbours in parallel against the graph
//!   as it was (and the batch's earlier nodes), then the links back to them
//!   are added in parallel by ranges of nodes.
//! - **Files** ([`Graph::save`], [`Graph::load`]): one stream with a
//!   checksum and the caller's own trailer bytes (what the file covers);
//!   saved to a temporary name and renamed, so a kill leaves the old file
//!   or the new one.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use crate::index::Metric;

/// Links per node and level (level 0 has twice as many), unless set.
pub const DEFAULT_M: usize = 16;
/// Candidates a new node's neighbour search keeps, unless set.
pub const DEFAULT_EF_CONSTRUCTION: usize = 128;
/// New nodes linked together in one parallel step.
const BATCH: usize = 256;
/// The highest level a node may get.
const MAX_LEVEL: u8 = 16;
/// The file's first bytes, and its last.
const MAGIC: &[u8; 8] = b"SPRGHNSW";
const END: &[u8; 8] = b"SPRGEND1";
const VERSION: u32 = 2;

/// A search's filter: whether a key may be a result.
pub type Keep<'a> = &'a dyn Fn(&[u8]) -> bool;

/// How a graph is built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Params {
    /// Values per vector.
    pub dims: usize,
    /// The distance.
    pub metric: Metric,
    /// Links per node and level (`M`); level 0 keeps up to `2M`.
    pub m: usize,
    /// Candidates kept while a new node looks for its neighbours.
    pub ef_construction: usize,
}

impl Params {
    /// `dims` values under `metric`, with the default `M` and expansion.
    #[must_use]
    pub const fn new(dims: usize, metric: Metric) -> Self {
        Self {
            dims,
            metric,
            m: DEFAULT_M,
            ef_construction: DEFAULT_EF_CONSTRUCTION,
        }
    }

    fn max_links(&self, level: usize) -> usize {
        if level == 0 { self.m * 2 } else { self.m }
    }
}

/// A node at a distance (smaller is nearer); ties by node number.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Near {
    d: f32,
    n: u32,
}

impl Eq for Near {}

impl Ord for Near {
    fn cmp(&self, o: &Self) -> Ordering {
        self.d.total_cmp(&o.d).then(self.n.cmp(&o.n))
    }
}

impl PartialOrd for Near {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

/// `a · b`, eight lanes at a time.
fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0.0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for ((s, a), b) in acc.iter_mut().zip(x).zip(y) {
            *s += a * b;
        }
    }
    let mut s: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        s += x * y;
    }
    s
}

/// `|a − b|²`, eight lanes at a time; values so large the sum overflows
/// `f32` are summed in `f64` and saturate, so their order still holds.
fn l2sq(a: &[f32], b: &[f32]) -> f32 {
    let s = l2sq_f32(a, b);
    if s.is_finite() {
        return s;
    }
    let wide: f64 = a
        .iter()
        .zip(b)
        .map(|(x, y)| (f64::from(*x) - f64::from(*y)).powi(2))
        .sum();
    (wide.min(f64::from(f32::MAX))) as f32
}

fn l2sq_f32(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0.0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for ((s, a), b) in acc.iter_mut().zip(x).zip(y) {
            let d = a - b;
            *s += d * d;
        }
    }
    let mut s: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        let d = x - y;
        s += d * d;
    }
    s
}

/// The graph's own distance between two stored vectors.
fn raw(metric: Metric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        Metric::Cosine => 1.0 - dot(a, b),
        Metric::Euclidean => l2sq(a, b),
    }
}

/// Which nodes a search has reached: a tag per node, reset by a new
/// generation.
#[derive(Debug, Default)]
struct Visited {
    tags: Vec<u16>,
    cur: u16,
}

impl Visited {
    fn start(&mut self, n: usize) {
        if self.tags.len() < n {
            self.tags.resize(n, 0);
        }
        self.cur = self.cur.wrapping_add(1);
        if self.cur == 0 {
            self.tags.fill(0);
            self.cur = 1;
        }
    }

    /// True the first time `n` is seen in this search.
    fn first(&mut self, n: u32) -> bool {
        let t = &mut self.tags[n as usize];
        if *t == self.cur {
            false
        } else {
            *t = self.cur;
            true
        }
    }
}

/// The read-only parts a search walks.
struct View<'a> {
    p: Params,
    vecs: &'a [f32],
    links: &'a [Vec<Vec<u32>>],
}

impl View<'_> {
    fn vec(&self, n: u32) -> &[f32] {
        let d = self.p.dims;
        &self.vecs[n as usize * d..(n as usize + 1) * d]
    }

    fn dist(&self, q: &[f32], n: u32) -> f32 {
        raw(self.p.metric, q, self.vec(n))
    }

    fn links_of(&self, n: u32, level: usize) -> &[u32] {
        self.links
            .get(n as usize)
            .and_then(|l| l.get(level))
            .map_or(&[], Vec::as_slice)
    }

    /// The nearest node to `q` at `level`, greedily from `ep`.
    fn greedy(&self, q: &[f32], mut ep: Near, level: usize, reach: u32) -> Near {
        loop {
            let mut moved = false;
            for &nb in self.links_of(ep.n, level) {
                if nb >= reach {
                    continue;
                }
                let d = self.dist(q, nb);
                if d < ep.d {
                    ep = Near { d, n: nb };
                    moved = true;
                }
            }
            if !moved {
                return ep;
            }
        }
    }

    /// The best `ef` nodes `accept` takes at `level`, from `eps`, nearest
    /// first. Nodes from `reach` on are not walked (a batch's own nodes,
    /// whose links aren't in yet).
    #[allow(clippy::too_many_arguments)] // the walk's inputs and its scratch
    fn layer(
        &self,
        q: &[f32],
        eps: &[Near],
        ef: usize,
        level: usize,
        reach: u32,
        seen: &mut Visited,
        accept: &dyn Fn(u32) -> bool,
    ) -> Vec<Near> {
        let mut cand: BinaryHeap<Reverse<Near>> = BinaryHeap::new();
        let mut best: BinaryHeap<Near> = BinaryHeap::new();
        for &e in eps {
            if seen.first(e.n) {
                cand.push(Reverse(e));
                if accept(e.n) {
                    best.push(e);
                }
            }
        }
        while best.len() > ef {
            best.pop();
        }
        while let Some(Reverse(c)) = cand.pop() {
            if best.len() >= ef && best.peek().is_some_and(|w| c.d > w.d) {
                break;
            }
            for &nb in self.links_of(c.n, level) {
                if nb >= reach || !seen.first(nb) {
                    continue;
                }
                let d = self.dist(q, nb);
                if best.len() < ef || best.peek().is_some_and(|w| d < w.d) {
                    let x = Near { d, n: nb };
                    cand.push(Reverse(x));
                    if accept(nb) {
                        best.push(x);
                        if best.len() > ef {
                            best.pop();
                        }
                    }
                }
            }
        }
        let mut out = best.into_vec();
        out.sort_unstable();
        out
    }

    /// HNSW's neighbour heuristic: from `cands` (nearest first, distances
    /// to the new node), each one nearer the new node than to every one
    /// already chosen, up to `m`.
    fn select(&self, cands: &[Near], m: usize) -> Vec<Near> {
        let mut out: Vec<Near> = Vec::with_capacity(m);
        for c in cands {
            if out.len() >= m {
                break;
            }
            let v = self.vec(c.n);
            if out
                .iter()
                .all(|s| raw(self.p.metric, v, self.vec(s.n)) > c.d)
            {
                out.push(*c);
            }
        }
        out
    }
}

/// What one new node links to, per level (0 first).
struct Plan {
    node: u32,
    lists: Vec<Vec<Near>>,
}

/// One HNSW graph.
#[derive(Debug)]
pub struct Graph {
    p: Params,
    /// Every node's vector, back to back (unit length for cosine).
    vecs: Vec<f32>,
    keys: Vec<Arc<[u8]>>,
    levels: Vec<u8>,
    /// Per node, per level, its neighbours.
    links: Vec<Vec<Vec<u32>>>,
    dead: Vec<bool>,
    n_dead: usize,
    /// The live node of each key.
    by_key: HashMap<Arc<[u8]>, u32>,
    entry: Option<u32>,
    max_level: u8,
    rng: u64,
    /// Visited lists searches reuse.
    pool: Mutex<Vec<Visited>>,
}

/// What [`Graph::insert_batch`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Inserted {
    /// New nodes.
    pub added: usize,
    /// Keys whose vector was already the one given.
    pub same: usize,
    /// Vectors left out: another length, a value that isn't finite, or a
    /// zero vector under cosine.
    pub refused: usize,
}

impl Graph {
    /// An empty graph.
    #[must_use]
    pub fn new(p: Params) -> Self {
        Self {
            p: Params {
                m: p.m.max(2),
                ef_construction: p.ef_construction.max(p.m.max(2)),
                ..p
            },
            vecs: Vec::new(),
            keys: Vec::new(),
            levels: Vec::new(),
            links: Vec::new(),
            dead: Vec::new(),
            n_dead: 0,
            by_key: HashMap::new(),
            entry: None,
            max_level: 0,
            rng: 0x9E37_79B9_7F4A_7C15,
            pool: Mutex::new(Vec::new()),
        }
    }

    /// How it is built.
    #[must_use]
    pub fn params(&self) -> Params {
        self.p
    }

    /// Nodes, dead ones included.
    #[must_use]
    pub fn nodes(&self) -> usize {
        self.keys.len()
    }

    /// Live keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.by_key.len()
    }

    /// No live key.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    /// Dead nodes.
    #[must_use]
    pub fn dead(&self) -> usize {
        self.n_dead
    }

    /// Whether `key` has a live node.
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.by_key.contains_key(key)
    }

    /// Memory held, in bytes (vectors, links, keys and the key map).
    #[must_use]
    pub fn bytes(&self) -> usize {
        let vecs = self.vecs.capacity() * 4;
        let links: usize = self
            .links
            .iter()
            .map(|l| 24 + l.iter().map(|x| 24 + x.capacity() * 4).sum::<usize>())
            .sum();
        let keys: usize = self.keys.iter().map(|k| k.len() + 32).sum();
        // The map's slot (key pointer, length, node, control byte) per key.
        let map = self.by_key.capacity() * 33;
        vecs + links + keys + map + self.levels.capacity() + self.dead.capacity()
    }

    /// `v` as the graph stores it; `None` when it can't be indexed.
    fn prepare(&self, v: &[f32]) -> Option<Vec<f32>> {
        if v.len() != self.p.dims || v.iter().any(|x| !x.is_finite()) {
            return None;
        }
        match self.p.metric {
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

    fn random_level(&mut self) -> u8 {
        // xorshift64*
        self.rng ^= self.rng >> 12;
        self.rng ^= self.rng << 25;
        self.rng ^= self.rng >> 27;
        let r = self.rng.wrapping_mul(0x2545_F491_4F6C_DD1D);
        let u = ((r >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
        let ml = 1.0 / (self.p.m as f64).ln();
        ((-u.ln() * ml).floor() as u64).min(u64::from(MAX_LEVEL)) as u8
    }

    fn view(&self) -> View<'_> {
        View {
            p: self.p,
            vecs: &self.vecs,
            links: &self.links,
        }
    }

    fn visited(&self) -> Visited {
        self.pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_default()
    }

    fn give_back(&self, v: Visited) {
        let mut p = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
        if p.len() < 16 {
            p.push(v);
        }
    }

    /// Marks `key`'s node dead; false when it has none.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        match self.by_key.remove(key) {
            Some(n) => {
                self.dead[n as usize] = true;
                self.n_dead += 1;
                true
            }
            None => false,
        }
    }

    /// Removes every node.
    pub fn clear(&mut self) {
        *self = Self::new(self.p);
    }

    /// Adds or replaces the vectors of `items` (a key given twice: the
    /// last one), linking new nodes on up to `threads` threads.
    pub fn insert_batch<K: AsRef<[u8]>>(
        &mut self,
        items: &[(K, &[f32])],
        threads: usize,
    ) -> Inserted {
        let mut out = Inserted::default();
        let mut last: HashMap<&[u8], usize> = HashMap::with_capacity(items.len());
        for (i, (k, _)) in items.iter().enumerate() {
            last.insert(k.as_ref(), i);
        }
        let first = self.keys.len();
        for (i, (k, v)) in items.iter().enumerate() {
            let k = k.as_ref();
            if last.get(k) != Some(&i) {
                continue;
            }
            let Some(v) = self.prepare(v) else {
                // A vector that can't be indexed: the key's old one goes.
                self.remove(k);
                out.refused += 1;
                continue;
            };
            if let Some(&n) = self.by_key.get(k) {
                if self.view().vec(n) == v.as_slice() {
                    out.same += 1;
                    continue;
                }
                self.remove(k);
            }
            let node = u32::try_from(self.keys.len()).unwrap_or(u32::MAX);
            let key: Arc<[u8]> = Arc::from(k);
            let level = self.random_level();
            self.vecs.extend_from_slice(&v);
            self.keys.push(Arc::clone(&key));
            self.levels.push(level);
            self.links.push(vec![Vec::new(); usize::from(level) + 1]);
            self.dead.push(false);
            self.by_key.insert(key, node);
            out.added += 1;
        }
        let end = self.keys.len();
        let mut lo = first;
        if self.entry.is_none() && lo < end {
            self.entry = Some(u32::try_from(lo).unwrap_or(u32::MAX));
            self.max_level = self.levels[lo];
            lo += 1;
        }
        while lo < end {
            let hi = (lo + BATCH).min(end);
            self.link_batch(lo, hi, threads.max(1));
            lo = hi;
        }
        out
    }

    /// Links nodes `lo..hi` (just added, no links yet) into the graph.
    #[allow(clippy::too_many_lines)] // the parallel search, then the links
    fn link_batch(&mut self, lo: usize, hi: usize, threads: usize) {
        let Some(entry) = self.entry else {
            return;
        };
        let top = usize::from(self.max_level);
        let plans: Vec<Plan> = {
            let view = self.view();
            let levels = &self.levels;
            let dead = &self.dead;
            let reach = u32::try_from(lo).unwrap_or(u32::MAX);
            let plan_one = |x: usize, seen: &mut Visited| -> Plan {
                let xn = u32::try_from(x).unwrap_or(u32::MAX);
                let q = view.vec(xn);
                let level = usize::from(levels[x]);
                let mut ep = Near {
                    d: view.dist(q, entry),
                    n: entry,
                };
                for lc in (level + 1..=top).rev() {
                    ep = view.greedy(q, ep, lc, reach);
                }
                let mut lists = vec![Vec::new(); level + 1];
                let mut eps = vec![ep];
                let accept = |n: u32| !dead[n as usize];
                for lc in (0..=level).rev() {
                    let mut w = if lc <= top {
                        seen.start(view.vecs.len() / view.p.dims.max(1));
                        let w =
                            view.layer(q, &eps, view.p.ef_construction, lc, reach, seen, &accept);
                        if !w.is_empty() {
                            eps.clone_from(&w);
                        }
                        w
                    } else {
                        Vec::new()
                    };
                    // The batch's earlier nodes at this level.
                    for (y, &ly) in levels.iter().enumerate().take(x).skip(lo) {
                        if usize::from(ly) >= lc {
                            let yn = u32::try_from(y).unwrap_or(u32::MAX);
                            w.push(Near {
                                d: view.dist(q, yn),
                                n: yn,
                            });
                        }
                    }
                    w.sort_unstable();
                    lists[lc] = view.select(&w, view.p.m);
                }
                Plan { node: xn, lists }
            };
            let span = hi - lo;
            let per = span.div_ceil(threads);
            if threads == 1 || span < 8 {
                let mut seen = Visited::default();
                (lo..hi).map(|x| plan_one(x, &mut seen)).collect()
            } else {
                std::thread::scope(|s| {
                    let hs: Vec<_> = (0..threads)
                        .map(|t| {
                            let a = lo + t * per;
                            let b = (a + per).min(hi);
                            let plan_one = &plan_one;
                            s.spawn(move || {
                                let mut seen = Visited::default();
                                (a..b).map(|x| plan_one(x, &mut seen)).collect::<Vec<_>>()
                            })
                        })
                        .collect();
                    hs.into_iter()
                        .flat_map(|h| h.join().unwrap_or_default())
                        .collect()
                })
            }
        };
        // Each new node's own links, and the links back to it.
        let mut back: Vec<(u32, u8, Near)> = Vec::new();
        for p in &plans {
            for (lc, list) in p.lists.iter().enumerate() {
                self.links[p.node as usize][lc] = list.iter().map(|x| x.n).collect();
                for x in list {
                    back.push((
                        x.n,
                        u8::try_from(lc).unwrap_or(MAX_LEVEL),
                        Near { d: x.d, n: p.node },
                    ));
                }
            }
        }
        back.sort_unstable_by_key(|b| (b.0, b.1));
        self.add_back_links(&back, threads);
        for x in lo..hi {
            if self.levels[x] > self.max_level {
                self.max_level = self.levels[x];
                self.entry = Some(u32::try_from(x).unwrap_or(u32::MAX));
            }
        }
    }

    /// Adds `back` (sorted by target node) to the targets' link lists,
    /// pruning a list that grows past its level's limit, in parallel by
    /// ranges of target nodes.
    fn add_back_links(&mut self, back: &[(u32, u8, Near)], threads: usize) {
        if back.is_empty() {
            return;
        }
        let p = self.p;
        let vecs = &self.vecs;
        let view = View {
            p,
            vecs,
            links: &[],
        };
        let apply = |links: &mut [Vec<Vec<u32>>], base: usize, reqs: &[(u32, u8, Near)]| {
            for r in reqs {
                let t = r.0 as usize - base;
                let lc = usize::from(r.1);
                let Some(list) = links[t].get_mut(lc) else {
                    continue;
                };
                if list.contains(&r.2.n) {
                    continue;
                }
                list.push(r.2.n);
                let max = p.max_links(lc);
                if list.len() > max {
                    let tv = view.vec(r.0);
                    let mut c: Vec<Near> = list
                        .iter()
                        .map(|&n| Near {
                            d: raw(p.metric, tv, view.vec(n)),
                            n,
                        })
                        .collect();
                    c.sort_unstable();
                    let kept = view.select(&c, max);
                    *list = kept.into_iter().map(|x| x.n).collect();
                }
            }
        };
        let n = self.links.len();
        if threads == 1 || back.len() < 64 {
            apply(&mut self.links, 0, back);
            return;
        }
        let per = n.div_ceil(threads);
        std::thread::scope(|s| {
            let mut rest: &mut [Vec<Vec<u32>>] = &mut self.links;
            let mut base = 0usize;
            let mut from = 0usize;
            while !rest.is_empty() {
                let take = per.min(rest.len());
                let (mine, tail) = std::mem::take(&mut rest).split_at_mut(take);
                rest = tail;
                let end = base + take;
                let to = from + back[from..].partition_point(|r| (r.0 as usize) < end);
                let reqs = &back[from..to];
                let apply = &apply;
                let b = base;
                if !reqs.is_empty() {
                    s.spawn(move || apply(mine, b, reqs));
                }
                from = to;
                base = end;
            }
        });
    }

    /// The `k` live keys nearest `q` that `keep` takes (every live key
    /// without it), nearest first, with the graph's distance (the metric's
    /// own: `1 − cos`, or Euclidean). `ef` is at least `k`.
    #[must_use]
    pub fn search(
        &self,
        q: &[f32],
        k: usize,
        ef: usize,
        keep: Option<Keep<'_>>,
    ) -> Vec<(Arc<[u8]>, f32)> {
        let (Some(entry), Some(q)) = (self.entry, self.prepare(q)) else {
            return Vec::new();
        };
        if k == 0 || self.by_key.is_empty() {
            return Vec::new();
        }
        let view = self.view();
        let all = u32::try_from(self.keys.len()).unwrap_or(u32::MAX);
        let mut ep = Near {
            d: view.dist(&q, entry),
            n: entry,
        };
        for lc in (1..=usize::from(self.max_level)).rev() {
            ep = view.greedy(&q, ep, lc, all);
        }
        let mut seen = self.visited();
        seen.start(self.keys.len());
        let accept =
            |n: u32| !self.dead[n as usize] && keep.is_none_or(|f| f(&self.keys[n as usize]));
        let found = view.layer(&q, &[ep], ef.max(k), 0, all, &mut seen, &accept);
        self.give_back(seen);
        found
            .into_iter()
            .take(k)
            .map(|x| {
                let d = match self.p.metric {
                    Metric::Cosine => x.d,
                    Metric::Euclidean => x.d.max(0.0).sqrt(),
                };
                (Arc::clone(&self.keys[x.n as usize]), d)
            })
            .collect()
    }

    /// A copy of the graph (to save while the original goes on).
    #[must_use]
    pub fn snapshot(&self) -> Self {
        Self {
            p: self.p,
            vecs: self.vecs.clone(),
            keys: self.keys.clone(),
            levels: self.levels.clone(),
            links: self.links.clone(),
            dead: self.dead.clone(),
            n_dead: self.n_dead,
            by_key: self.by_key.clone(),
            entry: self.entry,
            max_level: self.max_level,
            rng: self.rng,
            pool: Mutex::new(Vec::new()),
        }
    }

    /// Every live key with its stored vector, in node order.
    pub fn live(&self) -> impl Iterator<Item = (&Arc<[u8]>, &[f32])> {
        let d = self.p.dims;
        self.keys
            .iter()
            .enumerate()
            .filter(|(i, _)| !self.dead[*i])
            .map(move |(i, k)| (k, &self.vecs[i * d..(i + 1) * d]))
    }

    /// The same live keys and vectors in a graph built again, without the
    /// dead nodes.
    #[must_use]
    pub fn compacted(&self, threads: usize) -> Self {
        let mut g = Self::new(self.p);
        let items: Vec<(&Arc<[u8]>, &[f32])> = self.live().collect();
        for part in items.chunks(65_536) {
            g.insert_batch(part, threads);
        }
        g
    }

    /// Writes the graph and `meta` to `path` (through a temporary file,
    /// renamed, so a kill leaves the old file or the new one).
    ///
    /// # Errors
    /// The file couldn't be written.
    #[allow(clippy::too_many_lines)] // one field after another
    pub fn save(&self, path: &Path, meta: &[u8]) -> io::Result<()> {
        let tmp = path.with_extension("tmp");
        {
            // Sealed under an encrypted engine's data directory (SE2073).
            let f = sprig_common::seal::files_for(&tmp).create(&tmp)?;
            let mut w = Sum::new(BufWriter::with_capacity(
                1 << 20,
                sprig_common::seal::SeqWriter::new(f),
            ));
            w.write_all(MAGIC)?;
            w.write_all(&VERSION.to_le_bytes())?;
            w.write_all(&u32::try_from(self.p.dims).unwrap_or(u32::MAX).to_le_bytes())?;
            w.write_all(&[match self.p.metric {
                Metric::Euclidean => 0,
                Metric::Cosine => 1,
            }])?;
            w.write_all(&u32::try_from(self.p.m).unwrap_or(u32::MAX).to_le_bytes())?;
            w.write_all(
                &u32::try_from(self.p.ef_construction)
                    .unwrap_or(u32::MAX)
                    .to_le_bytes(),
            )?;
            w.write_all(&(self.keys.len() as u64).to_le_bytes())?;
            w.write_all(&self.entry.map_or(u64::MAX, u64::from).to_le_bytes())?;
            w.write_all(&[self.max_level])?;
            w.write_all(&self.rng.to_le_bytes())?;
            let d = self.p.dims;
            // One node per write: key, level, dead mark, vector, links.
            let mut buf: Vec<u8> = Vec::with_capacity(64 + d * 4 + 4 * self.p.m * 4);
            for (i, key) in self.keys.iter().enumerate() {
                buf.clear();
                buf.extend_from_slice(&u32::try_from(key.len()).unwrap_or(u32::MAX).to_le_bytes());
                buf.extend_from_slice(key);
                buf.push(self.levels[i]);
                buf.push(u8::from(self.dead[i]));
                for x in &self.vecs[i * d..(i + 1) * d] {
                    buf.extend_from_slice(&x.to_le_bytes());
                }
                for l in &self.links[i] {
                    buf.extend_from_slice(
                        &u32::try_from(l.len()).unwrap_or(u32::MAX).to_le_bytes(),
                    );
                    for n in l {
                        buf.extend_from_slice(&n.to_le_bytes());
                    }
                }
                w.write_all(&buf)?;
            }
            w.write_all(&u32::try_from(meta.len()).unwrap_or(u32::MAX).to_le_bytes())?;
            w.write_all(meta)?;
            let sum = w.total();
            let mut inner = w.inner;
            inner.write_all(&sum.to_le_bytes())?;
            inner.write_all(END)?;
            let f = inner.into_inner().map_err(io::IntoInnerError::into_error)?;
            f.get().sync_all()?;
        }
        std::fs::rename(&tmp, path)?;
        if let Some(dir) = path.parent()
            && let Ok(d) = std::fs::File::open(dir)
        {
            let _ = d.sync_all();
        }
        Ok(())
    }

    /// Reads a graph [`Graph::save`] wrote, with its `meta`.
    ///
    /// # Errors
    /// The file is missing, short, damaged or of another version.
    #[allow(clippy::too_many_lines)] // one field after another
    pub fn load(path: &Path) -> io::Result<(Self, Vec<u8>)> {
        let f = sprig_common::seal::files_for(path).open(path)?;
        let file_len = f.len()?;
        let mut r = Sum::new(BufReader::with_capacity(
            1 << 20,
            sprig_common::seal::SeqReader::new(f),
        ));
        let bad = |what: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("vector graph file: {what}"),
            )
        };
        let mut magic = [0u8; 8];
        r.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err(bad("not a graph file"));
        }
        if r.u32()? != VERSION {
            return Err(bad("another version"));
        }
        let dims = r.u32()? as usize;
        let metric = match r.u8()? {
            0 => Metric::Euclidean,
            1 => Metric::Cosine,
            _ => return Err(bad("unknown metric")),
        };
        let m = r.u32()? as usize;
        let efc = r.u32()? as usize;
        let n = usize::try_from(r.u64()?).map_err(|_| bad("too many nodes"))?;
        let entry = r.u64()?;
        let max_level = r.u8()?;
        let rng = r.u64()?;
        if !(1..=65_536).contains(&dims) || !(2..=1024).contains(&m) || u32::try_from(n).is_err() {
            return Err(bad("impossible header"));
        }
        // Every node takes at least its vector and a little more: a count
        // the file can't hold is damage (never an allocation to try).
        if (n as u64).saturating_mul(dims as u64 * 4 + 10) > file_len {
            return Err(bad("more nodes than the file can hold"));
        }
        let mut g = Self::new(Params {
            dims,
            metric,
            m,
            ef_construction: efc,
        });
        g.rng = rng;
        g.max_level = max_level;
        g.entry = (entry != u64::MAX)
            .then(|| u32::try_from(entry).ok())
            .flatten();
        g.vecs.reserve(n * dims);
        let mut buf = vec![0u8; dims * 4];
        for i in 0..n {
            let kl = r.u32()? as usize;
            if kl > 1 << 20 {
                return Err(bad("key too long"));
            }
            let mut key = vec![0u8; kl];
            r.read_exact(&mut key)?;
            let level = r.u8()?;
            let dead = r.u8()? != 0;
            if level > MAX_LEVEL {
                return Err(bad("level too high"));
            }
            r.read_exact(&mut buf)?;
            g.vecs.extend(
                buf.chunks_exact(4)
                    .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]])),
            );
            let mut links = Vec::with_capacity(usize::from(level) + 1);
            for _ in 0..=level {
                let c = r.u32()? as usize;
                if c > 4 * m + 8 {
                    return Err(bad("too many links"));
                }
                let mut l = Vec::with_capacity(c);
                for _ in 0..c {
                    let x = r.u32()?;
                    if x as usize >= n {
                        return Err(bad("a link to no node"));
                    }
                    l.push(x);
                }
                links.push(l);
            }
            let key: Arc<[u8]> = Arc::from(key);
            if dead {
                g.n_dead += 1;
            } else {
                g.by_key
                    .insert(Arc::clone(&key), u32::try_from(i).unwrap_or(u32::MAX));
            }
            g.keys.push(key);
            g.levels.push(level);
            g.links.push(links);
            g.dead.push(dead);
        }
        let ml = r.u32()? as usize;
        if ml > 1 << 24 {
            return Err(bad("trailer too long"));
        }
        let mut meta = vec![0u8; ml];
        r.read_exact(&mut meta)?;
        let sum = r.total();
        let mut tail = [0u8; 16];
        r.inner.read_exact(&mut tail)?;
        if tail[..8] != sum.to_le_bytes() || &tail[8..] != END {
            return Err(bad("checksum mismatch (damaged or cut short)"));
        }
        if g.entry.is_some_and(|e| e as usize >= n) || (g.entry.is_none() && n > 0) {
            return Err(bad("no entry node"));
        }
        Ok((g, meta))
    }
}

/// A reader or writer that keeps a checksum of the bytes through it: a
/// multiply-xor hash over 8-byte words (the bytes of a word that isn't
/// complete yet wait in `carry`).
struct Sum<T> {
    inner: T,
    acc: u64,
    carry: [u8; 8],
    held: usize,
}

const SUM_K: u64 = 0x9E37_79B9_7F4A_7C15;

impl<T> Sum<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            acc: 0xcbf2_9ce4_8422_2325,
            carry: [0; 8],
            held: 0,
        }
    }

    fn word(h: u64, w: u64) -> u64 {
        (h ^ w).wrapping_mul(SUM_K).rotate_left(29)
    }

    fn add(&mut self, mut b: &[u8]) {
        if self.held > 0 {
            let take = (8 - self.held).min(b.len());
            self.carry[self.held..self.held + take].copy_from_slice(&b[..take]);
            self.held += take;
            b = &b[take..];
            if self.held < 8 {
                return;
            }
            self.acc = Self::word(self.acc, u64::from_le_bytes(self.carry));
            self.held = 0;
        }
        let mut h = self.acc;
        let words = b.chunks_exact(8);
        let rest = words.remainder();
        for c in words {
            h = Self::word(
                h,
                u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]),
            );
        }
        self.acc = h;
        self.carry[..rest.len()].copy_from_slice(rest);
        self.held = rest.len();
    }

    /// The sum of every byte so far (a last partial word counted with its
    /// length).
    fn total(&self) -> u64 {
        let mut c = [0u8; 8];
        c[..self.held].copy_from_slice(&self.carry[..self.held]);
        Self::word(
            Self::word(self.acc, u64::from_le_bytes(c)),
            self.held as u64,
        )
    }
}

impl<T: Write> Write for Sum<T> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(b)?;
        self.add(&b[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<T: Read> Read for Sum<T> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(b)?;
        self.add(&b[..n]);
        Ok(n)
    }
}

impl<T: Read> Sum<T> {
    fn u8(&mut self) -> io::Result<u8> {
        let mut b = [0u8; 1];
        self.read_exact(&mut b)?;
        Ok(b[0])
    }

    fn u32(&mut self) -> io::Result<u32> {
        let mut b = [0u8; 4];
        self.read_exact(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }

    fn u64(&mut self) -> io::Result<u64> {
        let mut b = [0u8; 8];
        self.read_exact(&mut b)?;
        Ok(u64::from_le_bytes(b))
    }
}

#[cfg(test)]
mod tests;
