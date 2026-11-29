//! A Vamana graph (the graph of the `DiskANN` paper, Subramanya et al., 2019):
//! one flat level of links, at most `R` per node, built so that a greedy
//! walk from one entry node (the medoid) reaches any query's neighbours in
//! few hops. Few hops is what a graph read from disk needs: each hop is a
//! page read.
//!
//! ```text
//! insert x:  V := nodes a greedy walk for x from the medoid expanded (list size L)
//!            links(x) := prune(x, V ∪ links(x))
//!            for y in links(x): links(y) += x; past 1.3·R: links(y) := prune(y, links(y))
//! prune(p, C): nearest first; keep c unless a kept s has α·d(s, c) ≤ d(p, c)
//!              (α > 1 keeps some longer links, so walks take long strides)
//! ```
//!
//! - **Batches in parallel**: nodes are inserted in a random order, in
//!   batches whose walks run in parallel against the graph as it was; the
//!   links back are then added in parallel by ranges of target nodes. The
//!   first batches are small (the graph is small), later ones up to 2,048.
//! - **Past the build memory** ([`build_partitioned`]): the vectors are cut
//!   into overlapping parts by k-means (each vector goes to its two nearest
//!   centres), each part's graph is built in memory alone, and the parts'
//!   links are merged per node (a node in two parts gets the union, pruned
//!   again). Only one part's vectors are held at a time.
//!
//! Distances are squared Euclidean on the vectors as given (a cosine index
//! gives unit vectors).

use std::sync::atomic::{AtomicUsize, Ordering as AtOrd};

use crate::quant::{self, l2sq};

/// Lists grow to this multiple of `R` before they are pruned back to `R`.
const SLACK: f32 = 1.3;
/// The largest insert batch.
const MAX_BATCH: usize = 2_048;

/// Where a build reads its vectors from.
pub trait VecSource: Sync {
    /// Values per vector.
    fn dims(&self) -> usize;
    /// Vectors.
    fn len(&self) -> usize;
    /// No vector.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Vector `i` into `out`.
    fn get(&self, i: usize, out: &mut [f32]);
    /// Vectors `lo..hi` in order (the default reads them one by one).
    fn scan(&self, lo: usize, hi: usize, f: &mut dyn FnMut(usize, &[f32])) {
        let mut v = vec![0.0f32; self.dims()];
        for i in lo..hi {
            self.get(i, &mut v);
            f(i, &v);
        }
    }
}

/// Vectors held in memory back to back.
#[derive(Debug, Clone, Copy)]
pub struct Flat<'a> {
    /// Values per vector.
    pub dims: usize,
    /// The vectors.
    pub data: &'a [f32],
}

impl VecSource for Flat<'_> {
    fn dims(&self) -> usize {
        self.dims
    }

    fn len(&self) -> usize {
        self.data.len() / self.dims.max(1)
    }

    fn get(&self, i: usize, out: &mut [f32]) {
        out.copy_from_slice(&self.data[i * self.dims..(i + 1) * self.dims]);
    }

    fn scan(&self, lo: usize, hi: usize, f: &mut dyn FnMut(usize, &[f32])) {
        for i in lo..hi {
            f(i, &self.data[i * self.dims..(i + 1) * self.dims]);
        }
    }
}

/// How a graph is built.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Params {
    /// Links per node, at most.
    pub r: usize,
    /// The list a build walk keeps.
    pub l: usize,
    /// The prune's stretch (1.2 is the paper's).
    pub alpha: f32,
    /// Passes over the nodes (the second refines with the first's graph).
    pub passes: usize,
    /// Threads.
    pub threads: usize,
}

impl Default for Params {
    fn default() -> Self {
        Self {
            r: 64,
            l: 100,
            alpha: 1.2,
            passes: 2,
            threads: 4,
        }
    }
}

/// Every node's links: `cap` slots per node, `deg` of them used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Links {
    cap: usize,
    deg: Vec<u16>,
    nbrs: Vec<u32>,
}

impl Links {
    /// `n` nodes with no links, room for `cap` each.
    #[must_use]
    pub fn new(n: usize, cap: usize) -> Self {
        Self {
            cap,
            deg: vec![0; n],
            nbrs: vec![0; n * cap],
        }
    }

    /// Nodes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.deg.len()
    }

    /// No node.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.deg.is_empty()
    }

    /// Slots per node.
    #[must_use]
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// The links of node `i`.
    #[must_use]
    pub fn of(&self, i: u32) -> &[u32] {
        let i = i as usize;
        &self.nbrs[i * self.cap..i * self.cap + usize::from(self.deg[i])]
    }

    /// Sets node `i`'s links (at most `cap`).
    pub fn set(&mut self, i: u32, l: &[u32]) {
        let i = i as usize;
        let n = l.len().min(self.cap);
        self.nbrs[i * self.cap..i * self.cap + n].copy_from_slice(&l[..n]);
        self.deg[i] = n as u16;
    }

    /// Memory held, bytes.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.deg.len() * 2 + self.nbrs.len() * 4
    }

    /// Mean links per node.
    #[must_use]
    pub fn mean_degree(&self) -> f64 {
        self.deg.iter().map(|d| f64::from(*d)).sum::<f64>() / self.deg.len().max(1) as f64
    }

    /// The same links with room for only `cap` each (lists longer are cut).
    #[must_use]
    pub fn with_cap(&self, cap: usize) -> Self {
        let mut o = Self::new(self.len(), cap);
        for i in 0..self.len() {
            let i = i as u32;
            o.set(i, self.of(i));
        }
        o
    }
}

/// A node at a distance; ties by number.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Near {
    /// Squared distance.
    pub d: f32,
    /// Node.
    pub n: u32,
}

#[allow(clippy::trivially_copy_pass_by_ref)] // a `sort_by` comparator
fn cmp_near(a: &Near, b: &Near) -> std::cmp::Ordering {
    a.d.total_cmp(&b.d).then(a.n.cmp(&b.n))
}

/// Per-search visited marks, reset by a new generation.
#[derive(Debug, Default)]
pub struct Visited {
    tags: Vec<u16>,
    cur: u16,
}

impl Visited {
    /// Ready for a search over `n` nodes.
    pub fn start(&mut self, n: usize) {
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
    pub fn first(&mut self, n: u32) -> bool {
        let t = &mut self.tags[n as usize];
        if *t == self.cur {
            false
        } else {
            *t = self.cur;
            true
        }
    }
}

/// A sorted candidate list of at most `cap`, each with an expanded mark.
#[derive(Debug)]
pub struct Beam {
    cap: usize,
    items: Vec<(Near, bool)>,
}

impl Beam {
    /// An empty list of at most `cap`.
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            items: Vec::with_capacity(cap.max(1) + 1),
        }
    }

    /// Adds `x` if it is among the best `cap`.
    pub fn push(&mut self, x: Near) {
        if self.items.len() >= self.cap
            && self
                .items
                .last()
                .is_some_and(|(w, _)| cmp_near(&x, w) != std::cmp::Ordering::Less)
        {
            return;
        }
        let at = self
            .items
            .partition_point(|(y, _)| cmp_near(y, &x) == std::cmp::Ordering::Less);
        self.items.insert(at, (x, false));
        self.items.truncate(self.cap);
    }

    /// Whether `d` could enter the list.
    #[must_use]
    pub fn admits(&self, d: f32) -> bool {
        self.items.len() < self.cap || self.items.last().is_some_and(|(w, _)| d < w.d)
    }

    /// The nearest node not yet expanded, marked expanded.
    pub fn pop_nearest(&mut self) -> Option<Near> {
        let x = self.items.iter_mut().find(|(_, e)| !*e)?;
        x.1 = true;
        Some(x.0)
    }

    /// Up to `w` of the nearest nodes not yet expanded, marked expanded.
    pub fn next_w(&mut self, w: usize, out: &mut Vec<Near>) {
        out.clear();
        for (x, e) in &mut self.items {
            if out.len() >= w {
                break;
            }
            if !*e {
                *e = true;
                out.push(*x);
            }
        }
    }

    /// The list, nearest first.
    pub fn items(&self) -> impl Iterator<Item = Near> + '_ {
        self.items.iter().map(|x| x.0)
    }
}

/// The vectors a build compares (flat, in node order).
struct Space<'a> {
    dims: usize,
    data: &'a [f32],
}

impl Space<'_> {
    fn v(&self, i: u32) -> &[f32] {
        let i = i as usize;
        &self.data[i * self.dims..(i + 1) * self.dims]
    }

    fn d(&self, a: u32, b: u32) -> f32 {
        l2sq(self.v(a), self.v(b))
    }

    /// The nodes a greedy walk for `q` from `start` expanded, nearest
    /// first, with its final list of `l`.
    fn walk(
        &self,
        links: &Links,
        q: &[f32],
        start: u32,
        l: usize,
        seen: &mut Visited,
    ) -> Vec<Near> {
        seen.start(links.len());
        let mut beam = Beam::new(l);
        seen.first(start);
        beam.push(Near {
            d: l2sq(q, self.v(start)),
            n: start,
        });
        let mut expanded = Vec::with_capacity(l * 2);
        while let Some(c) = beam.pop_nearest() {
            expanded.push(c);
            for &nb in links.of(c.n) {
                if seen.first(nb) {
                    let d = l2sq(q, self.v(nb));
                    if beam.admits(d) {
                        beam.push(Near { d, n: nb });
                    }
                }
            }
        }
        expanded.sort_unstable_by(cmp_near);
        expanded
    }
}

/// The prune of `p`'s candidates `c` (distances to `p`): nearest first, a
/// candidate stays unless a kept one is nearer it than `p` is, by `alpha`
/// (on squared distances, `alpha²`). At most `r`.
fn prune(
    p: u32,
    c: &mut Vec<Near>,
    alpha: f32,
    r: usize,
    pair: &dyn Fn(u32, u32) -> f32,
    out: &mut Vec<u32>,
) {
    c.sort_unstable_by(cmp_near);
    c.dedup_by_key(|x| x.n);
    out.clear();
    let a2 = alpha * alpha;
    let mut kept: Vec<Near> = Vec::with_capacity(r);
    for x in c.iter() {
        if kept.len() >= r {
            break;
        }
        if x.n == p {
            continue;
        }
        if kept.iter().all(|s| a2 * pair(s.n, x.n) > x.d) {
            kept.push(*x);
        }
    }
    out.extend(kept.iter().map(|x| x.n));
}

/// The node nearest the mean of the vectors (two parallel reads of the
/// source).
#[must_use]
pub fn medoid(src: &dyn VecSource, threads: usize) -> u32 {
    let (n, d) = (src.len(), src.dims());
    if n == 0 {
        return 0;
    }
    let threads = threads.max(1);
    let per = n.div_ceil(threads);
    let sums: Vec<Vec<f64>> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                s.spawn(move || {
                    let mut m = vec![0.0f64; d];
                    let (lo, hi) = (t * per, ((t + 1) * per).min(n));
                    if lo < hi {
                        src.scan(lo, hi, &mut |_, v| {
                            for (m, x) in m.iter_mut().zip(v) {
                                *m += f64::from(*x);
                            }
                        });
                    }
                    m
                })
            })
            .collect();
        hs.into_iter().filter_map(|h| h.join().ok()).collect()
    });
    let mut mean = vec![0.0f64; d];
    for s in sums {
        for (m, x) in mean.iter_mut().zip(s) {
            *m += x;
        }
    }
    let mean: Vec<f32> = mean.iter().map(|m| (m / n as f64) as f32).collect();
    let mean = &mean;
    let best: Vec<(f32, u32)> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                s.spawn(move || {
                    let mut b = (f32::INFINITY, 0u32);
                    let (lo, hi) = (t * per, ((t + 1) * per).min(n));
                    if lo < hi {
                        src.scan(lo, hi, &mut |i, v| {
                            let dd = l2sq(mean, v);
                            if dd < b.0 {
                                b = (dd, i as u32);
                            }
                        });
                    }
                    b
                })
            })
            .collect();
        hs.into_iter().filter_map(|h| h.join().ok()).collect()
    });
    best.into_iter()
        .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))
        .map_or(0, |x| x.1)
}

/// A random order of `0..n` (xorshift Fisher-Yates), `first` at the front.
fn order(n: usize, seed: u64, first: u32) -> Vec<u32> {
    let mut o: Vec<u32> = (0..n as u32).collect();
    let mut s = seed | 1;
    for i in (1..n).rev() {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        let j = (s % (i as u64 + 1)) as usize;
        o.swap(i, j);
    }
    if let Some(at) = o.iter().position(|x| *x == first) {
        o.swap(0, at);
    }
    o
}

/// Runs `f` over `0..n` split into `threads` contiguous ranges, each with
/// its own scratch, collecting the results in order.
fn par_map<T: Send>(
    n: usize,
    threads: usize,
    f: &(dyn Fn(usize, &mut Visited) -> T + Sync),
) -> Vec<T> {
    let threads = threads.max(1);
    if threads == 1 || n < 16 {
        let mut seen = Visited::default();
        return (0..n).map(|i| f(i, &mut seen)).collect();
    }
    let per = n.div_ceil(threads);
    std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                s.spawn(move || {
                    let mut seen = Visited::default();
                    let (a, b) = (t * per, ((t + 1) * per).min(n));
                    (a..b).map(|i| f(i, &mut seen)).collect::<Vec<T>>()
                })
            })
            .collect();
        hs.into_iter()
            .flat_map(|h| h.join().unwrap_or_default())
            .collect()
    })
}

/// Builds the graph of `n` vectors held in memory (`data`, `dims` each),
/// from entry node `start`. Returns links with at most `p.r` per node.
#[must_use]
pub fn build(
    dims: usize,
    data: &[f32],
    start: u32,
    p: &Params,
    progress: Option<&AtomicUsize>,
) -> Links {
    let n = data.len() / dims.max(1);
    let cap = ((p.r as f32 * SLACK).ceil() as usize).max(p.r);
    let mut links = Links::new(n, cap);
    if n <= 1 {
        return links.with_cap(p.r);
    }
    let sp = Space { dims, data };
    let pair = |a: u32, b: u32| sp.d(a, b);
    let passes = p.passes.max(1);
    for pass in 0..passes {
        // The paper's schedule: earlier passes prune with α = 1 (the
        // nearest links), the last with α (some long ones too).
        let pp = Params {
            alpha: if pass + 1 < passes { 1.0 } else { p.alpha },
            ..*p
        };
        let p = &pp;
        let ord = order(n, 0xA5A5_0000 + pass as u64, start);
        let mut at = usize::from(pass == 0);
        while at < n {
            let size = if pass == 0 {
                (at / 16).clamp(32, MAX_BATCH)
            } else {
                MAX_BATCH
            };
            let batch = &ord[at..(at + size).min(n)];
            // Each node's new list, against the graph as it was.
            let plans: Vec<(u32, Vec<u32>)> = {
                let links = &links;
                par_map(batch.len(), p.threads, &|i, seen| {
                    let x = batch[i];
                    let mut c = sp.walk(links, sp.v(x), start, p.l, seen);
                    for &y in links.of(x) {
                        c.push(Near {
                            d: sp.d(x, y),
                            n: y,
                        });
                    }
                    let mut out = Vec::with_capacity(p.r);
                    prune(x, &mut c, p.alpha, p.r, &pair, &mut out);
                    (x, out)
                })
            };
            let mut back: Vec<(u32, u32)> = Vec::new();
            for (x, out) in &plans {
                links.set(*x, out);
                back.extend(out.iter().map(|y| (*y, *x)));
            }
            back.sort_unstable();
            back.dedup();
            add_back(&mut links, &back, &sp, p);
            at += batch.len();
            if let Some(c) = progress {
                c.fetch_add(batch.len(), AtOrd::Relaxed);
            }
        }
    }
    // Every list back to at most R.
    let over: Vec<u32> = (0..n as u32).filter(|i| links.of(*i).len() > p.r).collect();
    let fixed = {
        let links = &links;
        par_map(over.len(), p.threads, &|i, _| {
            let x = over[i];
            let mut c: Vec<Near> = links
                .of(x)
                .iter()
                .map(|&y| Near {
                    d: sp.d(x, y),
                    n: y,
                })
                .collect();
            let mut out = Vec::new();
            prune(x, &mut c, p.alpha, p.r, &pair, &mut out);
            (x, out)
        })
    };
    for (x, out) in fixed {
        links.set(x, &out);
    }
    links.with_cap(p.r)
}

/// Adds links back (`(target, source)`, sorted by target) in parallel by
/// ranges of targets; a list past its slack is pruned back to `R`.
fn add_back(links: &mut Links, back: &[(u32, u32)], sp: &Space<'_>, p: &Params) {
    if back.is_empty() {
        return;
    }
    let cap = links.cap;
    let n = links.len();
    let threads = p.threads.max(1);
    let per = n.div_ceil(threads);
    let pair = |a: u32, b: u32| sp.d(a, b);
    let work = |deg: &mut [u16], nbrs: &mut [u32], base: usize, reqs: &[(u32, u32)]| {
        let mut i = 0;
        let mut c: Vec<Near> = Vec::new();
        let mut out: Vec<u32> = Vec::new();
        while i < reqs.len() {
            let y = reqs[i].0;
            let mut j = i;
            while j < reqs.len() && reqs[j].0 == y {
                j += 1;
            }
            let t = y as usize - base;
            let list = &mut nbrs[t * cap..(t + 1) * cap];
            let mut dg = usize::from(deg[t]);
            let mut overflow = false;
            for r in &reqs[i..j] {
                if list[..dg].contains(&r.1) {
                    continue;
                }
                if dg < cap {
                    list[dg] = r.1;
                    dg += 1;
                } else {
                    overflow = true;
                }
            }
            if overflow || (dg > p.r && dg >= cap) {
                c.clear();
                c.extend(list[..dg].iter().map(|&z| Near {
                    d: sp.d(y, z),
                    n: z,
                }));
                if overflow {
                    for r in &reqs[i..j] {
                        c.push(Near {
                            d: sp.d(y, r.1),
                            n: r.1,
                        });
                    }
                }
                prune(y, &mut c, p.alpha, p.r, &pair, &mut out);
                list[..out.len()].copy_from_slice(&out);
                dg = out.len();
            }
            deg[t] = dg as u16;
            i = j;
        }
    };
    if threads == 1 || back.len() < 256 {
        work(&mut links.deg, &mut links.nbrs, 0, back);
        return;
    }
    std::thread::scope(|s| {
        let mut deg: &mut [u16] = &mut links.deg;
        let mut nbrs: &mut [u32] = &mut links.nbrs;
        let (mut base, mut from) = (0usize, 0usize);
        while !deg.is_empty() {
            let take = per.min(deg.len());
            let (d0, d1) = std::mem::take(&mut deg).split_at_mut(take);
            let (n0, n1) = std::mem::take(&mut nbrs).split_at_mut(take * cap);
            deg = d1;
            nbrs = n1;
            let end = base + take;
            let to = from + back[from..].partition_point(|r| (r.0 as usize) < end);
            let reqs = &back[from..to];
            let work = &work;
            let b = base;
            if !reqs.is_empty() {
                s.spawn(move || work(d0, n0, b, reqs));
            }
            from = to;
            base = end;
        }
    });
}

/// What [`build_partitioned`] did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PartStats {
    /// Parts the vectors were cut into (1: built whole).
    pub parts: usize,
    /// The largest part, vectors.
    pub largest: usize,
}

/// Builds the graph of every vector of `src` holding at most about
/// `budget` bytes of vectors and links at a time: the vectors are cut into
/// parts by k-means (each in its two nearest parts), each part's graph is
/// built alone and the parts' links merged per node. `pair` is the
/// distance used when two parts' links of one node are pruned together
/// (an estimate from codes held in memory is enough). Returns the links
/// and the entry node (the medoid).
#[must_use]
#[allow(clippy::too_many_lines)] // one phase after another
pub fn build_partitioned(
    src: &dyn VecSource,
    p: &Params,
    budget: usize,
    pair: &(dyn Fn(u32, u32) -> f32 + Sync),
    progress: Option<&AtomicUsize>,
) -> (Links, u32, PartStats) {
    let (n, d) = (src.len(), src.dims());
    let per_vec = 4 * d + 4 * ((p.r as f32 * SLACK).ceil() as usize) + 8;
    let parts = (n.saturating_mul(per_vec) * 2)
        .div_ceil(budget.max(1))
        .max(1);
    let start = medoid(src, p.threads);
    if parts == 1 || n < 4 * 1024 {
        let mut data = vec![0.0f32; n * d];
        par_ranges(n, p.threads, &mut data, d, src);
        let links = build(d, &data, start, p, progress);
        return (
            links,
            start,
            PartStats {
                parts: 1,
                largest: n,
            },
        );
    }
    let parts = parts.max(2);
    // Centres from a sample.
    let take = (parts * 400).clamp(10_000, 200_000).min(n);
    let mut sample = vec![0.0f32; take * d];
    for (j, out) in sample.chunks_exact_mut(d).enumerate() {
        src.get(j * n / take, out);
    }
    let cent = quant::kmeans(&sample, d, parts, 10, p.threads, 0x00C0_FFEE);
    drop(sample);
    // Each vector's two nearest centres.
    let mut assign = vec![(0u32, 0u32); n];
    {
        let threads = p.threads.max(1);
        let per = n.div_ceil(threads);
        std::thread::scope(|s| {
            for (t, chunk) in assign.chunks_mut(per).enumerate() {
                let cent = &cent;
                s.spawn(move || {
                    let lo = t * per;
                    src.scan(lo, lo + chunk.len(), &mut |i, v| {
                        let (a, b) = quant::nearest2(cent, d, v);
                        chunk[i - lo] = (a as u32, b as u32);
                    });
                });
            }
        });
    }
    let mut links = Links::new(n, p.r);
    let mut stats = PartStats { parts, largest: 0 };
    let done = AtomicUsize::new(0);
    for part in 0..parts as u32 {
        let members: Vec<u32> = (0..n as u32)
            .filter(|i| {
                let (a, b) = assign[*i as usize];
                a == part || b == part
            })
            .collect();
        if members.is_empty() {
            continue;
        }
        stats.largest = stats.largest.max(members.len());
        let mut data = vec![0.0f32; members.len() * d];
        {
            // Gather in parallel, each thread a range of the members.
            let per = members.len().div_ceil(p.threads.max(1)).max(1);
            let members = &members;
            std::thread::scope(|s| {
                for (t, ch) in data.chunks_mut(per * d).enumerate() {
                    s.spawn(move || {
                        for (j, out) in ch.chunks_exact_mut(d).enumerate() {
                            src.get(members[t * per + j] as usize, out);
                        }
                    });
                }
            });
        }
        let local_start = {
            let mut mean = vec![0.0f64; d];
            for v in data.chunks_exact(d) {
                for (m, x) in mean.iter_mut().zip(v) {
                    *m += f64::from(*x);
                }
            }
            let mean: Vec<f32> = mean
                .iter()
                .map(|m| (m / members.len() as f64) as f32)
                .collect();
            data.chunks_exact(d)
                .enumerate()
                .min_by(|a, b| l2sq(&mean, a.1).total_cmp(&l2sq(&mean, b.1)))
                .map_or(0, |x| x.0 as u32)
        };
        let local = build(d, &data, local_start, p, None);
        drop(data);
        // Merge into the global links.
        let updates: Vec<(u32, Vec<u32>)> = {
            let links = &links;
            let members = &members;
            let local = &local;
            par_map(members.len(), p.threads, &|i, _| {
                let x = members[i];
                let mine: Vec<u32> = local
                    .of(i as u32)
                    .iter()
                    .map(|&j| members[j as usize])
                    .collect();
                let old = links.of(x);
                if old.is_empty() {
                    return (x, mine);
                }
                let mut c: Vec<Near> = old
                    .iter()
                    .chain(mine.iter())
                    .map(|&y| Near {
                        d: pair(x, y),
                        n: y,
                    })
                    .collect();
                let mut out = Vec::new();
                prune(x, &mut c, p.alpha, p.r, pair, &mut out);
                (x, out)
            })
        };
        for (x, l) in updates {
            links.set(x, &l);
        }
        done.fetch_add(members.len(), AtOrd::Relaxed);
        if let Some(c) = progress {
            c.store(done.load(AtOrd::Relaxed) / 2, AtOrd::Relaxed);
        }
    }
    (links, start, stats)
}

/// Reads every vector of `src` into `out` on `threads` threads.
fn par_ranges(n: usize, threads: usize, out: &mut [f32], d: usize, src: &dyn VecSource) {
    let threads = threads.max(1);
    let per = n.div_ceil(threads).max(1);
    std::thread::scope(|s| {
        for (t, chunk) in out.chunks_mut(per * d).enumerate() {
            s.spawn(move || {
                let lo = t * per;
                let hi = lo + chunk.len() / d.max(1);
                src.scan(lo, hi, &mut |i, v| {
                    chunk[(i - lo) * d..(i - lo + 1) * d].copy_from_slice(v);
                });
            });
        }
    });
}

/// The `k` nearest of a greedy walk for `q` over `links` (vectors in
/// memory), with a list of `l`: the in-memory search, for tests and for
/// checking a graph before it is written.
#[must_use]
pub fn search_flat(
    links: &Links,
    dims: usize,
    data: &[f32],
    start: u32,
    q: &[f32],
    k: usize,
    l: usize,
) -> Vec<Near> {
    let sp = Space { dims, data };
    let mut seen = Visited::default();
    let mut ex = sp.walk(links, q, start, l.max(k), &mut seen);
    ex.truncate(k);
    ex
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Clustered vectors of a low intrinsic dimension (as embeddings have):
    /// 40 centres, each point its centre plus a mix of 4 directions plus a
    /// little noise.
    pub(crate) fn data(n: usize, d: usize, seed: u64) -> Vec<f32> {
        let mut w = 0x9E37_79B9u64;
        let mut world = move || {
            w ^= w << 13;
            w ^= w >> 7;
            w ^= w << 17;
            ((w >> 11) as f64 / (1u64 << 53) as f64) as f32 - 0.5
        };
        let cents: Vec<Vec<f32>> = (0..40)
            .map(|_| (0..d).map(|_| world() * 4.0).collect())
            .collect();
        let axes: Vec<Vec<f32>> = (0..4)
            .map(|_| (0..d).map(|_| world() * 2.0).collect())
            .collect();
        let mut s = seed | 1;
        let mut next = || {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            ((s >> 11) as f64 / (1u64 << 53) as f64) as f32 - 0.5
        };
        let mut out = Vec::with_capacity(n * d);
        for _ in 0..n {
            let c = (next() + 0.5) * 39.99;
            let z: Vec<f32> = (0..4).map(|_| next() * 2.0).collect();
            let noise: Vec<f32> = (0..d).map(|_| next() * 0.1).collect();
            for j in 0..d {
                let mut x = cents[c as usize][j] + noise[j];
                for (a, zz) in axes.iter().zip(&z) {
                    x += a[j] * zz;
                }
                out.push(x);
            }
        }
        out
    }

    fn recall(links: &Links, d: usize, xs: &[f32], start: u32, qs: &[f32]) -> f64 {
        let n = xs.len() / d;
        let mut hit = 0usize;
        let nq = qs.len() / d;
        for q in qs.chunks_exact(d) {
            let mut all: Vec<(f32, u32)> = (0..n as u32)
                .map(|i| (l2sq(q, &xs[i as usize * d..(i as usize + 1) * d]), i))
                .collect();
            all.sort_by(|a, b| a.0.total_cmp(&b.0));
            let truth: Vec<u32> = all.iter().take(10).map(|x| x.1).collect();
            let got = search_flat(links, d, xs, start, q, 10, 64);
            hit += got.iter().filter(|x| truth.contains(&x.n)).count();
        }
        hit as f64 / (nq * 10) as f64
    }

    #[test]
    fn graph_finds_neighbours_and_keeps_degree_bound() {
        let (n, d) = (6_000, 24);
        let xs = data(n, d, 5);
        let qs = data(100, d, 77);
        let src = Flat { dims: d, data: &xs };
        let start = medoid(&src, 4);
        let p = Params {
            r: 24,
            l: 64,
            alpha: 1.2,
            passes: 2,
            threads: 4,
        };
        let links = build(d, &xs, start, &p, None);
        assert!((0..n as u32).all(|i| links.of(i).len() <= 24 && !links.of(i).contains(&i)));
        assert!(links.mean_degree() > 4.0);
        let r = recall(&links, d, &xs, start, &qs);
        assert!(r >= 0.95, "recall {r}");
        // The same threads count gives the same graph (batches are planned
        // against the same state).
        let again = build(d, &xs, start, &p, None);
        assert_eq!(again, links);
    }

    #[test]
    fn partitioned_build_is_close_to_the_whole_build() {
        let (n, d) = (8_000, 16);
        let xs = data(n, d, 11);
        let qs = data(100, d, 99);
        let src = Flat { dims: d, data: &xs };
        let p = Params {
            r: 20,
            l: 64,
            alpha: 1.2,
            passes: 2,
            threads: 4,
        };
        let pair = |a: u32, b: u32| {
            l2sq(
                &xs[a as usize * d..(a as usize + 1) * d],
                &xs[b as usize * d..(b as usize + 1) * d],
            )
        };
        // A budget for about a quarter of the vectors: 8 parts.
        let budget = n * (4 * d + 4 * 26 + 8) / 4;
        let (links, start, st) = build_partitioned(&src, &p, budget, &pair, None);
        assert!(st.parts >= 4, "{st:?}");
        assert!(st.largest < n, "{st:?}");
        assert!((0..n as u32).all(|i| !links.of(i).is_empty() && links.of(i).len() <= 20));
        let r = recall(&links, d, &xs, start, &qs);
        assert!(r >= 0.93, "recall {r}");
    }
}
