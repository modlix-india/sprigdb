//! Quantisers: short codes of vectors that a graph walk compares instead
//! of the full `f32` values, so a large index's navigation fits in memory
//! while the full vectors stay on disk for the exact re-rank.
//!
//! ```text
//! int8    1 byte a value: per dimension, code = round((x − lo) / step), 0..=255;
//!         x̂ = lo + step · code, so |x − x̂| ≤ step / 2 inside [lo, hi]
//! binary  1 bit a value: the sign of x − mean, plus two f32 per vector
//!         (|x − mean|² and the mean of |x_i − mean_i|) to scale the estimate
//! pq      m bytes: the vector cut into m sub-vectors, each the number of its
//!         nearest of 256 centroids (k-means over a sample of the data)
//! ```
//!
//! Every distance here is the squared Euclidean distance (cosine indexes
//! keep unit vectors, whose squared distance is `2 − 2·cos`, the same
//! order). A query is turned into a [`QueryTable`] once; each code then
//! costs a few operations per byte: int8 a multiply-add per value, binary
//! and PQ one table lookup per byte.
//!
//! The methods are the published ones (scalar quantisation; sign
//! quantisation with a scaled inner-product estimate; product quantisation
//! with asymmetric distance tables, Jégou, Douze and Schmid 2011).

use std::io;

/// Which code a quantiser makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CodeKind {
    /// One byte a value.
    Int8,
    /// One bit a value (and 8 bytes of scale).
    Binary,
    /// Product quantisation, one byte a sub-vector.
    Pq,
}

impl CodeKind {
    /// `int8`, `binary` or `pq`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Int8 => "int8",
            Self::Binary => "binary",
            Self::Pq => "pq",
        }
    }

    /// The kind a name gives.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "int8" | "i8" => Some(Self::Int8),
            "binary" | "b1" => Some(Self::Binary),
            "pq" => Some(Self::Pq),
            _ => None,
        }
    }

    const fn tag(self) -> u8 {
        match self {
            Self::Int8 => 1,
            Self::Binary => 2,
            Self::Pq => 3,
        }
    }

    const fn of_tag(t: u8) -> Option<Self> {
        match t {
            1 => Some(Self::Int8),
            2 => Some(Self::Binary),
            3 => Some(Self::Pq),
            _ => None,
        }
    }
}

/// `|a − b|²`, eight lanes at a time.
#[must_use]
pub fn l2sq(a: &[f32], b: &[f32]) -> f32 {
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

/// The scalar (int8) quantiser: an offset and a step per dimension.
#[derive(Debug, Clone, PartialEq)]
pub struct Int8 {
    lo: Vec<f32>,
    step: Vec<f32>,
}

impl Int8 {
    /// Trained on `sample` (vectors of `dims` values back to back): each
    /// dimension's range is its 0.05th to 99.95th percentile, so a few
    /// outliers don't waste the 256 levels (values outside are clipped).
    #[must_use]
    pub fn train(dims: usize, sample: &[f32]) -> Self {
        let n = sample.len() / dims.max(1);
        let mut lo = vec![0.0f32; dims];
        let mut step = vec![1.0f32; dims];
        let mut col: Vec<f32> = Vec::with_capacity(n);
        for d in 0..dims {
            col.clear();
            col.extend((0..n).map(|i| sample[i * dims + d]));
            col.sort_unstable_by(f32::total_cmp);
            let (a, b) = if col.is_empty() {
                (0.0, 0.0)
            } else {
                let cut = n / 2000;
                (col[cut], col[n - 1 - cut])
            };
            lo[d] = a;
            step[d] = if b > a { (b - a) / 255.0 } else { 1e-9 };
        }
        Self { lo, step }
    }

    /// Values per vector.
    #[must_use]
    pub fn dims(&self) -> usize {
        self.lo.len()
    }

    /// The largest error of a value inside the trained range of dimension `d`.
    #[must_use]
    pub fn bound(&self, d: usize) -> f32 {
        self.step[d] / 2.0
    }

    /// The code of `v`.
    pub fn encode(&self, v: &[f32], out: &mut [u8]) {
        for (((o, x), lo), st) in out.iter_mut().zip(v).zip(&self.lo).zip(&self.step) {
            *o = ((x - lo) / st).round().clamp(0.0, 255.0) as u8;
        }
    }

    /// The values a code stands for.
    pub fn decode(&self, c: &[u8], out: &mut [f32]) {
        for (((o, c), lo), st) in out.iter_mut().zip(c).zip(&self.lo).zip(&self.step) {
            *o = lo + st * f32::from(*c);
        }
    }
}

/// The binary quantiser: the sign of each value against the data's mean.
#[derive(Debug, Clone, PartialEq)]
pub struct Binary {
    mean: Vec<f32>,
}

impl Binary {
    /// The mean of `sample`.
    #[must_use]
    pub fn train(dims: usize, sample: &[f32]) -> Self {
        let n = sample.len() / dims.max(1);
        let mut mean = vec![0.0f64; dims];
        for i in 0..n {
            for (m, x) in mean.iter_mut().zip(&sample[i * dims..(i + 1) * dims]) {
                *m += f64::from(*x);
            }
        }
        Self {
            mean: mean.iter().map(|m| (m / n.max(1) as f64) as f32).collect(),
        }
    }

    fn bits(&self) -> usize {
        self.mean.len().div_ceil(8)
    }

    /// Sign bits, then `|x − mean|²` and the mean of `|x_i − mean_i|`.
    pub fn encode(&self, v: &[f32], out: &mut [u8]) {
        let nb = self.bits();
        out[..nb].fill(0);
        let (mut sq, mut abs) = (0.0f64, 0.0f64);
        for (i, (x, m)) in v.iter().zip(&self.mean).enumerate() {
            let c = x - m;
            if c > 0.0 {
                out[i / 8] |= 1 << (i % 8);
            }
            sq += f64::from(c) * f64::from(c);
            abs += f64::from(c.abs());
        }
        out[nb..nb + 4].copy_from_slice(&(sq as f32).to_le_bytes());
        out[nb + 4..nb + 8]
            .copy_from_slice(&((abs / self.mean.len().max(1) as f64) as f32).to_le_bytes());
    }

    /// The vector a code stands for: mean ± the vector's mean magnitude.
    pub fn decode(&self, c: &[u8], out: &mut [f32]) {
        let nb = self.bits();
        let a = f32::from_le_bytes([c[nb + 4], c[nb + 5], c[nb + 6], c[nb + 7]]);
        for (i, (o, m)) in out.iter_mut().zip(&self.mean).enumerate() {
            *o = if c[i / 8] >> (i % 8) & 1 == 1 {
                m + a
            } else {
                m - a
            };
        }
    }
}

/// The product quantiser: `m` sub-vectors, 256 centroids each.
#[derive(Debug, Clone, PartialEq)]
pub struct Pq {
    dims: usize,
    /// Where each sub-vector starts (m + 1 entries, the last = dims).
    cuts: Vec<usize>,
    /// Per sub-vector, 256 centroids of its width, back to back.
    books: Vec<Vec<f32>>,
}

/// Deterministic numbers for training.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// `k` centroids of the `n` points of width `w` in `pts`, by Lloyd's
/// k-means from a random start, `iters` rounds, on `threads` threads.
/// Fewer points than `k`: the points themselves (repeated).
#[must_use]
pub fn kmeans(
    pts: &[f32],
    w: usize,
    k: usize,
    iters: usize,
    threads: usize,
    seed: u64,
) -> Vec<f32> {
    let n = pts.len() / w.max(1);
    let mut r = Rng(seed | 1);
    let mut cent: Vec<f32> = Vec::with_capacity(k * w);
    if n == 0 {
        return vec![0.0; k * w];
    }
    for _ in 0..k {
        let i = (r.next() % n as u64) as usize;
        cent.extend_from_slice(&pts[i * w..(i + 1) * w]);
    }
    if n <= k {
        return cent;
    }
    let threads = threads.max(1);
    let per = n.div_ceil(threads);
    for _ in 0..iters {
        // Each thread: sums and counts of its points' nearest centroids.
        let parts: Vec<(Vec<f64>, Vec<u64>)> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..threads)
                .map(|t| {
                    let cent = &cent;
                    s.spawn(move || {
                        let mut sum = vec![0.0f64; k * w];
                        let mut count = vec![0u64; k];
                        let (a, b) = (t * per, ((t + 1) * per).min(n));
                        for i in a..b {
                            let p = &pts[i * w..(i + 1) * w];
                            let c = nearest(cent, w, p);
                            count[c] += 1;
                            for (s, x) in sum[c * w..(c + 1) * w].iter_mut().zip(p) {
                                *s += f64::from(*x);
                            }
                        }
                        (sum, count)
                    })
                })
                .collect();
            hs.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        let mut sum = vec![0.0f64; k * w];
        let mut count = vec![0u64; k];
        for (s, c) in parts {
            for (a, b) in sum.iter_mut().zip(s) {
                *a += b;
            }
            for (a, b) in count.iter_mut().zip(c) {
                *a += b;
            }
        }
        for c in 0..k {
            if count[c] == 0 {
                // An empty cluster takes a random point.
                let i = (r.next() % n as u64) as usize;
                cent[c * w..(c + 1) * w].copy_from_slice(&pts[i * w..(i + 1) * w]);
            } else {
                for (x, s) in cent[c * w..(c + 1) * w]
                    .iter_mut()
                    .zip(&sum[c * w..(c + 1) * w])
                {
                    *x = (s / count[c] as f64) as f32;
                }
            }
        }
    }
    cent
}

/// The centroid of `cent` (width `w`) nearest `p`.
#[must_use]
pub fn nearest(cent: &[f32], w: usize, p: &[f32]) -> usize {
    let mut best = (f32::INFINITY, 0usize);
    for (c, x) in cent.chunks_exact(w).enumerate() {
        let d = l2sq(p, x);
        if d < best.0 {
            best = (d, c);
        }
    }
    best.1
}

/// The two centroids nearest `p` (the same twice when there is one).
#[must_use]
pub fn nearest2(cent: &[f32], w: usize, p: &[f32]) -> (usize, usize) {
    let (mut a, mut b) = ((f32::INFINITY, 0usize), (f32::INFINITY, 0usize));
    for (c, x) in cent.chunks_exact(w).enumerate() {
        let d = l2sq(p, x);
        if d < a.0 {
            b = a;
            a = (d, c);
        } else if d < b.0 {
            b = (d, c);
        }
    }
    if b.0.is_infinite() {
        (a.1, a.1)
    } else {
        (a.1, b.1)
    }
}

impl Pq {
    /// Trained on `sample` with `m` sub-vectors (at most `dims`).
    #[must_use]
    pub fn train(dims: usize, m: usize, sample: &[f32], threads: usize) -> Self {
        let m = m.clamp(1, dims.max(1));
        let cuts: Vec<usize> = (0..=m).map(|j| j * dims / m).collect();
        let n = sample.len() / dims.max(1);
        let books = (0..m)
            .map(|j| {
                let (a, b) = (cuts[j], cuts[j + 1]);
                let w = b - a;
                let mut sub = Vec::with_capacity(n * w);
                for i in 0..n {
                    sub.extend_from_slice(&sample[i * dims + a..i * dims + b]);
                }
                kmeans(&sub, w, 256, 12, threads, 0x5eed ^ j as u64)
            })
            .collect();
        Self { dims, cuts, books }
    }

    /// Sub-vectors.
    #[must_use]
    pub fn m(&self) -> usize {
        self.books.len()
    }

    /// The code of `v`.
    pub fn encode(&self, v: &[f32], out: &mut [u8]) {
        for (j, o) in out.iter_mut().enumerate().take(self.m()) {
            let (a, b) = (self.cuts[j], self.cuts[j + 1]);
            *o = nearest(&self.books[j], b - a, &v[a..b]) as u8;
        }
    }

    /// The centroids a code stands for.
    pub fn decode(&self, c: &[u8], out: &mut [f32]) {
        for (j, c) in c.iter().enumerate().take(self.m()) {
            let (a, b) = (self.cuts[j], self.cuts[j + 1]);
            let w = b - a;
            let x = usize::from(*c);
            out[a..b].copy_from_slice(&self.books[j][x * w..(x + 1) * w]);
        }
    }
}

/// One quantiser of any kind.
#[derive(Debug, Clone, PartialEq)]
pub enum Quantizer {
    /// Scalar.
    Int8(Int8),
    /// Sign bits.
    Binary(Binary),
    /// Product.
    Pq(Pq),
}

/// A query prepared for one quantiser: [`QueryTable::dist`] estimates the
/// squared distance from the query to the vector behind a code.
#[derive(Debug, Clone)]
pub struct QueryTable(Table);

#[derive(Debug, Clone)]
enum Table {
    /// `q − lo` and the steps.
    Int8 { a: Vec<f32>, step: Vec<f32> },
    /// Per byte of sign bits, 256 partial sums of `q − mean`; and `|q − mean|²`.
    Binary { tab: Vec<f32>, nb: usize, qsq: f32 },
    /// Per sub-vector, the squared distance to each of its 256 centroids.
    Pq { tab: Vec<f32> },
}

impl QueryTable {
    /// The estimated squared distance to the vector behind `code`.
    #[must_use]
    pub fn dist(&self, code: &[u8]) -> f32 {
        match &self.0 {
            Table::Int8 { a, step } => {
                let mut acc = [0.0f32; 8];
                let (ca, cs, cc) = (
                    a.chunks_exact(8),
                    step.chunks_exact(8),
                    code.chunks_exact(8),
                );
                let (ra, rs, rc) = (ca.remainder(), cs.remainder(), cc.remainder());
                for ((x, s), c) in ca.zip(cs).zip(cc) {
                    for (((acc, x), s), c) in acc.iter_mut().zip(x).zip(s).zip(c) {
                        let d = x - s * f32::from(*c);
                        *acc += d * d;
                    }
                }
                let mut t: f32 = acc.iter().sum();
                for ((x, s), c) in ra.iter().zip(rs).zip(rc) {
                    let d = x - s * f32::from(*c);
                    t += d * d;
                }
                t
            }
            Table::Binary { tab, nb, qsq } => {
                // q·sign(x) over the set bits, from the byte tables: the sum
                // over all bits is 2·(set part) − (sum of all), folded in tab.
                let mut dot = 0.0f32;
                for (j, b) in code[..*nb].iter().enumerate() {
                    dot += tab[j * 256 + usize::from(*b)];
                }
                let xsq = f32::from_le_bytes([code[*nb], code[nb + 1], code[nb + 2], code[nb + 3]]);
                let a =
                    f32::from_le_bytes([code[nb + 4], code[nb + 5], code[nb + 6], code[nb + 7]]);
                qsq + xsq - 2.0 * a * dot
            }
            Table::Pq { tab } => {
                let mut t = 0.0f32;
                for (j, c) in code.iter().enumerate() {
                    t += tab[j * 256 + usize::from(*c)];
                }
                t
            }
        }
    }
}

impl Quantizer {
    /// A quantiser of `kind` trained on `sample` (vectors of `dims` values);
    /// PQ with `pq_m` sub-vectors.
    #[must_use]
    pub fn train(kind: CodeKind, dims: usize, sample: &[f32], pq_m: usize, threads: usize) -> Self {
        match kind {
            CodeKind::Int8 => Self::Int8(Int8::train(dims, sample)),
            CodeKind::Binary => Self::Binary(Binary::train(dims, sample)),
            CodeKind::Pq => Self::Pq(Pq::train(dims, pq_m, sample, threads)),
        }
    }

    /// Its kind.
    #[must_use]
    pub fn kind(&self) -> CodeKind {
        match self {
            Self::Int8(_) => CodeKind::Int8,
            Self::Binary(_) => CodeKind::Binary,
            Self::Pq(_) => CodeKind::Pq,
        }
    }

    /// Values per vector.
    #[must_use]
    pub fn dims(&self) -> usize {
        match self {
            Self::Int8(q) => q.dims(),
            Self::Binary(q) => q.mean.len(),
            Self::Pq(q) => q.dims,
        }
    }

    /// Bytes of one code.
    #[must_use]
    pub fn code_bytes(&self) -> usize {
        match self {
            Self::Int8(q) => q.dims(),
            Self::Binary(q) => q.bits() + 8,
            Self::Pq(q) => q.m(),
        }
    }

    /// The code of `v` into `out` (`code_bytes` long).
    pub fn encode(&self, v: &[f32], out: &mut [u8]) {
        match self {
            Self::Int8(q) => q.encode(v, out),
            Self::Binary(q) => q.encode(v, out),
            Self::Pq(q) => q.encode(v, out),
        }
    }

    /// The vector a code stands for (binary: a rough one).
    pub fn decode(&self, c: &[u8], out: &mut [f32]) {
        match self {
            Self::Int8(q) => q.decode(c, out),
            Self::Binary(q) => q.decode(c, out),
            Self::Pq(q) => q.decode(c, out),
        }
    }

    /// `q` prepared for [`QueryTable::dist`].
    #[must_use]
    pub fn query(&self, q: &[f32]) -> QueryTable {
        match self {
            Self::Int8(s) => QueryTable(Table::Int8 {
                a: q.iter().zip(&s.lo).map(|(x, l)| x - l).collect(),
                step: s.step.clone(),
            }),
            Self::Binary(s) => {
                let nb = s.bits();
                let c: Vec<f32> = q.iter().zip(&s.mean).map(|(x, m)| x - m).collect();
                let qsq = c.iter().map(|x| x * x).sum();
                // tab[j][byte] = Σ over the byte's 8 values of ±c_i (+ for a set bit).
                let mut tab = vec![0.0f32; nb * 256];
                for j in 0..nb {
                    let vals: Vec<f32> = (0..8)
                        .map(|b| c.get(j * 8 + b).copied().unwrap_or(0.0))
                        .collect();
                    let all: f32 = vals.iter().sum();
                    for byte in 0..256usize {
                        let mut set = 0.0f32;
                        for (b, v) in vals.iter().enumerate() {
                            if byte >> b & 1 == 1 {
                                set += v;
                            }
                        }
                        tab[j * 256 + byte] = 2.0 * set - all;
                    }
                }
                QueryTable(Table::Binary { tab, nb, qsq })
            }
            Self::Pq(p) => {
                let mut tab = vec![0.0f32; p.m() * 256];
                for j in 0..p.m() {
                    let (a, b) = (p.cuts[j], p.cuts[j + 1]);
                    let w = b - a;
                    for (x, c) in p.books[j].chunks_exact(w).enumerate() {
                        tab[j * 256 + x] = l2sq(&q[a..b], c);
                    }
                }
                QueryTable(Table::Pq { tab })
            }
        }
    }

    /// The quantiser as bytes (for an index file).
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut o = vec![self.kind().tag()];
        let put = |o: &mut Vec<u8>, v: &[f32]| {
            o.extend_from_slice(&(v.len() as u64).to_le_bytes());
            for x in v {
                o.extend_from_slice(&x.to_le_bytes());
            }
        };
        match self {
            Self::Int8(q) => {
                put(&mut o, &q.lo);
                put(&mut o, &q.step);
            }
            Self::Binary(q) => put(&mut o, &q.mean),
            Self::Pq(q) => {
                o.extend_from_slice(&(q.dims as u64).to_le_bytes());
                o.extend_from_slice(&(q.cuts.len() as u64).to_le_bytes());
                for c in &q.cuts {
                    o.extend_from_slice(&(*c as u64).to_le_bytes());
                }
                for b in &q.books {
                    put(&mut o, b);
                }
            }
        }
        o
    }

    /// A quantiser [`Quantizer::to_bytes`] wrote.
    ///
    /// # Errors
    /// The bytes are short or don't describe a quantiser.
    pub fn from_bytes(b: &[u8]) -> io::Result<Self> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "vector quantiser: damaged");
        let mut r = Reader { b, at: 0 };
        let kind = CodeKind::of_tag(r.u8().ok_or_else(bad)?).ok_or_else(bad)?;
        let q = match kind {
            CodeKind::Int8 => {
                let lo = r.floats().ok_or_else(bad)?;
                let step = r.floats().ok_or_else(bad)?;
                if lo.len() != step.len() || lo.is_empty() {
                    return Err(bad());
                }
                Self::Int8(Int8 { lo, step })
            }
            CodeKind::Binary => {
                let mean = r.floats().ok_or_else(bad)?;
                if mean.is_empty() {
                    return Err(bad());
                }
                Self::Binary(Binary { mean })
            }
            CodeKind::Pq => {
                let dims = usize::try_from(r.u64().ok_or_else(bad)?).map_err(|_| bad())?;
                let nc = usize::try_from(r.u64().ok_or_else(bad)?).map_err(|_| bad())?;
                if nc < 2 || nc > dims + 1 || dims > 65_536 {
                    return Err(bad());
                }
                let mut cuts = Vec::with_capacity(nc);
                for _ in 0..nc {
                    cuts.push(usize::try_from(r.u64().ok_or_else(bad)?).map_err(|_| bad())?);
                }
                if cuts[0] != 0 || cuts[nc - 1] != dims || cuts.windows(2).any(|w| w[1] <= w[0]) {
                    return Err(bad());
                }
                let mut books = Vec::with_capacity(nc - 1);
                for j in 0..nc - 1 {
                    let b = r.floats().ok_or_else(bad)?;
                    if b.len() != 256 * (cuts[j + 1] - cuts[j]) {
                        return Err(bad());
                    }
                    books.push(b);
                }
                Self::Pq(Pq { dims, cuts, books })
            }
        };
        if r.at != b.len() {
            return Err(bad());
        }
        Ok(q)
    }
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        let s = self.b.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(s)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    fn u64(&mut self) -> Option<u64> {
        self.take(8)
            .map(|b| u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
    }

    fn floats(&mut self) -> Option<Vec<f32>> {
        let n = usize::try_from(self.u64()?).ok()?;
        if n > 1 << 26 {
            return None;
        }
        let b = self.take(n.checked_mul(4)?)?;
        Some(
            b.chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rng_data(n: usize, dims: usize, seed: u64) -> Vec<f32> {
        let mut r = Rng(seed | 1);
        (0..n * dims)
            .map(|i| {
                let u = (r.next() >> 11) as f32 / (1u64 << 53) as f32;
                // Two scales of dimension, so per-dimension ranges matter.
                (u - 0.5) * if i % 2 == 0 { 2.0 } else { 0.2 }
            })
            .collect()
    }

    #[test]
    fn int8_error_is_within_half_a_step() {
        let (n, d) = (5_000, 24);
        let data = rng_data(n, d, 3);
        let q = Int8::train(d, &data);
        let mut c = vec![0u8; d];
        let mut back = vec![0f32; d];
        let mut clipped = 0usize;
        for v in data.chunks_exact(d) {
            q.encode(v, &mut c);
            q.decode(&c, &mut back);
            for (i, (x, y)) in v.iter().zip(&back).enumerate() {
                let hi = q.lo[i] + 255.0 * q.step[i];
                if *x < q.lo[i] || *x > hi {
                    clipped += 1;
                    continue;
                }
                assert!(
                    (x - y).abs() <= q.bound(i) * 1.0001 + 1e-7,
                    "dim {i}: {x} -> {y}"
                );
            }
        }
        // The trimmed range clips about 0.1% of the values.
        assert!(clipped <= n * d / 500, "{clipped} clipped");
        // The estimated distance is close to the real one.
        let qv = &data[..d];
        let t = Quantizer::Int8(q.clone()).query(qv);
        for v in data.chunks_exact(d).skip(1).take(200) {
            q.encode(v, &mut c);
            let (est, real) = (t.dist(&c), l2sq(qv, v));
            assert!((est - real).abs() <= 0.02 * real + 1e-3, "{est} vs {real}");
        }
    }

    #[test]
    fn binary_and_pq_rank_neighbours_well() {
        let (n, d) = (4_000, 32);
        let data = rng_data(n, d, 9);
        let qv: Vec<f32> = data[..d].to_vec();
        let exact: Vec<usize> = {
            let mut all: Vec<(f32, usize)> = (0..n)
                .map(|i| (l2sq(&qv, &data[i * d..(i + 1) * d]), i))
                .collect();
            all.sort_by(|a, b| a.0.total_cmp(&b.0));
            all.iter().take(10).map(|x| x.1).collect()
        };
        for kind in [CodeKind::Binary, CodeKind::Pq, CodeKind::Int8] {
            let q = Quantizer::train(kind, d, &data, 8, 2);
            let back = Quantizer::from_bytes(&q.to_bytes()).unwrap();
            assert_eq!(back, q);
            let t = q.query(&qv);
            let mut c = vec![0u8; q.code_bytes()];
            let mut est: Vec<(f32, usize)> = (0..n)
                .map(|i| {
                    q.encode(&data[i * d..(i + 1) * d], &mut c);
                    (t.dist(&c), i)
                })
                .collect();
            est.sort_by(|a, b| a.0.total_cmp(&b.0));
            // The true 10 nearest are inside the estimate's first 20% (binary)
            // or 5% (pq, int8): what a re-rank of the candidates needs.
            let window = if kind == CodeKind::Binary {
                n / 5
            } else {
                n / 20
            };
            let top: Vec<usize> = est.iter().take(window).map(|x| x.1).collect();
            let found = exact.iter().filter(|i| top.contains(i)).count();
            assert!(
                found >= 9,
                "{}: {found}/10 in the first {window}",
                kind.name()
            );
        }
    }

    #[test]
    fn damaged_quantiser_bytes_are_refused() {
        let data = rng_data(300, 8, 1);
        let q = Quantizer::train(CodeKind::Pq, 8, &data, 4, 1);
        let b = q.to_bytes();
        assert!(Quantizer::from_bytes(&b[..b.len() - 1]).is_err());
        let mut x = b.clone();
        x.push(0);
        assert!(Quantizer::from_bytes(&x).is_err());
        let mut y = b;
        y[0] = 9;
        assert!(Quantizer::from_bytes(&y).is_err());
        assert!(Quantizer::from_bytes(&[]).is_err());
    }
}
