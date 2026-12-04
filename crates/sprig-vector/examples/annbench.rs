//! `annbench`: recall, latency, memory and page reads of SprigDB's vector
//! indexes at 1M-10M vectors: the in-memory HNSW graph (`f32`), the disk
//! index resident (links and int8 or binary codes in memory) and paged
//! (codes in memory, everything else read through the page cache).
//!
//! ```text
//! annbench gt      --data synth:7 --n 1000000 --dims 384 --queries 1000 --out gt.bin
//! annbench hnsw    --data synth:7 --n 1000000 --dims 384 --gt gt.bin
//! annbench build   --data synth:7 --n 1000000 --dims 384 --out ix.vg [--budget-mb 4096]
//! annbench search  --data synth:7 --n ... --gt gt.bin --index ix.vg --codes int8 --mode resident
//! annbench filter  --data sift:DIR --index ix.vg --codes pq --sel 0.01,0.1,0.5
//! annbench pressure --data ... --gt ... --index ix.vg --codes int8 --hog-mb 6000
//! ```
//!
//! Data: `synth:<seed>` (clustered, embedding-like vectors made on the fly,
//! deterministic, so 10M vectors need no file) or `sift:<dir>` (the TEXMEX
//! SIFT-1M files `sift_base.fvecs`, `sift_query.fvecs`,
//! `sift_groundtruth.ivecs`, read as untrusted input). Results are printed
//! as one JSON object per line.

#![allow(
    clippy::many_single_char_names,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::too_many_lines
)]

use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sprig_vector::Metric;
use sprig_vector::disk::{self, BuildOpts, DiskIndex, Items, OpenOpts, SearchOpts, SearchStats};
use sprig_vector::hnsw;
use sprig_vector::memgov::{self, Governor};
use sprig_vector::quant::CodeKind;
use sprig_vector::vamana::{self, VecSource};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

fn fail<T>(m: impl Into<String>) -> Res<T> {
    Err(m.into().into())
}

/// The splitmix64 mixer.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        mix(self.0)
    }
    fn unit(&mut self) -> f64 {
        ((self.next() >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }
    fn gauss(&mut self) -> f32 {
        let (a, b) = (self.unit(), self.unit());
        ((-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()) as f32
    }
}

const LATENT: usize = 64;
const LOCAL: usize = 8;
const TOPICS: usize = 4096;

/// Embedding-like vectors: a fixed world of 4,096 topics in a 64-value
/// latent space (each with 8 directions of its own), mapped to `dims`
/// values by one random matrix, plus noise, unit length. Topic sizes are
/// skewed (a few large, many small). Vector `i` depends only on the seed
/// and `i`, so 1M vectors are the first tenth of 10M; queries come from
/// the same world with other numbers.
struct Synth {
    dims: usize,
    n: usize,
    seed: u64,
    map: Vec<f32>,
    centres: Vec<f32>,
    local: Vec<f32>,
    /// How hard: the spread within a topic and the noise grow with it.
    hard: f32,
}

impl Synth {
    fn new(seed: u64, n: usize, dims: usize, hard: f32) -> Self {
        let mut w = Rng(seed ^ 0x5157_4e54);
        let s = 1.0 / (LATENT as f32).sqrt();
        let map = (0..dims * LATENT).map(|_| w.gauss() * s).collect();
        // Topic centres closer together as `hard` grows (topics overlap).
        let cs = 1.0 / (1.0 + hard);
        let centres = (0..TOPICS * LATENT).map(|_| w.gauss() * cs).collect();
        let ls = 0.7 / (LOCAL as f32).sqrt();
        let local = (0..TOPICS * LATENT * LOCAL)
            .map(|_| w.gauss() * ls)
            .collect();
        Self {
            dims,
            n,
            seed,
            map,
            centres,
            local,
            hard,
        }
    }

    fn make(&self, id: u64, out: &mut [f32]) {
        let mut r = Rng(mix(self.seed ^ id.wrapping_mul(0xA24B_AED4_963E_E407)));
        let u = r.unit();
        let t = ((u * u) * TOPICS as f64) as usize % TOPICS;
        let mut lat = [0.0f32; LATENT];
        let w: [f32; LOCAL] = std::array::from_fn(|_| r.gauss());
        let c = &self.centres[t * LATENT..(t + 1) * LATENT];
        let lb = &self.local[t * LATENT * LOCAL..(t + 1) * LATENT * LOCAL];
        for (j, l) in lat.iter_mut().enumerate() {
            let mut x = c[j] + 0.25 * self.hard.max(1.0) * r.gauss();
            for (k, wk) in w.iter().enumerate() {
                x += lb[j * LOCAL + k] * wk;
            }
            *l = x;
        }
        let mut norm = 0.0f64;
        for (d, o) in out.iter_mut().enumerate() {
            let row = &self.map[d * LATENT..(d + 1) * LATENT];
            let mut x = 0.0f32;
            for (a, b) in row.iter().zip(&lat) {
                x += a * b;
            }
            x += 0.08 * self.hard.max(1.0) * r.gauss();
            *o = x;
            norm += f64::from(x) * f64::from(x);
        }
        let inv = (1.0 / norm.sqrt()) as f32;
        for o in out.iter_mut() {
            *o *= inv;
        }
    }

    fn query(&self, j: usize, out: &mut [f32]) {
        self.make((1u64 << 40) + j as u64, out);
    }
}

/// The data a run uses.
enum Data {
    Synth(Synth),
    Sift {
        base: Vec<f32>,
        queries: Vec<f32>,
        gt: Vec<Vec<u32>>,
        dims: usize,
    },
}

/// Reads an `.fvecs` / `.ivecs` file (each vector: a little-endian i32
/// count, then that many 4-byte values), every vector `dims` long. The
/// file is untrusted: sizes are checked before anything is allocated.
fn read_vecs(path: &Path, want_dims: Option<usize>, max_n: usize) -> Res<(usize, Vec<[u8; 4]>)> {
    let len = std::fs::metadata(path)?.len();
    let mut f = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut h = [0u8; 4];
    f.read_exact(&mut h)?;
    let d = i32::from_le_bytes(h);
    if !(1..=4096).contains(&d) || want_dims.is_some_and(|w| w != d as usize) {
        return fail(format!("{}: dimension {d}", path.display()));
    }
    let d = d as usize;
    let rec = 4 + 4 * d as u64;
    if len % rec != 0 || len / rec > max_n as u64 {
        return fail(format!(
            "{}: {len} bytes is not a whole number of {d}-value vectors (or too many)",
            path.display()
        ));
    }
    let n = (len / rec) as usize;
    let mut out: Vec<[u8; 4]> = Vec::with_capacity(n * d);
    let mut buf = vec![0u8; 4 * d];
    for i in 0..n {
        if i > 0 {
            f.read_exact(&mut h)?;
            if i32::from_le_bytes(h) as usize != d {
                return fail(format!(
                    "{}: vector {i} has another dimension",
                    path.display()
                ));
            }
        }
        f.read_exact(&mut buf)?;
        out.extend(buf.chunks_exact(4).map(|c| [c[0], c[1], c[2], c[3]]));
    }
    Ok((d, out))
}

impl Data {
    fn parse(spec: &str, n: usize, dims: usize) -> Res<Self> {
        if let Some(rest) = spec.strip_prefix("synth:") {
            // synth:<seed>[:<hardness>] (0: the first, easy set)
            let mut it = rest.split(':');
            let seed = it.next().unwrap_or("7").parse()?;
            let hard = it.next().map_or(Ok(0.0), str::parse)?;
            return Ok(Self::Synth(Synth::new(seed, n, dims, hard)));
        }
        if let Some(dir) = spec.strip_prefix("sift:") {
            let dir = PathBuf::from(dir);
            let (d, b) = read_vecs(&dir.join("sift_base.fvecs"), Some(128), 1_000_000)?;
            let (_, q) = read_vecs(&dir.join("sift_query.fvecs"), Some(d), 10_000)?;
            let (k, g) = read_vecs(&dir.join("sift_groundtruth.ivecs"), Some(100), 10_000)?;
            let f = |v: Vec<[u8; 4]>| -> Vec<f32> {
                v.into_iter()
                    .map(f32::from_le_bytes)
                    .map(|x| if x.is_finite() { x } else { 0.0 })
                    .collect()
            };
            let base = f(b);
            let nb = base.len() / d;
            let gt: Vec<Vec<u32>> = g
                .chunks_exact(k)
                .map(|c| {
                    c.iter()
                        .map(|x| u32::from_le_bytes(*x))
                        .map(|x| x.min(nb as u32 - 1))
                        .collect()
                })
                .collect();
            return Ok(Self::Sift {
                base,
                queries: f(q),
                gt,
                dims: d,
            });
        }
        fail(format!("unknown data {spec}"))
    }

    fn metric(&self) -> Metric {
        match self {
            Self::Synth(_) => Metric::Cosine,
            Self::Sift { .. } => Metric::Euclidean,
        }
    }

    fn queries(&self, nq: usize) -> Vec<Vec<f32>> {
        match self {
            Self::Synth(s) => (0..nq)
                .map(|j| {
                    let mut v = vec![0.0f32; s.dims];
                    s.query(j, &mut v);
                    v
                })
                .collect(),
            Self::Sift { queries, dims, .. } => queries
                .chunks_exact(*dims)
                .take(nq)
                .map(<[f32]>::to_vec)
                .collect(),
        }
    }
}

impl VecSource for Data {
    fn dims(&self) -> usize {
        match self {
            Self::Synth(s) => s.dims,
            Self::Sift { dims, .. } => *dims,
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Synth(s) => s.n,
            Self::Sift { base, dims, .. } => base.len() / dims,
        }
    }
    fn get(&self, i: usize, out: &mut [f32]) {
        match self {
            Self::Synth(s) => s.make(i as u64, out),
            Self::Sift { base, dims, .. } => out.copy_from_slice(&base[i * dims..(i + 1) * dims]),
        }
    }
}

impl Items for Data {
    fn key(&self, i: usize) -> Vec<u8> {
        (i as u64).to_be_bytes().to_vec()
    }
    fn max_key(&self) -> usize {
        8
    }
}

fn id_of(k: &[u8]) -> u32 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&k[..8]);
    u64::from_be_bytes(b) as u32
}

/// Ground truth: per query, the ids of the `k` nearest, nearest first.
fn ground_truth(
    data: &Data,
    qs: &[Vec<f32>],
    k: usize,
    threads: usize,
    keep: Option<&(dyn Fn(u32) -> bool + Sync)>,
) -> Vec<Vec<u32>> {
    let (n, d) = (data.len(), data.dims());
    let metric = data.metric();
    let block = 8_192;
    let mut heaps: Vec<Vec<(f32, u32)>> = vec![Vec::new(); qs.len()];
    let mut buf = vec![0.0f32; block * d];
    let mut lo = 0;
    while lo < n {
        let hi = (lo + block).min(n);
        let m = hi - lo;
        let per = m.div_ceil(threads);
        std::thread::scope(|s| {
            for (t, ch) in buf[..m * d].chunks_mut(per * d).enumerate() {
                s.spawn(move || {
                    for (j, v) in ch.chunks_exact_mut(d).enumerate() {
                        data.get(lo + t * per + j, v);
                    }
                });
            }
        });
        let qper = qs.len().div_ceil(threads);
        let buf = &buf;
        std::thread::scope(|s| {
            for (t, hs) in heaps.chunks_mut(qper).enumerate() {
                s.spawn(move || {
                    for (j, h) in hs.iter_mut().enumerate() {
                        let q = &qs[t * qper + j];
                        for (i, v) in buf[..m * d].chunks_exact(d).enumerate() {
                            let id = (lo + i) as u32;
                            if keep.is_some_and(|f| !f(id)) {
                                continue;
                            }
                            let dist = match metric {
                                Metric::Cosine => {
                                    1.0 - q.iter().zip(v).map(|(a, b)| a * b).sum::<f32>()
                                }
                                Metric::Euclidean => sprig_vector::quant::l2sq(q, v),
                            };
                            if h.len() < k || dist < h[h.len() - 1].0 {
                                let at = h.partition_point(|x| x.0 < dist);
                                h.insert(at, (dist, id));
                                h.truncate(k);
                            }
                        }
                    }
                });
            }
        });
        lo = hi;
    }
    heaps
        .into_iter()
        .map(|h| h.into_iter().map(|x| x.1).collect())
        .collect()
}

fn save_gt(path: &Path, gt: &[Vec<u32>]) -> Res<()> {
    let k = gt.first().map_or(0, Vec::len);
    let mut b = Vec::with_capacity(8 + gt.len() * k * 4);
    b.extend_from_slice(&(gt.len() as u32).to_le_bytes());
    b.extend_from_slice(&(k as u32).to_le_bytes());
    for g in gt {
        for x in g {
            b.extend_from_slice(&x.to_le_bytes());
        }
    }
    std::fs::write(path, b)?;
    Ok(())
}

fn load_gt(path: &Path) -> Res<Vec<Vec<u32>>> {
    let b = std::fs::read(path)?;
    if b.len() < 8 {
        return fail("short ground truth");
    }
    let nq = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
    let k = u32::from_le_bytes([b[4], b[5], b[6], b[7]]) as usize;
    if b.len() != 8 + nq * k * 4 {
        return fail("ground truth size");
    }
    Ok(b[8..]
        .chunks_exact(4 * k)
        .map(|c| {
            c.chunks_exact(4)
                .map(|x| u32::from_le_bytes([x[0], x[1], x[2], x[3]]))
                .collect()
        })
        .collect())
}

fn recall_at(truth: &[u32], got: &[u32], k: usize) -> f64 {
    let t: std::collections::HashSet<u32> = truth.iter().take(k).copied().collect();
    // The true k nearest found anywhere in what came back.
    got.iter().filter(|x| t.contains(x)).count() as f64 / k.min(truth.len()).max(1) as f64
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(f64::total_cmp);
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
}

fn rss_mb() -> (f64, f64) {
    memgov::rss().map_or((0.0, 0.0), |(a, b)| {
        (a as f64 / 1_048_576.0, b as f64 / 1_048_576.0)
    })
}

struct Args(HashMap<String, String>);

impl Args {
    fn get(&self, k: &str) -> Option<&str> {
        self.0.get(k).map(String::as_str)
    }
    fn num<T: std::str::FromStr>(&self, k: &str, d: T) -> Res<T> {
        match self.get(k) {
            None => Ok(d),
            Some(v) => v
                .parse()
                .map_err(|_| format!("--{k} {v}: not a number").into()),
        }
    }
    fn list(&self, k: &str, d: &str) -> Vec<String> {
        self.get(k)
            .unwrap_or(d)
            .split(',')
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    }
    fn need(&self, k: &str) -> Res<&str> {
        self.get(k)
            .ok_or_else(|| format!("--{k} is required").into())
    }
}

fn data_of(a: &Args) -> Res<Data> {
    Data::parse(a.need("data")?, a.num("n", 1_000_000)?, a.num("dims", 384)?)
}

fn truth_of(a: &Args, data: &Data, nq: usize) -> Res<Vec<Vec<u32>>> {
    if let Data::Sift { gt, .. } = data {
        return Ok(gt.iter().take(nq).cloned().collect());
    }
    let g = load_gt(Path::new(a.need("gt")?))?;
    Ok(g.into_iter().take(nq).collect())
}

fn cmd_gt(a: &Args) -> Res<()> {
    let data = data_of(a)?;
    let nq: usize = a.num("queries", 1000)?;
    let k: usize = a.num("k", 100)?;
    let threads: usize = a.num("threads", 8)?;
    let qs = data.queries(nq);
    let t = Instant::now();
    let gt = ground_truth(&data, &qs, k, threads, None);
    save_gt(Path::new(a.need("out")?), &gt)?;
    println!(
        "{{\"cmd\":\"gt\",\"n\":{},\"dims\":{},\"queries\":{nq},\"k\":{k},\"secs\":{:.1}}}",
        data.len(),
        data.dims(),
        t.elapsed().as_secs_f64()
    );
    Ok(())
}

/// Latency (ms) and recall of `f` over the queries.
fn measure(
    qs: &[Vec<f32>],
    gt: &[Vec<u32>],
    k: usize,
    rk: usize,
    f: &mut dyn FnMut(&[f32]) -> Res<Vec<u32>>,
) -> Res<(f64, f64, f64, f64)> {
    let mut lat = Vec::with_capacity(qs.len());
    let mut rec = 0.0;
    for (q, t) in qs.iter().zip(gt) {
        let s = Instant::now();
        let got = f(q)?;
        lat.push(s.elapsed().as_secs_f64() * 1e3);
        if got.len() < k.min(t.len()) && k <= t.len() {
            // Fewer than asked: counted as misses.
        }
        rec += recall_at(t, &got, rk.min(k));
    }
    let r = rec / qs.len().max(1) as f64;
    let (p50, p95, p99) = (
        pct(&mut lat.clone(), 0.5),
        pct(&mut lat.clone(), 0.95),
        pct(&mut lat, 0.99),
    );
    Ok((r, p50, p95, p99))
}

fn cmd_hnsw(a: &Args) -> Res<()> {
    let data = data_of(a)?;
    let threads: usize = a.num("threads", 8)?;
    let nq: usize = a.num("queries", 1000)?;
    let (n, d) = (data.len(), data.dims());
    let qs = data.queries(nq);
    let gt = truth_of(a, &data, nq)?;
    let t = Instant::now();
    let mut g = hnsw::Graph::new(hnsw::Params::new(d, data.metric()));
    let chunk = 65_536;
    let mut lo = 0;
    let mut buf = vec![0.0f32; chunk * d];
    while lo < n {
        let hi = (lo + chunk).min(n);
        let m = hi - lo;
        let per = m.div_ceil(threads);
        std::thread::scope(|s| {
            for (t, ch) in buf[..m * d].chunks_mut(per * d).enumerate() {
                let data = &data;
                s.spawn(move || {
                    for (j, v) in ch.chunks_exact_mut(d).enumerate() {
                        data.get(lo + t * per + j, v);
                    }
                });
            }
        });
        let keys: Vec<[u8; 8]> = (lo..hi).map(|i| (i as u64).to_be_bytes()).collect();
        let items: Vec<(&[u8], &[f32])> = keys
            .iter()
            .zip(buf[..m * d].chunks_exact(d))
            .map(|(k, v)| (k.as_slice(), v))
            .collect();
        g.insert_batch(&items, threads);
        lo = hi;
        if lo % (1 << 20) < chunk {
            eprintln!("hnsw: {lo} of {n} in {:.0} s", t.elapsed().as_secs_f64());
        }
    }
    drop(buf);
    let build_s = t.elapsed().as_secs_f64();
    let (rss, peak) = rss_mb();
    let ids = |h: Vec<(Arc<[u8]>, f32)>| h.iter().map(|x| id_of(&x.0)).collect::<Vec<u32>>();
    for ef in a.list("ef", "64,128,256") {
        let ef: usize = ef.parse()?;
        let (r10, p50, p95, p99) = measure(&qs, &gt, 10, 10, &mut |q| {
            Ok(ids(g.search(q, 10, ef, None)))
        })?;
        let (r100, ..) = measure(&qs[..qs.len().min(200)], &gt, 100, 100, &mut |q| {
            Ok(ids(g.search(q, 100, ef.max(100), None)))
        })?;
        println!(
            "{{\"cmd\":\"hnsw\",\"n\":{n},\"dims\":{d},\"ef\":{ef},\"recall10\":{r10:.4},\"recall100\":{r100:.4},\"k10_p50_ms\":{p50:.3},\"k10_p95_ms\":{p95:.3},\"k10_p99_ms\":{p99:.3}}}"
        );
    }
    let (_, p50, p95, p99) = measure(&qs[..qs.len().min(200)], &gt, 1000, 100, &mut |q| {
        Ok(ids(g.search(q, 1000, 1000, None)))
    })?;
    println!(
        "{{\"cmd\":\"hnsw\",\"n\":{n},\"dims\":{d},\"build_s\":{build_s:.1},\"bytes\":{},\"bytes_per_vec\":{:.0},\"rss_mb\":{rss:.0},\"peak_mb\":{peak:.0},\"k1000_ef1000_p50_ms\":{p50:.2},\"k1000_p95_ms\":{p95:.2},\"k1000_p99_ms\":{p99:.2}}}",
        g.bytes(),
        g.bytes() as f64 / n as f64
    );
    Ok(())
}

fn cmd_build(a: &Args) -> Res<()> {
    let data = data_of(a)?;
    let mut o = BuildOpts::new(data.metric());
    o.graph = vamana::Params {
        r: a.num("r", 64)?,
        l: a.num("l", 100)?,
        alpha: a.num("alpha", 1.2)?,
        passes: a.num("passes", 2)?,
        threads: a.num("threads", 8)?,
    };
    o.codes = a
        .list("codes", "pq,int8,binary")
        .iter()
        .map(|c| CodeKind::parse(c).ok_or_else(|| format!("unknown codes {c}")))
        .collect::<Result<_, _>>()?;
    o.pq_m = a.num("pq-m", 0)?;
    o.budget = a.num::<usize>("budget-mb", 8192)? << 20;
    let out = PathBuf::from(a.need("out")?);
    let prog = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let n = data.len();
    let watcher = {
        let (p, d) = (Arc::clone(&prog), Arc::clone(&done));
        std::thread::spawn(move || {
            let t = Instant::now();
            while !d.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_secs(30));
                eprintln!(
                    "build: graph {} of {n} after {:.0} s, rss {:.0} MB",
                    p.load(Ordering::Relaxed),
                    t.elapsed().as_secs_f64(),
                    rss_mb().0
                );
            }
        })
    };
    let t = Instant::now();
    let st = disk::build(&data, &out, &o, Some(&prog))?;
    done.store(true, Ordering::Relaxed);
    let _ = watcher.join();
    let (_, peak) = rss_mb();
    println!(
        "{{\"cmd\":\"build\",\"n\":{n},\"dims\":{},\"r\":{},\"l\":{},\"alpha\":{},\"budget_mb\":{},\"parts\":{},\"codes_s\":{:.1},\"graph_s\":{:.1},\"write_s\":{:.1},\"total_s\":{:.1},\"mean_degree\":{:.1},\"file_bytes\":{},\"peak_rss_mb\":{peak:.0}}}",
        data.dims(),
        o.graph.r,
        o.graph.l,
        o.graph.alpha,
        o.budget >> 20,
        st.parts,
        st.codes_s,
        st.graph_s,
        st.write_s,
        t.elapsed().as_secs_f64(),
        st.mean_degree,
        st.file_bytes
    );
    Ok(())
}

fn open_of(a: &Args) -> Res<DiskIndex> {
    let codes = CodeKind::parse(a.get("codes").unwrap_or("pq")).ok_or("unknown codes")?;
    let resident = a.get("mode").unwrap_or("paged") == "resident";
    let cache = a.num::<u64>("cache-mb", 256)? << 20;
    Ok(DiskIndex::open(
        Path::new(a.need("index")?),
        &OpenOpts {
            codes,
            resident,
            cache,
        },
    )?)
}

fn cmd_search(a: &Args) -> Res<()> {
    let data = data_of(a)?;
    let nq: usize = a.num("queries", 1000)?;
    let qs = data.queries(nq);
    let gt = truth_of(a, &data, nq)?;
    let (rss0, _) = rss_mb();
    // Restart to first answer: the file's OS cache dropped, then open and
    // answer one query.
    if let Some(script) = a.get("evict") {
        let _ = std::process::Command::new("python3")
            .args(["-I", script, a.get("index").unwrap_or("")])
            .status();
    }
    let t = Instant::now();
    let ix = open_of(a)?;
    let open_s = t.elapsed().as_secs_f64();
    // The static cache: the medoid's first hops pinned (and/or the entry
    // sample's blocks), and walks that also start from a spread sample.
    let pin_hops: usize = a.num("pin-hops", 0)?;
    let pin_mb: u64 = a.num("pin-mb", 64)?;
    let n_entries: usize = a.num("entries", 0)?;
    let mut pin: Vec<u32> = ix.hop_nodes(pin_hops, pin_mb << 20)?;
    if n_entries > 0 {
        let e = ix.spread(n_entries);
        if a.get("pin-entries").unwrap_or("0") == "1" {
            pin.extend_from_slice(&e);
        }
        ix.set_entries(&e);
    }
    let pinned = ix.pin_nodes(&pin)?;
    let pin_s = t.elapsed().as_secs_f64() - open_s;
    let _ = ix.search(&qs[0], 10, 64, None)?;
    let first_answer_s = t.elapsed().as_secs_f64();
    let (rss1, _) = rss_mb();
    let beam: usize = a.num("beam", 4)?;
    let rerank: usize = a.num("rerank", 0)?;
    let par = a.get("parallel-io").unwrap_or("1") == "1";
    let pipeline = a.get("pipeline").unwrap_or("0") == "1";
    let label = format!(
        "\"codes\":\"{}\",\"mode\":\"{}\",\"cache_mb\":{},\"pin_hops\":{pin_hops},\"pinned_mb\":{:.1},\"entries\":{n_entries},\"pipeline\":{pipeline},\"tag\":\"{}\"",
        a.get("codes").unwrap_or("pq"),
        a.get("mode").unwrap_or("paged"),
        ix.cache().capacity() >> 20,
        pinned as f64 / f64::from(1u32 << 20),
        a.get("tag").unwrap_or("")
    );
    let ids = |h: Vec<(Arc<[u8]>, f32)>| h.iter().map(|x| id_of(&x.0)).collect::<Vec<u32>>();
    let evict = || {
        ix.cache().clear();
        if let Some(script) = a.get("evict") {
            let _ = std::process::Command::new("python3")
                .args(["-I", script, a.get("index").unwrap_or("")])
                .status();
        }
    };
    let mut runs: Vec<(usize, usize)> = Vec::new();
    for ef in a.list("ef", "100") {
        runs.push((10, ef.parse()?));
    }
    runs.push((100, a.num("ef100", 200)?));
    runs.push((1000, 1000));
    for phase in a.list("phases", "cold,warm") {
        for &(k, ef) in &runs {
            if phase == "cold" {
                evict();
            }
            let mut so = SearchOpts::new(k, ef.max(k));
            so.beam = if k >= 1000 { beam.max(8) } else { beam };
            so.rerank = rerank;
            so.parallel_io = par;
            so.pipeline = pipeline;
            let qn = if k >= 1000 {
                qs.len().min(200)
            } else {
                qs.len()
            };
            let r0 = ix.cache().stats();
            let mut recs = 0usize;
            let (r, p50, p95, p99) = measure(&qs[..qn], &gt, k, k.min(100), &mut |q| {
                let mut st = SearchStats::default();
                let h = ix.search_with(q, k, &so, None, &mut st)?;
                recs += st.records;
                Ok(ids(h))
            })?;
            let r1 = ix.cache().stats();
            let reads = (r1.reads - r0.reads) as f64 / qn as f64;
            let hits = (r1.hits - r0.hits) as f64 / qn as f64;
            println!(
                "{{\"cmd\":\"search\",{label},\"phase\":\"{phase}\",\"n\":{},\"dims\":{},\"k\":{k},\"ef\":{},\"beam\":{},\"recall\":{r:.4},\"recall_of\":{},\"p50_ms\":{p50:.3},\"p95_ms\":{p95:.3},\"p99_ms\":{p99:.3},\"reads_per_q\":{reads:.1},\"hits_per_q\":{hits:.1},\"records_per_q\":{:.1},\"cache_bytes\":{}}}",
                data.len(),
                data.dims(),
                ef.max(k),
                so.beam,
                k.min(100),
                recs as f64 / qn as f64,
                r1.bytes
            );
        }
    }
    let (rss2, peak) = rss_mb();
    println!(
        "{{\"cmd\":\"search\",{label},\"phase\":\"memory\",\"n\":{},\"open_s\":{open_s:.2},\"pin_s\":{pin_s:.2},\"first_answer_s\":{first_answer_s:.2},\"index_bytes\":{},\"min_bytes\":{},\"disk_bytes\":{},\"rss_before_mb\":{rss0:.0},\"rss_open_mb\":{rss1:.0},\"rss_end_mb\":{rss2:.0},\"peak_mb\":{peak:.0}}}",
        data.len(),
        ix.bytes(),
        ix.min_bytes(),
        ix.disk_bytes()
    );
    Ok(())
}

/// Filtered searches at the given selectivities: the graph with a growing
/// list, and the planner's rule (exact over the passing rows when at most
/// 10,000 pass).
fn cmd_filter(a: &Args) -> Res<()> {
    let data = data_of(a)?;
    let nq: usize = a.num("queries", 200)?;
    let threads: usize = a.num("threads", 8)?;
    let qs = data.queries(nq);
    let ix = open_of(a)?;
    let n = data.len();
    for s in a.list("sel", "0.01,0.1,0.5") {
        let sel: f64 = s.parse()?;
        let cut = (sel * 1_000_000.0) as u64;
        let pass = move |id: u32| mix(u64::from(id) ^ 0xF1_17E2) % 1_000_000 < cut;
        let t = Instant::now();
        let gt = ground_truth(&data, &qs, 10, threads, Some(&pass));
        let gt_s = t.elapsed().as_secs_f64();
        let passing = (0..n as u32).filter(|i| pass(*i)).count();
        let keep = |k: &[u8]| pass(id_of(k));
        // The graph alone: the list grows ×4 until 10 pass (at most 10,000).
        let ids = |h: Vec<(Arc<[u8]>, f32)>| h.iter().map(|x| id_of(&x.0)).collect::<Vec<u32>>();
        let base_ef: usize = a.num("ef", 100)?;
        let mut grown = 0usize;
        let (r, p50, p95, p99) = measure(&qs, &gt, 10, 10, &mut |q| {
            let mut ef =
                ((base_ef as f64 / sel.max(0.0001)).ceil() as usize).clamp(base_ef, 10_000);
            loop {
                let mut so = SearchOpts::new(10, ef);
                so.max_reads = 4 * ef + 64;
                let mut st = SearchStats::default();
                let h = ix.search_with(q, 10, &so, Some(&keep), &mut st)?;
                if h.len() >= 10 || ef >= 10_000 {
                    return Ok(ids(h));
                }
                grown += 1;
                ef = (ef * 4).min(10_000);
            }
        })?;
        println!(
            "{{\"cmd\":\"filter\",\"plan\":\"graph\",\"sel\":{sel},\"passing\":{passing},\"recall10\":{r:.4},\"p50_ms\":{p50:.2},\"p95_ms\":{p95:.2},\"p99_ms\":{p99:.2},\"regrown\":{grown},\"gt_s\":{gt_s:.1}}}"
        );
        if passing <= 10_000 {
            // The planner's prefiltered exact plan: read the passing rows' vectors.
            let rows: Vec<u32> = (0..n as u32).filter(|i| pass(*i)).collect();
            let mut v = vec![0.0f32; data.dims()];
            let vecs: Vec<f32> = rows
                .iter()
                .flat_map(|&i| {
                    data.get(i as usize, &mut v);
                    v.clone()
                })
                .collect();
            let d = data.dims();
            let (r, p50, p95, p99) = measure(&qs, &gt, 10, 10, &mut |q| {
                let mut all: Vec<(f32, u32)> = vecs
                    .chunks_exact(d)
                    .zip(&rows)
                    .map(|(x, id)| (sprig_vector::quant::l2sq(q, x), *id))
                    .collect();
                all.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                Ok(all.iter().take(10).map(|x| x.1).collect())
            })?;
            println!(
                "{{\"cmd\":\"filter\",\"plan\":\"prefilter_exact\",\"sel\":{sel},\"passing\":{passing},\"recall10\":{r:.4},\"p50_ms\":{p50:.2},\"p95_ms\":{p95:.2},\"p99_ms\":{p99:.2}}}"
            );
        }
    }
    Ok(())
}

/// The shedding path: queries run while a hog takes memory in the same
/// process (and cgroup); the governor shrinks the cache, then pages the
/// links out; when the hog goes, the index comes back. One line every
/// half second.
fn cmd_pressure(a: &Args) -> Res<()> {
    let data = data_of(a)?;
    let nq: usize = a.num("queries", 500)?;
    let qs = data.queries(nq);
    let gt = truth_of(a, &data, nq)?;
    let ix = Arc::new(open_of(a)?);
    let g = Arc::new(Governor::new(
        Box::new(memgov::probe),
        memgov::RESERVE_PCT,
        memgov::RESERVE_MIN,
    ));
    ix.join(&g);
    ix.set_memory(Arc::clone(&g) as Arc<dyn memgov::IndexMemory>);
    let hog_mb: usize = a.num("hog-mb", 4096)?;
    let hold_s: u64 = a.num("hold-s", 10)?;
    let stop = Arc::new(AtomicBool::new(false));
    let phase = Arc::new(AtomicUsize::new(0));
    // The hog: 0 = idle, 1 = growing, 2 = holding, 3 = released.
    let hog = {
        let (stop, phase) = (Arc::clone(&stop), Arc::clone(&phase));
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(5));
            phase.store(1, Ordering::Relaxed);
            let mut held: Vec<Vec<u8>> = Vec::new();
            for _ in 0..hog_mb / 64 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let mut v = vec![0u8; 64 << 20];
                for p in v.iter_mut().step_by(4096) {
                    *p = 1;
                }
                held.push(v);
                std::thread::sleep(Duration::from_millis(250));
            }
            phase.store(2, Ordering::Relaxed);
            std::thread::sleep(Duration::from_secs(hold_s));
            drop(held);
            phase.store(3, Ordering::Relaxed);
        })
    };
    let ids = |h: Vec<(Arc<[u8]>, f32)>| h.iter().map(|x| id_of(&x.0)).collect::<Vec<u32>>();
    let t = Instant::now();
    let total: u64 = a.num("secs", 40)?;
    let mut qi = 0usize;
    let mut tick = Instant::now();
    let mut lat: Vec<f64> = Vec::new();
    let mut rec = 0.0;
    let mut cnt = 0usize;
    let mut admitted_last = String::new();
    while t.elapsed().as_secs() < total {
        let q = &qs[qi % qs.len()];
        let s = Instant::now();
        let got = ids(ix.search(q, 10, 100, None)?);
        lat.push(s.elapsed().as_secs_f64() * 1e3);
        rec += recall_at(&gt[qi % qs.len()], &got, 10);
        cnt += 1;
        qi += 1;
        if tick.elapsed() >= Duration::from_millis(250) {
            let acts = g.tick();
            let m = memgov::probe();
            // Could the node take 1 GB more right now (without shedding)?
            let adm = g.room().is_some_and(|r| r >= 1 << 30);
            if adm.to_string() != admitted_last {
                admitted_last = adm.to_string();
            }
            println!(
                "{{\"cmd\":\"pressure\",\"t\":{:.1},\"hog\":{},\"avail_mb\":{},\"room_mb\":{},\"resident\":{},\"cache_cap_mb\":{},\"cache_mb\":{},\"qps\":{:.0},\"p50_ms\":{:.3},\"recall10\":{:.3},\"shrunk\":{},\"paged\":{},\"promoted\":{},\"admit_1g\":{adm},\"rss_mb\":{:.0}}}",
                t.elapsed().as_secs_f64(),
                phase.load(Ordering::Relaxed),
                m.map_or(0, |m| m.available >> 20),
                g.room().unwrap_or(0) >> 20,
                ix.is_resident(),
                ix.cache().capacity() >> 20,
                ix.cache().bytes() >> 20,
                cnt as f64 / tick.elapsed().as_secs_f64(),
                pct(&mut lat, 0.5),
                rec / cnt.max(1) as f64,
                acts.shrunk.len(),
                acts.paged.len(),
                acts.promoted.len(),
                rss_mb().0
            );
            lat.clear();
            rec = 0.0;
            cnt = 0;
            tick = Instant::now();
        }
    }
    stop.store(true, Ordering::Relaxed);
    let _ = hog.join();
    Ok(())
}

/// Generator difficulty against the f32 HNSW graph: for each hardness,
/// recall@10 at ef 64 and 128 over 200 queries (exact truth on the fly).
fn cmd_calib(a: &Args) -> Res<()> {
    let n: usize = a.num("n", 100_000)?;
    let dims: usize = a.num("dims", 384)?;
    let threads: usize = a.num("threads", 8)?;
    for h in a.list("hard", "0,1,2,3") {
        let hard: f32 = h.parse()?;
        let data = Data::Synth(Synth::new(7, n, dims, hard));
        let qs = data.queries(200);
        let gt = ground_truth(&data, &qs, 10, threads, None);
        let mut g = hnsw::Graph::new(hnsw::Params::new(dims, data.metric()));
        let mut v = vec![0.0f32; dims];
        let mut all = Vec::with_capacity(n * dims);
        for i in 0..n {
            data.get(i, &mut v);
            all.extend_from_slice(&v);
        }
        let keys: Vec<[u8; 8]> = (0..n as u64).map(u64::to_be_bytes).collect();
        let items: Vec<(&[u8], &[f32])> = keys
            .iter()
            .zip(all.chunks_exact(dims))
            .map(|(k, v)| (k.as_slice(), v))
            .collect();
        for part in items.chunks(65_536) {
            g.insert_batch(part, threads);
        }
        let ids = |h: Vec<(Arc<[u8]>, f32)>| h.iter().map(|x| id_of(&x.0)).collect::<Vec<u32>>();
        let (r64, ..) = measure(&qs, &gt, 10, 10, &mut |q| {
            Ok(ids(g.search(q, 10, 64, None)))
        })?;
        let (r128, ..) = measure(&qs, &gt, 10, 10, &mut |q| {
            Ok(ids(g.search(q, 10, 128, None)))
        })?;
        // How far apart the 1st and 10th neighbours are, relative.
        println!(
            "{{\"cmd\":\"calib\",\"n\":{n},\"dims\":{dims},\"hard\":{hard},\"hnsw_recall10_ef64\":{r64:.4},\"ef128\":{r128:.4}}}"
        );
    }
    Ok(())
}

/// Random 4 KiB reads of a file: one at a time and `t` at a time, after
/// dropping the file's OS cache: the device's latency and how reads in
/// parallel scale.
fn cmd_iotest(a: &Args) -> Res<()> {
    use std::os::unix::fs::FileExt;
    let path = a.need("index")?;
    let f = std::fs::File::open(path)?;
    let len = f.metadata()?.len();
    let blocks = len / 4096;
    let count: usize = a.num("reads", 2000)?;
    for t in a.list("threads", "1,2,4,8,16") {
        let t: usize = t.parse()?;
        if let Some(script) = a.get("evict") {
            let _ = std::process::Command::new("python3")
                .args(["-I", script, path])
                .status();
        }
        let start = Instant::now();
        let lat: Vec<f64> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..t)
                .map(|j| {
                    let f = &f;
                    s.spawn(move || {
                        let mut r = Rng(0xD15C ^ j as u64);
                        let mut buf = vec![0u8; 4096];
                        let mut out = Vec::new();
                        for _ in 0..count / t {
                            let b = r.next() % blocks;
                            let s0 = Instant::now();
                            let _ = f.read_exact_at(&mut buf, b * 4096);
                            out.push(s0.elapsed().as_secs_f64() * 1e3);
                        }
                        out
                    })
                })
                .collect();
            hs.into_iter()
                .flat_map(|h| h.join().unwrap_or_default())
                .collect()
        });
        let wall = start.elapsed().as_secs_f64();
        let mut l = lat.clone();
        println!(
            "{{\"cmd\":\"iotest\",\"threads\":{t},\"reads\":{},\"iops\":{:.0},\"p50_ms\":{:.3},\"p95_ms\":{:.3},\"p99_ms\":{:.3}}}",
            lat.len(),
            lat.len() as f64 / wall,
            pct(&mut l.clone(), 0.5),
            pct(&mut l.clone(), 0.95),
            pct(&mut l, 0.99)
        );
    }
    Ok(())
}

fn main() -> Res<()> {
    let mut it = std::env::args().skip(1);
    let cmd = it.next().unwrap_or_default();
    let mut m = HashMap::new();
    while let Some(k) = it.next() {
        let Some(k) = k.strip_prefix("--") else {
            return fail(format!("unexpected {k}"));
        };
        m.insert(k.to_string(), it.next().unwrap_or_default());
    }
    let a = Args(m);
    match cmd.as_str() {
        "gt" => cmd_gt(&a),
        "hnsw" => cmd_hnsw(&a),
        "build" => cmd_build(&a),
        "search" => cmd_search(&a),
        "filter" => cmd_filter(&a),
        "pressure" => cmd_pressure(&a),
        "calib" => cmd_calib(&a),
        "iotest" => cmd_iotest(&a),
        _ => fail(
            "usage: annbench gt|hnsw|build|search|filter|pressure --data synth:<seed>|sift:<dir> ...",
        ),
    }
}
