//! The graph against exact search (`crate::brute`): recall, removals,
//! filters, files, and (ignored, release builds) the latency at 100k-1M.

use super::*;
use crate::brute;

/// Deterministic numbers.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn unit(&mut self) -> f64 {
        ((self.next() >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }

    fn gauss(&mut self) -> f32 {
        let (a, b) = (self.unit(), self.unit());
        ((-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()) as f32
    }
}

/// `n` vectors of `dims` values around `centers` cluster centres, like
/// embeddings of text on a few topics.
fn data(n: usize, dims: usize, centers: usize, seed: u64) -> Vec<Vec<f32>> {
    let mut r = Rng(seed | 1);
    let cs: Vec<Vec<f32>> = (0..centers)
        .map(|_| (0..dims).map(|_| r.gauss()).collect())
        .collect();
    (0..n)
        .map(|i| {
            let c = &cs[(r.next() as usize + i) % centers];
            c.iter().map(|x| x + 0.6 * r.gauss()).collect()
        })
        .collect()
}

/// Embedding-like data: `n` points around `centers` centres, each a centre
/// plus a mix of 16 directions (a low intrinsic dimension, as text
/// embeddings have) plus a little noise; centres and directions from
/// `world`, points from `seed`, so queries can come from the same topics.
fn embeddings(n: usize, dims: usize, centers: usize, world: u64, seed: u64) -> Vec<Vec<f32>> {
    let mut w = Rng(world | 1);
    let cs: Vec<Vec<f32>> = (0..centers)
        .map(|_| (0..dims).map(|_| w.gauss()).collect())
        .collect();
    let axes: Vec<Vec<f32>> = (0..16)
        .map(|_| (0..dims).map(|_| w.gauss() * 0.5).collect())
        .collect();
    let mut r = Rng(seed | 1);
    (0..n)
        .map(|_| {
            let c = &cs[(r.next() as usize) % centers];
            let z: Vec<f32> = (0..16).map(|_| r.gauss()).collect();
            (0..dims)
                .map(|d| {
                    c[d] + z.iter().zip(&axes).map(|(a, v)| a * v[d]).sum::<f32>()
                        + 0.05 * r.gauss()
                })
                .collect()
        })
        .collect()
}

fn key(i: usize) -> Vec<u8> {
    (i as u32).to_be_bytes().to_vec()
}

fn build(vs: &[Vec<f32>], metric: Metric, threads: usize) -> Graph {
    let mut g = Graph::new(Params::new(vs[0].len(), metric));
    let items: Vec<(Vec<u8>, &[f32])> = vs
        .iter()
        .enumerate()
        .map(|(i, v)| (key(i), v.as_slice()))
        .collect();
    for part in items.chunks(1000) {
        g.insert_batch(part, threads);
    }
    g
}

/// Mean recall at `k` of `g` against exact search over `live`, for
/// `queries`, with `ef`.
fn recall(
    g: &Graph,
    metric: Metric,
    live: &[(Vec<u8>, Vec<f32>)],
    queries: &[Vec<f32>],
    k: usize,
    ef: usize,
    keep: Option<Keep<'_>>,
) -> f64 {
    let mut sum = 0.0;
    for q in queries {
        let pool = live
            .iter()
            .filter(|(k, _)| keep.is_none_or(|f| f(k)))
            .map(|(k, v)| (k.as_slice(), v.as_slice()));
        let exact: Vec<Vec<u8>> = brute::top_k(metric, q, pool, k)
            .into_iter()
            .map(|x| x.0)
            .collect();
        let got: Vec<Vec<u8>> = g
            .search(q, k, ef, keep)
            .into_iter()
            .map(|x| x.0.to_vec())
            .collect();
        if let Some(f) = keep {
            assert!(got.iter().all(|k| f(k)), "a result the filter refuses");
        }
        sum += brute::recall(&exact, &got);
    }
    sum / queries.len() as f64
}

fn live_of(vs: &[Vec<f32>]) -> Vec<(Vec<u8>, Vec<f32>)> {
    vs.iter()
        .enumerate()
        .map(|(i, v)| (key(i), v.clone()))
        .collect()
}

#[test]
fn recall_at_10_matches_exact_search_at_default_ef() {
    for metric in [Metric::Cosine, Metric::Euclidean] {
        let vs = data(6_000, 48, 40, 7);
        let qs = data(60, 48, 40, 99);
        for threads in [1, 4] {
            let g = build(&vs, metric, threads);
            assert_eq!(g.len(), 6_000);
            let r = recall(&g, metric, &live_of(&vs), &qs, 10, 64, None);
            assert!(r >= 0.95, "{metric:?} threads {threads}: recall@10 {r}");
        }
    }
}

#[test]
fn distances_are_the_metric_s_own() {
    let vs = data(500, 16, 5, 3);
    for metric in [Metric::Cosine, Metric::Euclidean] {
        let g = build(&vs, metric, 2);
        let q = &vs[17];
        let hits = g.search(q, 5, 64, None);
        assert_eq!(hits[0].0.as_ref(), key(17).as_slice());
        for (k, d) in &hits {
            let i = u32::from_be_bytes([k[0], k[1], k[2], k[3]]) as usize;
            let exact = brute::distance(metric, q, &vs[i]);
            assert!(
                (f64::from(*d) - exact).abs() < 1e-3,
                "{metric:?} {d} {exact}"
            );
        }
        // Nearest first.
        assert!(hits.windows(2).all(|w| w[0].1 <= w[1].1));
    }
}

#[test]
fn removed_and_replaced_keys_never_come_back() {
    let metric = Metric::Cosine;
    let mut vs = data(4_000, 32, 30, 11);
    let mut g = build(&vs, metric, 4);
    let mut live: std::collections::BTreeMap<Vec<u8>, Vec<f32>> =
        live_of(&vs).into_iter().collect();
    // A third removed, a sixth given new vectors.
    for i in (0..4_000).step_by(3) {
        assert!(g.remove(&key(i)));
        live.remove(&key(i));
    }
    assert!(!g.remove(&key(0)));
    let fresh = data(4_000, 32, 30, 12);
    let mut changed: Vec<(Vec<u8>, &[f32])> = Vec::new();
    for i in (1..4_000).step_by(6) {
        vs[i].clone_from(&fresh[i]);
        changed.push((key(i), fresh[i].as_slice()));
        live.insert(key(i), fresh[i].clone());
    }
    let r = g.insert_batch(&changed, 4);
    assert_eq!(r.added, changed.len());
    // The same vectors again: nothing to do.
    assert_eq!(g.insert_batch(&changed, 4).same, changed.len());
    assert_eq!(g.len(), live.len());
    assert!(g.dead() >= 1_334 + changed.len());
    let live: Vec<(Vec<u8>, Vec<f32>)> = live.into_iter().collect();
    let qs = data(40, 32, 30, 13);
    let rec = recall(&g, metric, &live, &qs, 10, 64, None);
    assert!(rec >= 0.95, "after removals: {rec}");
    for q in &qs {
        for (k, d) in g.search(q, 50, 100, None) {
            let i = u32::from_be_bytes([k[0], k[1], k[2], k[3]]) as usize;
            assert!(!i.is_multiple_of(3), "a removed key came back");
            let exact = brute::distance(metric, q, &vs[i]);
            assert!(
                (f64::from(d) - exact).abs() < 1e-3,
                "an old vector's distance"
            );
        }
    }
    // Built again without the dead: the same answers' quality, no dead.
    let c = g.compacted(4);
    assert_eq!(c.dead(), 0);
    assert_eq!(c.len(), g.len());
    let rec = recall(&c, metric, &live, &qs, 10, 64, None);
    assert!(rec >= 0.95, "compacted: {rec}");
    // Vectors that can't be indexed stay out.
    let bad = [
        (key(9_000), [f32::NAN; 32].as_slice()),
        (key(9_001), [0.0f32; 32].as_slice()),
        (key(9_002), [1.0f32; 3].as_slice()),
    ];
    assert_eq!(g.insert_batch(&bad, 1).refused, 3);
    assert!(!g.contains(&key(9_000)));
}

#[test]
fn filtered_searches_return_only_what_the_filter_keeps() {
    let metric = Metric::Euclidean;
    let vs = data(5_000, 32, 25, 21);
    let g = build(&vs, metric, 4);
    let qs = data(40, 32, 25, 22);
    for (share, min) in [(2usize, 0.95), (10, 0.9), (50, 0.85)] {
        let keep = move |k: &[u8]| {
            (u32::from_be_bytes([k[0], k[1], k[2], k[3]]) as usize).is_multiple_of(share)
        };
        let r = recall(&g, metric, &live_of(&vs), &qs, 10, 64, Some(&keep));
        assert!(r >= min, "1/{share} kept: recall@10 {r}");
    }
}

#[test]
fn files_round_trip_and_damage_is_found() {
    let dir = std::env::temp_dir().join(format!("sprig-hnsw-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("{e}"));
    let path = dir.join("graph.bin");
    let vs = data(2_000, 24, 10, 31);
    let mut g = build(&vs, Metric::Cosine, 2);
    g.remove(&key(5));
    g.save(&path, b"applied=42")
        .unwrap_or_else(|e| panic!("{e}"));
    let (h, meta) = Graph::load(&path).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(meta, b"applied=42");
    assert_eq!(
        (h.len(), h.dead(), h.nodes()),
        (g.len(), g.dead(), g.nodes())
    );
    for q in data(10, 24, 10, 32) {
        assert_eq!(g.search(&q, 10, 64, None), h.search(&q, 10, 64, None));
    }
    // A loaded graph keeps growing as before.
    let mut h = h;
    let more = data(10, 24, 10, 33);
    let items: Vec<(Vec<u8>, &[f32])> = more
        .iter()
        .enumerate()
        .map(|(i, v)| (key(10_000 + i), v.as_slice()))
        .collect();
    assert_eq!(h.insert_batch(&items, 1).added, 10);
    assert_eq!(
        h.search(&more[3], 1, 64, None)[0].0.as_ref(),
        key(10_003).as_slice()
    );
    // One byte changed, or the end cut off: refused.
    let mut bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{e}"));
    let at = bytes.len() / 2;
    bytes[at] ^= 0x40;
    std::fs::write(&path, &bytes).unwrap_or_else(|e| panic!("{e}"));
    assert!(Graph::load(&path).is_err());
    bytes[at] ^= 0x40;
    std::fs::write(&path, &bytes[..bytes.len() - 5]).unwrap_or_else(|e| panic!("{e}"));
    assert!(Graph::load(&path).is_err());
    assert!(Graph::load(&dir.join("none")).is_err());
    // A node count the file can't hold (a damaged header) is refused
    // before anything is allocated for it.
    let mut bytes2 = bytes.clone();
    bytes2[25..33].copy_from_slice(&(u64::from(u32::MAX) - 1).to_le_bytes());
    std::fs::write(&path, &bytes2).unwrap_or_else(|e| panic!("{e}"));
    assert!(Graph::load(&path).is_err());
    // An empty graph saves and loads.
    let e = Graph::new(Params::new(8, Metric::Euclidean));
    e.save(&path, b"").unwrap_or_else(|e| panic!("{e}"));
    let (e2, _) = Graph::load(&path).unwrap_or_else(|e| panic!("{e}"));
    assert!(e2.is_empty() && e2.search(&[0.0; 8], 3, 10, None).is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn copies_search_alike_and_huge_values_keep_their_order() {
    let vs = data(1_000, 16, 8, 61);
    let g = build(&vs, Metric::Euclidean, 2);
    let c = g.snapshot();
    for q in data(5, 16, 8, 62) {
        assert_eq!(g.search(&q, 10, 64, None), c.search(&q, 10, 64, None));
    }
    // Distances past f32's range still order the vectors.
    let mut h = Graph::new(Params::new(2, Metric::Euclidean));
    let far = [
        (key(1), [1e30f32, 0.0]),
        (key(2), [3e30, 0.0]),
        (key(3), [-2e30, 0.0]),
    ];
    let items: Vec<(Vec<u8>, &[f32])> =
        far.iter().map(|(k, v)| (k.clone(), v.as_slice())).collect();
    h.insert_batch(&items, 1);
    let got = h.search(&[0.9e30, 0.0], 3, 10, None);
    assert_eq!(got[0].0.as_ref(), key(1).as_slice());
}

#[test]
fn memory_is_about_the_vectors_and_links() {
    let vs = data(3_000, 384, 20, 41);
    let g = build(&vs, Metric::Cosine, 4);
    let per = g.bytes() as f64 / 3_000.0;
    // 1,536 bytes of vector, ~32 links of 4 bytes, keys and the map.
    assert!((1_536.0..2_400.0).contains(&per), "{per} bytes per node");
}

/// Latency and recall at size, release build only:
/// `SPRIG_HNSW_N=100000 cargo test -p sprig-vector --release -- --ignored hnsw::tests::at_size --nocapture`.
#[test]
#[ignore = "a benchmark: run it in a release build with SPRIG_HNSW_N set"]
#[allow(clippy::too_many_lines)] // one benchmark: build, latency, recall, save while searching
fn at_size() {
    let n: usize = std::env::var("SPRIG_HNSW_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let dims: usize = std::env::var("SPRIG_HNSW_DIMS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(384);
    let threads: usize = std::env::var("SPRIG_HNSW_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let metric = Metric::Cosine;
    let hard = std::env::var("SPRIG_HNSW_DATA").is_ok_and(|v| v == "gauss");
    let (vs, qs) = if hard {
        // Isotropic clusters in every dimension, queries from other centres:
        // the hardest case (no structure for a graph to use).
        (data(n, dims, 200, 51), data(200, dims, 200, 52))
    } else {
        (
            embeddings(n, dims, 200, 7, 51),
            embeddings(200, dims, 200, 7, 52),
        )
    };
    let t = std::time::Instant::now();
    let g = build(&vs, metric, threads);
    let build_s = t.elapsed().as_secs_f64();
    let lat = |k: usize, ef: usize| {
        let mut ms: Vec<f64> = qs
            .iter()
            .map(|q| {
                let t = std::time::Instant::now();
                let h = g.search(q, k, ef, None);
                assert!(h.len() == k.min(n));
                t.elapsed().as_secs_f64() * 1e3
            })
            .collect();
        ms.sort_by(f64::total_cmp);
        (ms[ms.len() / 2], ms[ms.len() * 95 / 100], ms[ms.len() - 1])
    };
    let (p50_10, p95_10, _) = lat(10, 64);
    let (p50, p95, max) = lat(1_000, 1_000);
    let live = live_of(&vs);
    let few: Vec<Vec<f32>> = qs.iter().take(30).cloned().collect();
    let sweep: Vec<String> = [64usize, 128, 256]
        .iter()
        .map(|&ef| {
            format!(
                "ef{ef}={:.3}",
                recall(&g, metric, &live, &few, 10, ef, None)
            )
        })
        .collect();
    let r10 = recall(&g, metric, &live, &few, 10, 64, None);
    let r1000 = recall(&g, metric, &live, &few[..10], 1_000, 1_000, None);
    let keep = |k: &[u8]| k[3].is_multiple_of(10);
    let rf = recall(&g, metric, &live, &few, 10, 64, Some(&keep));
    let dir = std::env::temp_dir().join(format!("sprig-hnsw-size-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("graph.bin");
    // A save while searches run: the worker is held only for the copy
    // (`snapshot`), the file is written from the copy; the searches' worst
    // latency during it against their worst before.
    let lock = std::sync::RwLock::new(g);
    let stop = std::sync::atomic::AtomicBool::new(false);
    let probe = |secs: f64| {
        let mut worst = 0.0f64;
        let t0 = std::time::Instant::now();
        let mut i = 0;
        while t0.elapsed().as_secs_f64() < secs && !stop.load(std::sync::atomic::Ordering::Relaxed)
        {
            let q = &qs[i % qs.len()];
            let t = std::time::Instant::now();
            let _ = lock
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .search(q, 10, 128, None);
            worst = worst.max(t.elapsed().as_secs_f64() * 1e3);
            i += 1;
        }
        worst
    };
    let (base_max, during_max, snap_s, save_s) = std::thread::scope(|sc| {
        let base_max = probe(2.0);
        let during = sc.spawn(|| probe(600.0));
        let t = std::time::Instant::now();
        let copy = lock
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .snapshot();
        let snap_s = t.elapsed().as_secs_f64();
        let t = std::time::Instant::now();
        copy.save(&path, b"").unwrap_or_else(|e| panic!("{e}"));
        let save_s = t.elapsed().as_secs_f64();
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let during_max = during.join().unwrap_or(f64::NAN);
        (base_max, during_max, snap_s, save_s)
    });
    let g = lock
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    println!(
        "HNSW save-while-searching n={n}: copy {snap_s:.2} s (the worker's only wait), file {save_s:.1} s; \
         search worst {base_max:.2} ms before, {during_max:.2} ms during"
    );
    let t = std::time::Instant::now();
    let (h, _) = Graph::load(&path).unwrap_or_else(|e| panic!("{e}"));
    let load_s = t.elapsed().as_secs_f64();
    assert_eq!(h.len(), n);
    let _ = std::fs::remove_dir_all(&dir);
    println!(
        "HNSW n={n} dims={dims} threads={threads} data={}: build {build_s:.1} s ({:.0}/s), {:.0} bytes/node; \
         k=10 ef=64 p50 {p50_10:.2} ms p95 {p95_10:.2} ms recall@10 {r10:.3} [{}] (10% filter {rf:.3}); \
         k=1000 ef=1000 p50 {p50:.2} ms p95 {p95:.2} ms max {max:.2} ms recall@1000 {r1000:.3}; \
         save {save_s:.1} s load {load_s:.1} s",
        if hard { "gauss" } else { "embeddings" },
        n as f64 / build_s,
        g.bytes() as f64 / n as f64,
        sweep.join(" ")
    );
}
