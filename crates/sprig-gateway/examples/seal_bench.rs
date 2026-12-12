//! A/B of encryption at rest on the files sealed by SE2070–SE2074: stream
//! appends and reads (segments: through the plaintext cache, SE2077, and
//! with it off), a full-text index build and queries, and a
//! disk vector index's searches with the default page cache and with a
//! small one (block reads).
//!
//! ```sh
//! seal_bench <dir>                         # encrypted (a new engine directory)
//! SPRIGDB_ENCRYPTION=off seal_bench <dir>  # plain
//! ```
//!
//! Prints one line: `sealed=<bool> append_mbs=.. read_mbs=.. cold_mbs=..
//! ft_build_s=.. ft_qps=.. vec_qps=.. vec_miss_qps=..`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    clippy::many_single_char_names,
    clippy::cast_precision_loss,
    clippy::too_many_lines,
    missing_docs
)]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sprig_engine::log::SyncMode;
use sprig_engine::{Engine, EngineConfig, StoreKind};
use sprig_search::ftindex::{FtStore, MIN_WRITER_BYTES};
use sprig_search::innodb::{Analyzer, LowerFold, Rules, Tok, parse_natural, rank};
use sprig_streams::seg::part::PartKey;
use sprig_streams::seg::testing::batch_bytes;
use sprig_streams::seg::{SegConfig, SegLog};
use sprig_vector::Metric;
use sprig_vector::disk::{BuildOpts, DiskIndex, Items, OpenOpts};
use sprig_vector::vamana::VecSource;

struct Vecs {
    dims: usize,
    v: Vec<f32>,
}

impl VecSource for Vecs {
    fn dims(&self) -> usize {
        self.dims
    }
    fn len(&self) -> usize {
        self.v.len() / self.dims
    }
    fn get(&self, i: usize, out: &mut [f32]) {
        out.copy_from_slice(&self.v[i * self.dims..(i + 1) * self.dims]);
    }
}

impl Items for Vecs {
    fn key(&self, i: usize) -> Vec<u8> {
        (i as u64).to_be_bytes().to_vec()
    }
    fn max_key(&self) -> usize {
        8
    }
}

fn rand_vecs(n: usize, dims: usize) -> Vec<f32> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..n * dims)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 40) as f32 / (1u64 << 24) as f32
        })
        .collect()
}

fn toks(a: &Analyzer, t: &str) -> Vec<Tok> {
    let mut v = Vec::new();
    a.tokens(t, 0, &mut v);
    v
}

/// Reads one partition from its start to its end in 1 MiB reads; returns
/// the bytes read.
fn read_part(l: &SegLog, k: PartKey) -> usize {
    let b = l.bounds(k);
    let mut at = b.log_start;
    let mut read = 0usize;
    while at < b.high_watermark {
        let (_, bytes) = l.read(k, at, 1 << 20).ok().unwrap();
        if bytes.is_empty() {
            break;
        }
        read += bytes.len();
        let mut pos = 0;
        while let Some(h) = sprig_streams::seg::batch::Head::parse(&bytes[pos..]) {
            at = h.next_offset();
            pos += h.total;
            if pos >= bytes.len() {
                break;
            }
        }
    }
    read
}

fn main() {
    let dir = std::env::args().nth(1).expect("usage: seal_bench <dir>");
    let root = Path::new(&dir);
    let _ = std::fs::remove_dir_all(root);
    let mut c = EngineConfig::new(root.join("engine"));
    c.store = StoreKind::Rocks;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 512;
    let e = Engine::open(c).unwrap();
    let sealed = e.keyring().is_some();

    // Streams: 40 MiB of 16 KiB batches over 4 partitions, then read back.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let l = SegLog::open(
        &e,
        root.join("engine").join("streams"),
        SegConfig::default(),
    )
    .unwrap();
    let batch = batch_bytes(16, 1_000, 1_000);
    let n = (40 << 20) / batch.len();
    let key = |p: u32| PartKey {
        tenant: 5,
        stream: 1,
        partition: p,
    };
    let t = Instant::now();
    rt.block_on(async {
        let mut pending = Vec::new();
        for i in 0..n {
            let k = key(u32::try_from(i % 4).unwrap());
            pending.push(l.append(k, &batch, Duration::from_secs(30)));
            if pending.len() == 64 {
                for p in pending.drain(..) {
                    p.await.unwrap();
                }
            }
        }
        for p in pending {
            p.await.unwrap();
        }
    });
    l.flush().unwrap();
    let append_mbs = (n * batch.len()) as f64 / t.elapsed().as_secs_f64() / 1e6;
    let read_all = |l: &SegLog, passes: usize| {
        let mut read = 0usize;
        for _ in 0..passes {
            for p in 0..4 {
                read += read_part(l, key(p));
            }
        }
        read
    };
    let t = Instant::now();
    let read = read_all(&l, 3);
    let read_mbs = read as f64 / t.elapsed().as_secs_f64() / 1e6;
    // Cold: the plaintext cache off, every read decrypts (as before SE2077).
    let cap = sprig_engine::crypt::plain_cache::capacity();
    sprig_engine::crypt::plain_cache::set_capacity(0);
    let t = Instant::now();
    let read = read_all(&l, 1);
    let cold_mbs = read as f64 / t.elapsed().as_secs_f64() / 1e6;
    sprig_engine::crypt::plain_cache::set_capacity(cap);
    drop(l);

    // Full text: 30,000 rows, then 3,000 natural-language queries.
    let a = Analyzer::new(Rules::default(), Arc::new(LowerFold));
    let ft_dir = root
        .join("engine")
        .join("idx")
        .join("u5")
        .join("t1")
        .join("k1-g1");
    let t = Instant::now();
    let st = FtStore::open(Some(&ft_dir), MIN_WRITER_BYTES).unwrap();
    for i in 0..30_000u32 {
        let text = format!(
            "row{} word{} term{} common text about databases and search {}",
            i % 1000,
            i % 37,
            i % 101,
            i
        );
        let k = i.to_be_bytes();
        st.upsert(&k, &k, u64::from(i) + 2, toks(&a, &text))
            .unwrap();
    }
    st.commit(1).unwrap();
    let ft_build_s = t.elapsed().as_secs_f64();
    drop(st);
    let st = FtStore::open(Some(&ft_dir), MIN_WRITER_BYTES).unwrap();
    let t = Instant::now();
    let mut hits = 0usize;
    for i in 0..3_000u32 {
        let snap = st.snapshot();
        let q = parse_natural(&format!("word{} term{}", i % 37, i % 101), &a);
        hits += snap.hits(&rank(&q, &snap)).len();
    }
    let ft_qps = 3_000.0 / t.elapsed().as_secs_f64();
    assert!(hits > 0);
    drop(st);

    // Vectors: 40,000 x 32, searched with a 1 MiB page cache.
    let dims = 32;
    let v = Vecs {
        dims,
        v: rand_vecs(40_000, dims),
    };
    let vdir = root
        .join("engine")
        .join("vidx")
        .join("u5")
        .join("v1")
        .join("c1-g1");
    std::fs::create_dir_all(&vdir).unwrap();
    let path = vdir.join("base-g1.vg");
    let mut o = BuildOpts::new(Metric::Euclidean);
    o.graph.threads = 4;
    sprig_vector::disk::build(&v, &path, &o, None).unwrap();
    let qs = rand_vecs(2_000, dims);
    let qps = |cache: u64| {
        let ix = DiskIndex::open(
            &path,
            &OpenOpts {
                cache,
                ..OpenOpts::default()
            },
        )
        .unwrap();
        let t = Instant::now();
        for q in qs.chunks(dims) {
            let _ = ix.search(q, 10, 64, None).unwrap();
        }
        2_000.0 / t.elapsed().as_secs_f64()
    };
    // The default page cache (it holds plaintext), then a 1 MiB one that
    // misses on most block reads (each miss decrypts a block).
    let vec_qps = qps(sprig_vector::disk::DEFAULT_CACHE);
    let vec_miss_qps = qps(1 << 20);
    println!(
        "sealed={sealed} append_mbs={append_mbs:.1} read_mbs={read_mbs:.1} cold_mbs={cold_mbs:.1} ft_build_s={ft_build_s:.3} ft_qps={ft_qps:.0} vec_qps={vec_qps:.0} vec_miss_qps={vec_miss_qps:.0}"
    );
    drop(e);
    let _ = std::fs::remove_dir_all(root);
}
