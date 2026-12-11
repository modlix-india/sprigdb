//! The disk index against exact search, its file format and recovery, and
//! a build killed with SIGKILL half way.

use super::*;
use crate::brute;
use crate::memgov::Elastic;

/// Clustered vectors (a structure a graph can use) with 8-byte keys.
struct Data {
    dims: usize,
    v: Vec<f32>,
}

impl Data {
    fn new(n: usize, dims: usize, seed: u64) -> Self {
        Self {
            dims,
            v: crate::vamana::tests::data(n, dims, seed),
        }
    }

    fn row(&self, i: usize) -> &[f32] {
        &self.v[i * self.dims..(i + 1) * self.dims]
    }
}

fn key(i: usize) -> Vec<u8> {
    (i as u64).to_be_bytes().to_vec()
}

impl VecSource for Data {
    fn dims(&self) -> usize {
        self.dims
    }
    fn len(&self) -> usize {
        self.v.len() / self.dims
    }
    fn get(&self, i: usize, out: &mut [f32]) {
        out.copy_from_slice(self.row(i));
    }
}

impl Items for Data {
    fn key(&self, i: usize) -> Vec<u8> {
        key(i)
    }
    fn max_key(&self) -> usize {
        8
    }
}

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sprig-disk-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn opts(metric: Metric) -> BuildOpts {
    let mut o = BuildOpts::new(metric);
    o.graph = vamana::Params {
        r: 24,
        l: 64,
        alpha: 1.2,
        passes: 2,
        threads: 4,
    };
    o.codes = vec![CodeKind::Pq, CodeKind::Int8, CodeKind::Binary];
    o.pq_m = 8;
    o.meta = b"covers 42".to_vec();
    o
}

fn truth(
    d: &Data,
    metric: Metric,
    q: &[f32],
    k: usize,
    skip: &dyn Fn(usize) -> bool,
) -> Vec<Vec<u8>> {
    let items: Vec<(Vec<u8>, &[f32])> = (0..d.len())
        .filter(|i| !skip(*i))
        .map(|i| (key(i), d.row(i)))
        .collect();
    brute::top_k(metric, q, items.iter().map(|(k, v)| (k.as_slice(), *v)), k)
        .into_iter()
        .map(|x| x.0)
        .collect()
}

fn recall(ix: &DiskIndex, d: &Data, qs: &Data, metric: Metric, k: usize, ef: usize) -> f64 {
    let mut r = 0.0;
    for qi in 0..qs.len() {
        let q = qs.row(qi);
        let t = truth(d, metric, q, k, &|_| false);
        let got: Vec<Vec<u8>> = ix
            .search(q, k, ef, None)
            .unwrap()
            .into_iter()
            .map(|x| x.0.to_vec())
            .collect();
        r += brute::recall(&t, &got);
    }
    r / qs.len() as f64
}

#[test]
fn every_code_kind_and_mode_finds_the_neighbours_with_exact_distances() {
    let (n, dims) = (6_000, 32);
    let d = Data::new(n, dims, 3);
    let qs = Data::new(40, dims, 91);
    for metric in [Metric::Euclidean, Metric::Cosine] {
        let dd = dir("modes");
        let path = dd.join("base.vg");
        let st = build(&d, &path, &opts(metric), None).unwrap();
        assert_eq!(st.n, n);
        assert!(st.mean_degree > 4.0, "{st:?}");
        for kind in [CodeKind::Pq, CodeKind::Int8, CodeKind::Binary] {
            for resident in [false, true] {
                let ix = DiskIndex::open(
                    &path,
                    &OpenOpts {
                        codes: kind,
                        resident,
                        cache: 1 << 20,
                    },
                )
                .unwrap();
                assert_eq!(ix.meta(), b"covers 42");
                assert_eq!(ix.is_resident(), resident);
                let r = recall(&ix, &d, &qs, metric, 10, 64);
                let min = if kind == CodeKind::Binary && resident {
                    0.85
                } else {
                    0.93
                };
                assert!(
                    r >= min,
                    "{metric:?} {} resident={resident}: recall {r}",
                    kind.name()
                );
                // Distances are exact.
                let q = qs.row(0);
                for (k, dist) in ix.search(q, 5, 64, None).unwrap() {
                    let i = u64::from_be_bytes(k[..8].try_into().unwrap()) as usize;
                    let e = brute::distance(metric, q, d.row(i)) as f32;
                    assert!((dist - e).abs() <= 1e-4 * e.abs().max(1.0), "{dist} vs {e}");
                }
                // A filter: only even keys come back.
                let even = |k: &[u8]| k[7].is_multiple_of(2);
                let got = ix.search(q, 10, 128, Some(&even)).unwrap();
                assert!(!got.is_empty() && got.iter().all(|x| x.0[7].is_multiple_of(2)));
                // Page reads are bounded.
                let mut s = SearchStats::default();
                let mut o = SearchOpts::new(10, 64);
                o.max_reads = 40;
                ix.search_with(q, 10, &o, None, &mut s).unwrap();
                assert!(s.records <= 40, "{s:?}");
            }
        }
    }
}

#[test]
fn changes_go_to_the_delta_and_survive_a_state_save_and_a_rebuild() {
    let (n, dims) = (3_000, 16);
    let d = Data::new(n, dims, 5);
    let dd = dir("delta");
    let path = dd.join("base.vg");
    build(&d, &path, &opts(Metric::Euclidean), None).unwrap();
    let mut ix = DiskIndex::open(&path, &OpenOpts::default()).unwrap();
    assert_eq!(ix.len(), n);
    // The same vector again costs nothing.
    let same = ix.insert_batch(&[(key(7), d.row(7))], 1).unwrap();
    assert_eq!((same.same, same.added), (1, 0));
    // A new key, a changed key, a removed key.
    let far: Vec<f32> = vec![50.0; dims];
    let moved: Vec<f32> = vec![-50.0; dims];
    let got = ix
        .insert_batch(
            &[(key(n + 1), far.as_slice()), (key(3), moved.as_slice())],
            1,
        )
        .unwrap();
    assert_eq!(got.added, 2);
    assert!(ix.remove(&key(10)).unwrap());
    assert!(!ix.remove(&key(10)).unwrap());
    assert!(!ix.contains(&key(10)).unwrap());
    assert!(ix.contains(&key(3)).unwrap() && ix.contains(&key(n + 1)).unwrap());
    assert_eq!(ix.len(), n);
    let top = |ix: &DiskIndex, q: &[f32]| ix.search(q, 1, 64, None).unwrap()[0].0.to_vec();
    assert_eq!(top(&ix, &far), key(n + 1));
    assert_eq!(top(&ix, &moved), key(3));
    // Key 10 never comes back; key 3's old vector neither.
    let near10 = ix.search(d.row(10), 20, 64, None).unwrap();
    assert!(near10.iter().all(|x| x.0.as_ref() != key(10).as_slice()));
    let near3 = ix.search(d.row(3), 5, 64, None).unwrap();
    assert!(near3.iter().all(|x| x.0.as_ref() != key(3).as_slice()));
    // Save and reopen.
    let sp = dd.join("state.bin");
    ix.state().save(&sp, b"log 99").unwrap();
    let mut again = DiskIndex::open(&path, &OpenOpts::default()).unwrap();
    assert_eq!(again.load_state(&sp).unwrap(), b"log 99");
    assert_eq!((again.len(), again.dead()), (ix.len(), ix.dead()));
    assert_eq!(top(&again, &far), key(n + 1));
    // A rebuild has every live key and none of the dead.
    let p2 = dd.join("base-g2.vg");
    let st = again.rebuild(&p2, &opts(Metric::Euclidean), None).unwrap();
    assert_eq!(st.n, n);
    let g2 = DiskIndex::open(&p2, &OpenOpts::default()).unwrap();
    assert_eq!(g2.len(), n);
    assert_eq!(g2.delta_len(), 0);
    assert_eq!(top(&g2, &far), key(n + 1));
    assert!(!g2.contains(&key(10)).unwrap());
    // The old state is refused by the new generation.
    let mut g2m = DiskIndex::open(&p2, &OpenOpts::default()).unwrap();
    assert!(g2m.load_state(&sp).is_err());
}

#[test]
fn damage_is_found_and_refused() {
    let (n, dims) = (2_000, 16);
    let d = Data::new(n, dims, 8);
    let dd = dir("damage");
    let path = dd.join("base.vg");
    build(&d, &path, &opts(Metric::Euclidean), None).unwrap();
    let good = std::fs::read(&path).unwrap();
    let write = |b: &[u8]| std::fs::write(&path, b).unwrap();
    let open = || DiskIndex::open(&path, &OpenOpts::default());
    // The header.
    let mut b = good.clone();
    b[20] ^= 1;
    write(&b);
    assert!(open().unwrap_err().to_string().contains("header"));
    // Cut short.
    write(&good[..good.len() - 100]);
    assert!(open().is_err());
    write(&good[..BLOCK * 3]);
    assert!(open().is_err());
    // A codes section.
    let h = Header::decode(&good[..BLOCK], good.len() as u64).unwrap();
    let sec = h.section(SEC_CODES, CodeKind::Pq as u8).unwrap();
    let mut b = good.clone();
    b[(sec.off + sec.len / 2) as usize] ^= 0x40;
    write(&b);
    assert!(open().unwrap_err().to_string().contains("codes"));
    // A node block: the search that reads it fails, the open doesn't.
    let mut b = good.clone();
    b[BLOCK + 100] ^= 0x10;
    write(&b);
    let ix = open().unwrap();
    let mut failed = false;
    for i in 0..50 {
        if ix.search(d.row(i), 10, 64, None).is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed, "the damaged first block was never reported");
    // The good file opens again.
    write(&good);
    assert_eq!(open().unwrap().len(), n);
    // A state file cut short is refused.
    let ix = open().unwrap();
    let sp = dd.join("state.bin");
    ix.state().save(&sp, b"").unwrap();
    let s = std::fs::read(&sp).unwrap();
    std::fs::write(&sp, &s[..s.len() - 9]).unwrap();
    let mut ix = open().unwrap();
    assert!(ix.load_state(&sp).is_err());
}

#[test]
fn resident_and_cache_follow_the_governor() {
    let (n, dims) = (2_000, 16);
    let d = Data::new(n, dims, 4);
    let dd = dir("elastic");
    let path = dd.join("base.vg");
    build(&d, &path, &opts(Metric::Euclidean), None).unwrap();
    let ix = DiskIndex::open(
        &path,
        &OpenOpts {
            codes: CodeKind::Int8,
            resident: true,
            cache: 1 << 20,
        },
    )
    .unwrap();
    let s = Arc::clone(ix.shared());
    let u = s.usage();
    assert!(u.resident > 0 && u.promote == 0);
    for i in 0..20 {
        ix.search(d.row(i), 10, 64, None).unwrap();
    }
    assert!(ix.cache().bytes() > 0);
    // Paged out and back: answers are the same.
    let before = ix.search(d.row(5), 10, 64, None).unwrap();
    assert!(s.set_resident(false));
    assert!(!ix.is_resident());
    assert!(s.usage().promote > 0);
    let paged = ix.search(d.row(5), 10, 64, None).unwrap();
    assert_eq!(before[0].0, paged[0].0);
    assert!(s.set_resident(true));
    s.set_cache(0);
    assert_eq!(ix.cache().bytes(), 0);
    let after = ix.search(d.row(5), 10, 64, None).unwrap();
    assert_eq!(before, after);
}

/// The child side of the kill test: builds a large file until killed.
#[test]
fn kill_child_build() {
    let Ok(p) = std::env::var("SPRIG_DISK_KILL_CHILD") else {
        return;
    };
    SLOW_WRITE.store(true, Ordering::Relaxed);
    let d = Data::new(60_000, 64, 1);
    let mut o = opts(Metric::Euclidean);
    o.graph.threads = 2;
    let _ = build(&d, Path::new(&p), &o, None);
}

#[test]
fn kill_9_during_a_build_leaves_the_old_file() {
    let dd = dir("kill");
    let path = dd.join("base.vg");
    let small = Data::new(500, 64, 2);
    build(&small, &path, &opts(Metric::Euclidean), None).unwrap();
    let old = std::fs::read(&path).unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut child = std::process::Command::new(exe)
        .args([
            "--exact",
            "disk::tests::kill_child_build",
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env("SPRIG_DISK_KILL_CHILD", &path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    // Kill once the temporary file is being written, or after a while.
    let tmp = path.with_extension("tmp");
    let t = Instant::now();
    while t.elapsed() < std::time::Duration::from_secs(60) {
        if std::fs::metadata(&tmp).is_ok_and(|m| m.len() > 0) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    child.kill().unwrap(); // SIGKILL
    let status = child.wait().unwrap();
    assert!(!status.success());
    // The index's name still holds the old, complete file.
    assert_eq!(std::fs::read(&path).unwrap(), old);
    let ix = DiskIndex::open(&path, &OpenOpts::default()).unwrap();
    assert_eq!(ix.len(), 500);
    // The next build clears the leftover.
    build(&small, &path, &opts(Metric::Euclidean), None).unwrap();
    assert!(!tmp.exists());
}

/// A node that grants hot blocks up to a limit and never links.
#[derive(Debug, Default)]
struct Tight {
    hot: std::sync::atomic::AtomicU64,
    compressed: std::sync::atomic::AtomicU64,
}

impl crate::memgov::IndexMemory for Tight {
    fn request(&self, bytes: u64, prio: crate::memgov::Priority) -> bool {
        use crate::memgov::Priority;
        match prio {
            Priority::HotBlocks => {
                let now = self.hot.load(Ordering::SeqCst);
                if now + bytes > 2 * cache::STEP {
                    return false;
                }
                self.hot.fetch_add(bytes, Ordering::SeqCst);
                true
            }
            Priority::Links => false,
            Priority::Compressed => {
                self.compressed.fetch_add(bytes, Ordering::SeqCst);
                true
            }
        }
    }
    fn release(&self, bytes: u64, prio: crate::memgov::Priority) {
        use crate::memgov::Priority;
        match prio {
            Priority::HotBlocks => {
                self.hot.fetch_sub(bytes, Ordering::SeqCst);
            }
            Priority::Compressed => {
                self.compressed.fetch_sub(bytes, Ordering::SeqCst);
            }
            Priority::Links => {}
        }
    }
}

#[test]
fn memory_comes_from_the_node_and_goes_back() {
    let (n, dims) = (20_000, 64);
    let d = Data::new(n, dims, 6);
    let dd = dir("memory");
    let path = dd.join("base.vg");
    build(&d, &path, &opts(Metric::Euclidean), None).unwrap();
    let node = Arc::new(Tight::default());
    {
        let ix = DiskIndex::open(
            &path,
            &OpenOpts {
                codes: CodeKind::Pq,
                resident: false,
                cache: 1 << 30,
            },
        )
        .unwrap();
        ix.set_memory(Arc::clone(&node) as Arc<dyn crate::memgov::IndexMemory>);
        let c0 = node.compressed.load(Ordering::SeqCst);
        assert!(c0 > 0);
        // Pinned blocks are charged with the codes, and given back.
        let pinned = ix.pin_hops(2, 1 << 20).unwrap();
        assert!(pinned > 0);
        assert_eq!(node.compressed.load(Ordering::SeqCst), c0 + pinned);
        assert_eq!(ix.pin_hops(1, 1 << 20).unwrap(), ix.pinned_bytes());
        assert_eq!(
            node.compressed.load(Ordering::SeqCst),
            c0 + ix.pinned_bytes()
        );
        // The node grants no links: the index stays paged.
        assert!(!ix.set_resident(true));
        assert!(!ix.is_resident());
        // The cache keeps to what was granted though its limit is 1 GB.
        for i in 0..2_000 {
            ix.search(d.row(i * 7 % n), 10, 64, None).unwrap();
        }
        assert!(
            ix.cache().bytes() <= 2 * cache::STEP,
            "{}",
            ix.cache().bytes()
        );
        assert!(node.hot.load(Ordering::SeqCst) <= 2 * cache::STEP);
        assert!(ix.cache().stats().reads > 0);
        // A lower limit gives the memory back.
        ix.shared().set_cache(cache::STEP / 2);
        assert!(node.hot.load(Ordering::SeqCst) <= cache::STEP / 2);
    }
    // Dropped: everything back.
    assert_eq!(node.compressed.load(Ordering::SeqCst), 0);
    assert_eq!(node.hot.load(Ordering::SeqCst), 0);
}

#[test]
fn recall_holds_after_many_changes() {
    // A tenth of the rows get new vectors, a twentieth go: the answers over
    // the file, its dead marks and the delta match exact search.
    let (n, dims) = (8_000, 32);
    let d = Data::new(n, dims, 12);
    let fresh = Data::new(n / 10, dims, 13);
    let dd = dir("churn");
    let path = dd.join("base.vg");
    let mut o = opts(Metric::Euclidean);
    o.pq_m = 0;
    build(&d, &path, &o, None).unwrap();
    let mut ix = DiskIndex::open(&path, &OpenOpts::default()).unwrap();
    let mut model: std::collections::BTreeMap<usize, Vec<f32>> =
        (0..n).map(|i| (i, d.row(i).to_vec())).collect();
    let keys: Vec<Vec<u8>> = (0..n / 10).map(|i| key(i * 10)).collect();
    let items: Vec<(&[u8], &[f32])> = keys
        .iter()
        .zip(0..)
        .map(|(k, j)| (k.as_slice(), fresh.row(j)))
        .collect();
    ix.insert_batch(&items, 2).unwrap();
    for (j, i) in (0..n / 10).map(|j| (j, j * 10)) {
        model.insert(i, fresh.row(j).to_vec());
    }
    for i in (5..n).step_by(20) {
        assert!(ix.remove(&key(i)).unwrap());
        model.remove(&i);
    }
    let qs = Data::new(40, dims, 14);
    let mut r = 0.0;
    for qi in 0..qs.len() {
        let q = qs.row(qi);
        let items: Vec<(Vec<u8>, &[f32])> =
            model.iter().map(|(i, v)| (key(*i), v.as_slice())).collect();
        let t: Vec<Vec<u8>> = brute::top_k(
            Metric::Euclidean,
            q,
            items.iter().map(|(k, v)| (k.as_slice(), *v)),
            10,
        )
        .into_iter()
        .map(|x| x.0)
        .collect();
        let got: Vec<Vec<u8>> = ix
            .search(q, 10, 128, None)
            .unwrap()
            .into_iter()
            .map(|x| x.0.to_vec())
            .collect();
        r += brute::recall(&t, &got);
    }
    let r = r / qs.len() as f64;
    assert!(r >= 0.95, "recall after changes {r}");
    // No key is live twice (the file's node and the delta's).
    let live = ix.live_keys().unwrap();
    let uniq: std::collections::HashSet<&[u8]> = live.iter().map(AsRef::as_ref).collect();
    assert_eq!(uniq.len(), live.len(), "a key is live twice");
    assert_eq!(live.len(), model.len());
    // A new generation from them answers as well, with one node per key.
    let p2 = dd.join("base-g2.vg");
    ix.rebuild(&p2, &o, None).unwrap();
    let g2 = DiskIndex::open(&p2, &OpenOpts::default()).unwrap();
    assert_eq!(g2.len(), model.len());
    let mut r2 = 0.0;
    for qi in 0..qs.len() {
        let q = qs.row(qi);
        let items: Vec<(Vec<u8>, &[f32])> =
            model.iter().map(|(i, v)| (key(*i), v.as_slice())).collect();
        let t: Vec<Vec<u8>> = brute::top_k(
            Metric::Euclidean,
            q,
            items.iter().map(|(k, v)| (k.as_slice(), *v)),
            10,
        )
        .into_iter()
        .map(|x| x.0)
        .collect();
        let got: Vec<Vec<u8>> = g2
            .search(q, 10, 128, None)
            .unwrap()
            .into_iter()
            .map(|x| x.0.to_vec())
            .collect();
        r2 += brute::recall(&t, &got);
    }
    let r2 = r2 / qs.len() as f64;
    assert!(r2 >= 0.95, "recall after a rebuild {r2}");
}

#[test]
fn pinned_hops_entries_and_pipelined_reads_keep_the_answers() {
    // One record a block (as at 768 dimensions), so every hop is a read.
    let (n, dims) = (3_000, 900);
    let d = Data::new(n, dims, 11);
    let qs = Data::new(40, dims, 12);
    let dd = dir("pin");
    let path = dd.join("base.vg");
    let mut o = opts(Metric::Euclidean);
    o.codes = vec![CodeKind::Pq];
    o.pq_m = 64;
    build(&d, &path, &o, None).unwrap();
    let ix = DiskIndex::open(&path, &OpenOpts::default()).unwrap();
    assert_eq!(ix.shared().h.per_unit, 1);
    // A step at a time, so the walk doesn't depend on which read lands first.
    let mut step = SearchOpts::new(10, 64);
    step.pipeline = false;
    let walk = |q: &[f32], st: &mut SearchStats| ix.search_with(q, 10, &step, None, st).unwrap();
    let plain: Vec<_> = (0..qs.len())
        .map(|i| walk(qs.row(i), &mut SearchStats::default()))
        .collect();
    let r0 = recall(&ix, &d, &qs, Metric::Euclidean, 10, 64);
    assert!(r0 >= 0.9, "recall {r0}");

    // Pinning changes where blocks come from, never the answers.
    let min = ix.min_bytes();
    let bytes = ix.pin_hops(2, 1 << 30).unwrap();
    assert!(bytes >= 4096 * 10, "{bytes}");
    assert_eq!(ix.pinned_bytes(), bytes);
    assert_eq!(ix.min_bytes(), min + bytes as usize);
    ix.cache().clear();
    let mut st = SearchStats::default();
    assert_eq!(walk(qs.row(0), &mut st), plain[0]);
    assert!(st.pinned >= 1, "{st:?}");
    for (i, p) in plain.iter().enumerate() {
        assert_eq!(&walk(qs.row(i), &mut SearchStats::default()), p);
    }
    // Only a few MB: the hops are capped.
    assert!(ix.pin_hops(3, 64 * 4096).unwrap() <= 64 * 4096);
    assert_eq!(ix.pin_hops(0, 1 << 30).unwrap(), 0);
    assert_eq!(ix.min_bytes(), min);

    // Reads kept in flight (the default; forced on here: the OS has this
    // file cached, so reads would otherwise go a step at a time).
    let mut so = SearchOpts::new(10, 64);
    assert!(so.pipeline && so.beam == 16);
    // The beam is a quarter of the list, 4 to 16.
    assert_eq!(SearchOpts::new(10, 10).beam, 4);
    assert_eq!(SearchOpts::new(10, 40).beam, 10);
    assert_eq!(SearchOpts::new(1000, 1000).beam, 16);
    so.beam = 8;
    let mut r = 0.0;
    for i in 0..qs.len() {
        ix.cache().clear();
        ix.shared().read_ns.store(u64::MAX / 4, Ordering::Relaxed);
        let mut st = SearchStats::default();
        let got = ix.search_with(qs.row(i), 10, &so, None, &mut st).unwrap();
        assert!(st.reads > 0 && st.records <= 2 * 64 + 64, "{st:?}");
        let t = truth(&d, Metric::Euclidean, qs.row(i), 10, &|_| false);
        let got: Vec<Vec<u8>> = got.into_iter().map(|x| x.0.to_vec()).collect();
        r += brute::recall(&t, &got);
    }
    let r1 = r / qs.len() as f64;
    assert!(r1 >= r0 - 0.03, "pipelined {r1} against {r0}");
    so.max_reads = 30;
    ix.shared().read_ns.store(u64::MAX / 4, Ordering::Relaxed);
    let mut st = SearchStats::default();
    ix.search_with(qs.row(1), 10, &so, None, &mut st).unwrap();
    assert!(st.records <= 30, "{st:?}");

    // Walks that also start from a spread sample.
    let e = ix.spread(64);
    assert_eq!(e.len(), 64);
    assert!(e.windows(2).all(|w| w[0] < w[1]) && u64::from(e[63]) < n as u64);
    ix.set_entries(&e);
    let r2 = recall(&ix, &d, &qs, Metric::Euclidean, 10, 64);
    assert!(r2 >= r0 - 0.03, "entries {r2} against {r0}");
    let _ = std::fs::remove_dir_all(&dd);
}

/// Under a directory registered with the seal seam (SE2073) every file of
/// the index goes through it: the generation file, the state and the
/// delta graph hold no key or vector bytes in the clear, and they read back
/// whole (a stand-in sealer, so no engine keys are needed here).
#[test]
fn files_under_a_sealed_directory_go_through_the_seam() {
    use sprig_common::seal::testing::XorFiles;
    let (n, dims) = (1_500, 8);
    let d = Data::new(n, dims, 9);
    let dd = dir("sealed");
    let _reg = sprig_common::seal::register(&dd, Arc::new(XorFiles(0x5a)));
    let path = dd.join("base.vg");
    build(&d, &path, &opts(Metric::Euclidean), None).unwrap();
    let raw = std::fs::read(&path).unwrap();
    assert_eq!(&raw[..8], b"XORSEAL1");
    assert!(
        !raw.windows(8).any(|w| w == MAGIC),
        "the header's magic in the clear"
    );
    let mut ix = DiskIndex::open(&path, &OpenOpts::default()).unwrap();
    assert_eq!(ix.len(), n);
    let far: Vec<f32> = vec![50.0; dims];
    ix.insert_batch(&[(key(n + 1), far.as_slice())], 1).unwrap();
    let top = |ix: &DiskIndex, q: &[f32]| ix.search(q, 1, 64, None).unwrap()[0].0.to_vec();
    assert_eq!(top(&ix, d.row(77)), key(77));
    let sp = dd.join("state.bin");
    ix.state().save(&sp, b"log 7").unwrap();
    assert_eq!(&std::fs::read(&sp).unwrap()[..8], b"XORSEAL1");
    let mut again = DiskIndex::open(&path, &OpenOpts::default()).unwrap();
    assert_eq!(again.load_state(&sp).unwrap(), b"log 7");
    assert_eq!(top(&again, &far), key(n + 1));
    // Outside the directory, files are plain.
    let other = dir("sealed-not");
    let p2 = other.join("base.vg");
    build(&d, &p2, &opts(Metric::Euclidean), None).unwrap();
    assert_eq!(&std::fs::read(&p2).unwrap()[..8], MAGIC);
    let _ = std::fs::remove_dir_all(&dd);
    let _ = std::fs::remove_dir_all(&other);
}
