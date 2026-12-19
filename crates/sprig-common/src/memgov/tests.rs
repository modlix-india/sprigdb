use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

const MB: u64 = 1 << 20;

#[derive(Default)]
struct Fake {
    used: AtomicU64,
    limit: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    miss_bytes: AtomicU64,
}

impl Fake {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    /// Reads that missed `n` times, reading `bytes` each.
    fn miss(&self, n: u64, bytes: u64) {
        self.misses.fetch_add(n, Ordering::Relaxed);
        self.miss_bytes.fetch_add(n * bytes, Ordering::Relaxed);
    }
    fn hit(&self, n: u64) {
        self.hits.fetch_add(n, Ordering::Relaxed);
    }
    fn fill(&self) {
        self.used.store(self.limit(), Ordering::Relaxed);
    }
    fn limit(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }
}

impl Member for Fake {
    fn stats(&self) -> Stats {
        Stats {
            used: self.used.load(Ordering::Relaxed).min(self.limit()),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            miss_bytes: self.miss_bytes.load(Ordering::Relaxed),
        }
    }
    fn set_limit(&self, bytes: u64) {
        self.limit.store(bytes, Ordering::Relaxed);
    }
}

fn cfg() -> Config {
    Config {
        step: 8 * MB,
        floors: [(Class::BlockCache, 16 * MB), (Class::Memtables, 8 * MB)]
            .into_iter()
            .collect(),
        ..Config::default()
    }
}

fn member(f: &Arc<Fake>) -> Arc<dyn Member> {
    Arc::clone(f) as Arc<dyn Member>
}

/// A governor of `budget` MiB with a block cache, memtables, a hot-block
/// cache and a query pool registered at the given MiB.
struct Setup {
    g: Arc<Governor>,
    block: Arc<Fake>,
    mem: Arc<Fake>,
    hot: Arc<Fake>,
    query: Arc<Fake>,
    t: Instant,
}

impl Setup {
    fn new(budget: u64, block: u64, mem: u64, hot: u64, query: u64) -> Self {
        let g = Governor::new(budget * MB, cfg());
        let s = Self {
            g,
            block: Fake::new(),
            mem: Fake::new(),
            hot: Fake::new(),
            query: Fake::new(),
            t: Instant::now(),
        };
        s.g.register(Class::BlockCache, &member(&s.block), block * MB);
        s.g.register(Class::Memtables, &member(&s.mem), mem * MB);
        s.g.register(Class::VectorHot, &member(&s.hot), hot * MB);
        s.g.register(Class::Query, &member(&s.query), query * MB);
        s
    }

    fn tick(&mut self, node: Node) -> Vec<Move> {
        self.t += Duration::from_secs(1);
        self.g.tick(node, self.t)
    }

    fn cap(&self, c: Class) -> u64 {
        self.g.view(c).cap / MB
    }
}

/// No limit known: the budget stays where it was set.
fn no_node() -> Node {
    Node::default()
}

/// A node with `limit` MiB of which the process holds `rss` MiB.
fn node(limit: u64, rss: u64) -> Node {
    Node {
        limit: Some(limit * MB),
        rss: Some(rss * MB),
        system_available: None,
    }
}

#[test]
fn register_gives_members_their_start_and_tells_them() {
    let s = Setup::new(100, 40, 15, 0, 20);
    assert_eq!(s.cap(Class::BlockCache), 40);
    assert_eq!(s.block.limit() / MB, 40);
    assert_eq!(s.query.limit() / MB, 20);
    // Only the free budget is handed out at registration.
    let late = Fake::new();
    let m = member(&late);
    s.g.register(Class::Txn, &m, 50 * MB);
    assert_eq!(s.cap(Class::Txn), 25, "100 - 40 - 15 - 20 left");
    assert_eq!(late.limit() / MB, 25, "told");
}

#[test]
fn room_comes_from_free_then_caches_in_order_to_their_floors() {
    let s = Setup::new(100, 40, 15, 10, 20);
    // Free: 15. A query needing 30 takes the 15 free, then 10 from hot
    // blocks (first in the order), then 5 from the block cache.
    assert!(s.g.make_room(Class::Query, 30 * MB));
    assert_eq!(s.cap(Class::Query), 50);
    assert_eq!(s.cap(Class::VectorHot), 0);
    assert_eq!(s.cap(Class::BlockCache), 35);
    assert_eq!(s.cap(Class::Memtables), 15);
    assert_eq!(s.block.limit() / MB, 35, "the block cache was told");
    assert_eq!(s.hot.limit(), 0);
    // Next: down to the block cache's floor (16), then memtables' (8).
    assert!(s.g.make_room(Class::Query, 26 * MB));
    assert_eq!(s.cap(Class::BlockCache), 16);
    assert_eq!(s.cap(Class::Memtables), 8);
    // Nothing left above floors: refused, nothing changed.
    let before = (s.cap(Class::Query), s.cap(Class::BlockCache));
    assert!(!s.g.make_room(Class::Query, MB));
    assert_eq!((s.cap(Class::Query), s.cap(Class::BlockCache)), before);
    assert_eq!(s.g.view(Class::Query).refused, 1);
}

#[test]
fn a_cache_takes_only_from_classes_that_shrink_before_it() {
    let s = Setup::new(64, 40, 15, 9, 0);
    // Hot blocks shrink first: they can't take from the block cache.
    assert!(!s.g.make_room(Class::VectorHot, 8 * MB));
    assert_eq!(s.cap(Class::BlockCache), 40);
    // The block cache can take from hot blocks.
    assert!(s.g.make_room(Class::BlockCache, 8 * MB));
    assert_eq!(s.cap(Class::VectorHot), 1);
    assert_eq!(s.cap(Class::BlockCache), 48);
    // Compressed vectors (late in the order) take from the block cache.
    assert!(s.g.make_room(Class::VectorCompressed, 20 * MB));
    assert_eq!(s.cap(Class::VectorHot), 0);
    assert_eq!(s.cap(Class::BlockCache), 29);
}

#[test]
fn the_shrink_order_is_a_setting() {
    let s = Setup::new(64, 40, 15, 9, 0);
    let mut c = s.g.config();
    c.order = Config::parse_order("block_cache, vector_hot, memtables").unwrap();
    s.g.set_config(c);
    // Now the block cache goes first.
    assert!(s.g.make_room(Class::Query, 10 * MB));
    assert_eq!(s.cap(Class::BlockCache), 30);
    assert_eq!(s.cap(Class::VectorHot), 9);
}

#[test]
fn free_budget_goes_to_the_cache_whose_misses_read_most() {
    let mut s = Setup::new(200, 40, 15, 20, 20);
    s.tick(no_node());
    s.block.fill();
    s.hot.fill();
    // The block cache reads 4 KiB blocks, 1000 misses a second; the hot
    // block cache misses rarely.
    s.block.miss(1000, 4096);
    s.hot.miss(10, 4096);
    s.tick(no_node());
    assert_eq!(s.cap(Class::BlockCache), 48, "one step to the costlier");
    // Both want; the free budget is ample: the costliest goes first, the
    // other gets its step too only while hot's misses pass the floor rate.
    assert_eq!(
        s.cap(Class::VectorHot),
        20,
        "10 x 4 KiB/s is below min_miss_rate"
    );
}

#[test]
fn with_no_free_budget_a_step_moves_from_cheap_to_costly() {
    let mut s = Setup::new(100, 40, 15, 25, 20);
    // The query pool is busy: it gives nothing back.
    s.query.used.store(20 * MB, Ordering::Relaxed);
    s.tick(no_node());
    s.block.fill();
    s.hot.fill();
    s.hot.hit(1000);
    s.block.miss(2000, 4096);
    s.hot.miss(5, 4096);
    let m = s.tick(no_node());
    assert!(
        m.iter().any(|m| m.reason == Reason::Rebalance
            && m.from == Some(Class::VectorHot)
            && m.to == Some(Class::BlockCache)),
        "{m:?}"
    );
    assert_eq!(s.cap(Class::BlockCache), 48);
    assert_eq!(s.cap(Class::VectorHot), 17);
    assert_eq!(s.hot.limit() / MB, 17);
}

#[test]
fn similar_costs_dont_move_memory() {
    let mut s = Setup::new(100, 40, 15, 25, 20);
    s.tick(no_node());
    s.block.fill();
    s.hot.fill();
    s.block.miss(1000, 4096);
    s.hot.miss(800, 4096);
    let m = s.tick(no_node());
    assert!(m.iter().all(|m| m.reason != Reason::Rebalance), "{m:?}");
}

#[test]
fn busy_memtables_are_not_a_giver() {
    let mut s = Setup::new(90, 40, 30, 0, 20);
    s.query.used.store(20 * MB, Ordering::Relaxed);
    s.tick(no_node());
    s.block.fill();
    s.mem.used.store(28 * MB, Ordering::Relaxed);
    s.block.miss(2000, 4096);
    let m = s.tick(no_node());
    assert!(m.iter().all(|m| m.from != Some(Class::Memtables)), "{m:?}");
    // Idle memtables (less than half their cap) give.
    s.mem.used.store(MB, Ordering::Relaxed);
    s.block.miss(2000, 4096);
    let m = s.tick(no_node());
    assert!(
        m.iter()
            .any(|m| m.from == Some(Class::Memtables) && m.reason == Reason::Rebalance),
        "{m:?}"
    );
}

#[test]
fn under_pressure_the_budget_and_caches_shrink_in_order_not_pools() {
    let mut s = Setup::new(400, 200, 40, 60, 80);
    s.query.used.store(70 * MB, Ordering::Relaxed);
    s.tick(no_node());
    // The first look at a node, with room: nothing to clamp.
    s.tick(node(4096, 300));
    assert_eq!(s.g.budget(), 400 * MB);
    // 1 GiB limit, reserve max(15%, min(512 MB, 256 MB)) = 256 MB; the
    // process holds 900 MB: 124 MB available, 132 MB short.
    // The budget drops by half of what is short (66 MB): hot blocks give
    // it, first in the order.
    let m = s.tick(node(1024, 900));
    assert!(m.iter().any(|m| m.reason == Reason::Pressure), "{m:?}");
    assert_eq!(s.g.budget(), 334 * MB);
    assert_eq!(s.cap(Class::VectorHot), 14, "hot blocks go first");
    assert_eq!(s.cap(Class::BlockCache), 200);
    assert!(s.cap(Class::Query) >= 70, "a pool keeps what it holds");
    assert_eq!(s.cap(Class::Memtables), 40, "memtables last");
    // The next tick, under 2 s later, doesn't cut again: the freed memory
    // reaches the resident set only after a trim.
    s.tick(node(1024, 900));
    assert_eq!(s.g.budget(), 334 * MB);
}

#[test]
fn the_budget_grows_while_the_node_has_room_and_a_cache_wants() {
    let mut s = Setup::new(100, 40, 15, 25, 20);
    s.tick(no_node());
    // Nothing wants: no growth.
    s.tick(node(4096, 300));
    assert_eq!(s.g.budget(), 100 * MB);
    s.block.fill();
    s.hot.fill();
    for _ in 0..4 {
        s.block.miss(2000, 4096);
        s.tick(node(4096, 300));
        s.block.fill();
    }
    assert!(s.g.budget() > 100 * MB);
    assert!(s.cap(Class::BlockCache) > 48);
    // Never past max_pct of the limit.
    for _ in 0..400 {
        s.block.miss(2000, 4096);
        s.tick(node(4096, 300));
        s.block.fill();
    }
    assert!(s.g.budget() <= 4096 * MB / 100 * 75);
}

#[test]
fn the_first_look_brings_a_starting_share_past_the_ceiling_down() {
    let mut s = Setup::new(400, 200, 40, 60, 80);
    s.block.fill();
    // 1 GiB limit, 256 MB reserve; the process holds 600 MB, the members
    // 200 of it: 400 MB the governor doesn't size. Ceiling 1024 - 256 - 400.
    s.tick(node(1024, 600));
    assert_eq!(s.g.budget(), 368 * MB);
    // Only the first look: later ones never cut by it.
    s.tick(node(1024, 650));
    assert_eq!(s.g.budget(), 368 * MB);
}

#[test]
fn the_budget_never_grows_into_memory_it_doesnt_size() {
    let mut s = Setup::new(100, 40, 15, 25, 20);
    s.block.fill();
    // 1 GiB limit, 256 MB reserve. The process holds 660 MB the governor
    // doesn't size (its heap) plus the block cache: the budget may grow to
    // 1024 - 256 - 660 = 108 MB at most, though at first more than the
    // reserve is free.
    for _ in 0..50 {
        s.block.miss(2000, 4096);
        let rss = 660 + s.cap(Class::BlockCache);
        s.tick(node(1024, rss));
        s.block.fill();
    }
    let b = s.g.budget();
    assert!(b > 100 * MB && b <= 110 * MB, "{}", b / MB);
}

#[test]
fn pool_charges_ahead_of_their_memory_dont_raise_the_ceiling() {
    let mut s = Setup::new(100, 40, 15, 25, 20);
    // 1280 MB limit, 320 MB reserve; the process holds 400 MB the governor
    // doesn't size plus the block cache: the ceiling is 1280 - 320 - 400.
    let rss = |s: &Setup| 400 + s.cap(Class::BlockCache);
    for _ in 0..120 {
        s.block.miss(2000, 4096);
        let r = rss(&s);
        s.tick(node(1280, r));
        s.block.fill();
    }
    let quiet = s.g.budget();
    assert!(quiet > 500 * MB && quiet <= 570 * MB, "{}", quiet / MB);
    // A pool now holds 300 MB of charges ahead of its memory (a large
    // transaction's commit copies): the resident set doesn't move, so the
    // memory outside the governor is still 400 MB, and the budget must not
    // grow into the 300 MB the charges seem to free.
    s.query.limit.store(300 * MB, Ordering::Relaxed);
    s.query.used.store(300 * MB, Ordering::Relaxed);
    for _ in 0..40 {
        s.block.miss(2000, 4096);
        let r = rss(&s);
        s.tick(node(1280, r));
        s.block.fill();
    }
    assert!(
        s.g.budget() <= quiet,
        "{} > {}",
        s.g.budget() / MB,
        quiet / MB
    );
    // Once the pool is quiet again, the resident set is read as it is.
    s.query.used.store(0, Ordering::Relaxed);
    for _ in 0..3 {
        let r = rss(&s);
        s.tick(node(1280, r - 100));
    }
    for _ in 0..40 {
        s.block.miss(2000, 4096);
        let r = rss(&s);
        s.tick(node(1280, r - 100));
        s.block.fill();
    }
    assert!(s.g.budget() > quiet, "{}", s.g.budget() / MB);
}

#[test]
fn pools_give_back_what_they_dont_use() {
    let mut s = Setup::new(100, 40, 15, 0, 20);
    assert!(s.g.make_room(Class::Query, 25 * MB));
    s.query.used.store(5 * MB, Ordering::Relaxed);
    s.tick(no_node());
    // Kept: twice what it holds plus a step (8 MB).
    assert_eq!(s.cap(Class::Query), 18);
    assert_eq!(s.query.limit() / MB, 18);
    // Busy (a quarter of its cap or more): kept.
    s.query.used.store(5 * MB, Ordering::Relaxed);
    s.tick(no_node());
    assert_eq!(s.cap(Class::Query), 18);
}

#[test]
fn charges_with_and_without_must() {
    let s = Setup::new(100, 40, 15, 0, 20);
    // 25 free: a writer buffer takes 15 of it.
    assert!(s.g.charge(Class::FulltextWriter, 15 * MB, false));
    assert_eq!(s.g.view(Class::FulltextWriter).charged, 15 * MB);
    // The next 20 MB: 10 free + hot blocks (0) + the block cache 10.
    assert!(s.g.charge(Class::FulltextWriter, 20 * MB, false));
    assert_eq!(s.cap(Class::BlockCache), 30);
    // Too much without must: refused, nothing charged.
    assert!(!s.g.charge(Class::FulltextWriter, 100 * MB, false));
    assert_eq!(s.g.view(Class::FulltextWriter).charged, 35 * MB);
    // With must it stands (the class runs over until it gives back).
    assert!(!s.g.charge(Class::FulltextWriter, 100 * MB, true));
    assert_eq!(s.g.view(Class::FulltextWriter).charged, 135 * MB);
    s.g.discharge(Class::FulltextWriter, 135 * MB);
    assert_eq!(s.g.view(Class::FulltextWriter).charged, 0);
}

#[test]
fn several_members_share_a_class_by_what_they_hold() {
    let g = Governor::new(100 * MB, cfg());
    let a = Fake::new();
    let b = Fake::new();
    g.register(Class::VectorHot, &member(&a), 0);
    g.register(Class::VectorHot, &member(&b), 0);
    a.used.store(30 * MB, Ordering::Relaxed);
    b.used.store(10 * MB, Ordering::Relaxed);
    a.limit.store(u64::MAX, Ordering::Relaxed);
    b.limit.store(u64::MAX, Ordering::Relaxed);
    assert!(g.make_room(Class::VectorHot, 40 * MB));
    assert_eq!(a.limit() / MB, 30);
    assert_eq!(b.limit() / MB, 10);
}

#[test]
fn a_dropped_member_leaves() {
    let mut s = Setup::new(100, 40, 15, 10, 20);
    drop(std::mem::take(&mut s.hot));
    s.tick(no_node());
    assert!(s.g.lock().slots[&Class::VectorHot].members.is_empty());
}

#[test]
fn settings_parse() {
    assert_eq!(
        Config::parse_order("block_cache,vector_hot").unwrap(),
        vec![Class::BlockCache, Class::VectorHot]
    );
    assert!(Config::parse_order("query").unwrap_err().contains("pool"));
    assert!(Config::parse_order("nope").is_err());
    assert!(Config::parse_order("memtables,memtables").is_err());
    let f = Config::parse_floors("block_cache=64, memtables=8").unwrap();
    assert_eq!(f[&Class::BlockCache], 64 * MB);
    assert!(Config::parse_floors("block_cache").is_err());
    assert!(Config::parse_floors("block_cache=x").is_err());
}

#[test]
fn the_reserve_follows_the_limit() {
    let c = Config::default();
    // 64 GiB: 15%.
    assert_eq!(c.reserve(64 << 30), (64u64 << 30) / 100 * 15);
    // 2 GiB: 512 MB is more than 15%.
    assert_eq!(c.reserve(2 << 30), 512 * MB);
    // 1.25 GiB: capped at a quarter of the limit.
    assert_eq!(c.reserve(1280 * MB), 320 * MB);
}

#[test]
fn available_is_the_tighter_of_the_limit_and_the_node() {
    let n = Node {
        limit: Some(1000),
        rss: Some(400),
        system_available: Some(300),
    };
    assert_eq!(n.available(), Some(300));
    let n = Node {
        system_available: None,
        ..n
    };
    assert_eq!(n.available(), Some(600));
    assert_eq!(Node::default().available(), None);
}

#[test]
fn a_member_may_call_back_from_set_limit() {
    struct Back(Arc<Governor>, AtomicU64);
    impl Member for Back {
        fn stats(&self) -> Stats {
            Stats::default()
        }
        fn set_limit(&self, bytes: u64) {
            // Would deadlock if called under the governor's lock.
            let _ = self.0.view(Class::VectorHot);
            self.1.store(bytes, Ordering::Relaxed);
        }
    }
    let g = Governor::new(64 * MB, cfg());
    let b: Arc<dyn Member> = Arc::new(Back(Arc::clone(&g), AtomicU64::new(0)));
    g.register(Class::VectorHot, &b, 10 * MB);
    assert!(g.make_room(Class::Query, 60 * MB));
}

#[test]
fn a_pools_request_under_pressure_shrinks_caches_first_and_sets_pressed() {
    let s = Setup::new(400, 200, 40, 60, 80);
    let hits = Arc::new(AtomicU64::new(0));
    let h = Arc::clone(&hits);
    s.g.on_pressure(move || {
        h.fetch_add(1, Ordering::Relaxed);
    });
    assert!(!s.g.pressed());
    // 1 GiB limit, 256 MB reserve, 900 MB held: 132 MB short. A query asks
    // for 20 MB: the budget aims at 380 - 66 (half the shortfall) = 314,
    // caches shrink in order (hot blocks 60, then the block cache), and
    // only then is room given.
    assert!(s.g.make_room_on(Class::Query, 20 * MB, node(1024, 900)));
    assert!(s.g.pressed());
    assert_eq!(hits.load(Ordering::Relaxed), 1, "the hook ran");
    assert_eq!(s.cap(Class::VectorHot), 0);
    assert_eq!(s.cap(Class::Query), 100);
    assert_eq!(s.g.budget(), 314 * MB);
    let block = s.cap(Class::BlockCache);
    // A second request in the same burst aims at the same mark: it takes
    // its room from the block cache, not another 132 MB.
    assert!(s.g.make_room_on(Class::Query, 10 * MB, node(1024, 900)));
    assert_eq!(s.cap(Class::BlockCache), block - 10);
    assert_eq!(hits.load(Ordering::Relaxed), 1, "at most once a second");
    // Past every floor: refused, retryably for the caller.
    assert!(!s.g.make_room_on(Class::Query, 500 * MB, node(1024, 900)));
    // The pressure goes: pressed clears at the next look.
    s.g.tick(node(1024, 300), Instant::now());
    assert!(!s.g.pressed());
}

#[test]
fn a_large_commit_waits_for_its_copies_to_fit_and_asks_for_a_trim() {
    let g = Governor::new(
        256 * MB,
        Config {
            commit_wait: Duration::from_millis(300),
            write_wait: Duration::from_secs(60),
            ..cfg()
        },
    );
    let trims = Arc::new(AtomicU64::new(0));
    let t = Arc::clone(&trims);
    g.on_pressure(move || {
        t.fetch_add(1, Ordering::Relaxed);
    });
    // 1 GiB limit, 256 MB reserve: 200 MB of copies need 328 MB free.
    assert_eq!(
        g.wait_free_with(|| node(1024, 690), 200 * MB, || {}),
        Ok(())
    );
    assert_eq!(trims.load(Ordering::Relaxed), 0, "room: no wait, no trim");
    // 300 MB free: the copies wait; a trim gives back what the caches freed.
    let rss = AtomicU64::new(724);
    let betweens = AtomicU64::new(0);
    let got = g.wait_free_with(
        || node(1024, rss.load(Ordering::Relaxed)),
        264 * MB,
        || {
            if betweens.fetch_add(1, Ordering::Relaxed) == 2 {
                rss.store(600, Ordering::Relaxed);
            }
        },
    );
    assert_eq!(got, Ok(()));
    assert_eq!(betweens.load(Ordering::Relaxed), 3);
    assert_eq!(trims.load(Ordering::Relaxed), 1, "asked for a trim once");
    // Never room: refused after the wait.
    let got = g.wait_free_with(|| node(1024, 900), 200 * MB, || {});
    assert!(
        matches!(got, Err(d) if d >= Duration::from_millis(300)),
        "{got:?}"
    );
}

#[test]
fn writes_wait_while_the_node_is_short_and_go_when_it_comes_back() {
    let g = Governor::new(
        256 * MB,
        Config {
            write_wait: Duration::from_secs(5),
            ..cfg()
        },
    );
    // 1 GiB limit: a 256 MB reserve. No pressure: no probe, no wait.
    let probes = AtomicU64::new(0);
    let probe = |rss: u64| {
        let p = &probes;
        move || {
            p.fetch_add(1, Ordering::Relaxed);
            node(1024, rss)
        }
    };
    assert_eq!(g.admit_write_with(probe(900), || {}), Ok(()));
    assert_eq!(
        probes.load(Ordering::Relaxed),
        0,
        "not pressed: one atomic load"
    );
    // Pressed, then 32 MB short at the write: it waits; the commits it lets
    // apply bring the process back under the mark, and it goes.
    g.tick(node(1024, 800), Instant::now());
    assert!(g.pressed());
    let rss = AtomicU64::new(800);
    let betweens = AtomicU64::new(0);
    let got = g.admit_write_with(
        || node(1024, rss.load(Ordering::Relaxed)),
        || {
            if betweens.fetch_add(1, Ordering::Relaxed) == 2 {
                rss.store(760, Ordering::Relaxed);
            }
        },
    );
    assert_eq!(got, Ok(()));
    assert_eq!(betweens.load(Ordering::Relaxed), 3, "waited three looks");
    // Room again: the next write goes at once.
    assert_eq!(g.admit_write_with(|| node(1024, 700), || {}), Ok(()));
}

#[test]
fn a_write_still_short_after_the_wait_is_refused() {
    let g = Governor::new(
        256 * MB,
        Config {
            write_wait: Duration::from_millis(60),
            ..cfg()
        },
    );
    g.tick(node(1024, 1000), Instant::now());
    let t = Instant::now();
    let got = g.admit_write_with(|| node(1024, 1000), || {});
    assert!(got.is_err());
    assert!(t.elapsed() >= Duration::from_millis(60));
    assert!(t.elapsed() < Duration::from_secs(2));
}

#[test]
fn a_long_write_hold_is_counted_and_logged() {
    // SE2582: a hold of 100 ms or more is counted (and logged, at most
    // once a second); a short one is not.
    let g = Governor::new(
        256 * MB,
        Config {
            write_wait: Duration::from_secs(5),
            ..cfg()
        },
    );
    g.tick(node(1024, 800), Instant::now());
    assert!(g.pressed());
    let hold = |looks: u64| {
        let rss = AtomicU64::new(800);
        let n = AtomicU64::new(0);
        let got = g.admit_write_with(
            || node(1024, rss.load(Ordering::Relaxed)),
            || {
                if n.fetch_add(1, Ordering::Relaxed) + 1 == looks {
                    rss.store(760, Ordering::Relaxed);
                }
            },
        );
        assert_eq!(got, Ok(()));
        // Pressed again for the next hold.
        g.tick(node(1024, 800), Instant::now());
    };
    hold(1); // one 20 ms look
    assert_eq!(g.long_holds(), 0, "a 20 ms hold isn't logged");
    hold(8); // eight 20 ms looks: 160 ms or more
    assert_eq!(g.long_holds(), 1);
    hold(8);
    assert_eq!(
        g.long_holds(),
        2,
        "counted even when the log line is skipped"
    );
}
