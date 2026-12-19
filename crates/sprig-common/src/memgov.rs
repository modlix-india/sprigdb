//! The node's memory governor (SE890): one per process. It decides how
//! much memory each cache and pool gets, from what is free on the node and
//! from what queries are hitting. Nothing has a fixed share.
//!
//! - **Classes.** Memory is spent in [`Class`]es: the RocksDB block cache,
//!   the memtables, the vector caches (hot blocks, links, compressed
//!   vectors), the full-text writer buffers, the Raft log tails, and the
//!   engine's pools (queries, transactions, apply-time indexes). Each class
//!   has a *cap* the governor sets and a *floor* it never goes below.
//! - **Members** register for a class ([`Governor::register`]) and report
//!   what they hold and how their cache did ([`Member::stats`]: bytes used,
//!   hits, misses, bytes read from disk on misses). When the governor moves
//!   a cap it tells the members ([`Member::set_limit`]); a cache evicts down
//!   to it, a pool refuses past it.
//! - **Charges.** A class without members of its own (a writer buffer, a
//!   log tail) is charged with [`Governor::charge`] and
//!   [`Governor::discharge`].
//! - **Room on demand.** A class that needs more than its cap calls
//!   [`Governor::make_room`]. It takes the budget's free bytes first, then
//!   shrinks the classes *earlier* in the shrink order, each down to its
//!   floor. So under pressure the caches shrink in the set order before
//!   anything fails. Pools (queries, transactions, indexes) come after
//!   every cache: they can take from all of them, and nothing takes from
//!   them (they give back by themselves, [`Governor::tick`]'s decay).
//! - **The budget** starts at the engine's share of the node (SE680's
//!   default, 40% of the process's limit). Every tick it follows the node.
//!   The node keeps a *reserve* free: `reserve_pct` of the limit, and at
//!   least `reserve_min` (but never more than a quarter of the limit, so a
//!   small cgroup isn't all reserve). This is SE729's 15% / 512 MB rule,
//!   owned here instead of by each cache. While more than the reserve and
//!   two steps are available and a class wants more, the budget grows a
//!   step (up to `max_pct` of the limit); when less than the reserve is
//!   available it shrinks by what is missing, and the caches shrink with
//!   it. Available memory is the smaller of the limit less the process's
//!   resident set and, where the system says, the node's `MemAvailable`.
//!   Without a known limit (not Linux, no cgroup) the budget stays where it
//!   was set.
//! - **Moves.** Free budget goes to the cache whose misses read the most
//!   bytes from disk per second. With no free budget, a step moves from the
//!   cache whose misses cost least to the one whose misses cost most, when
//!   the second's cost is more than `rebalance_ratio` times the first's.
//! - **Fairness between tenants** lives in the pools (`sprig-engine`'s
//!   `budget.rs`): a tenant's share is bounded only while the pool is
//!   contended.
//! - **Metrics** (`sprig_memory_*`): the budget, each class's cap, use, hit
//!   ratio and miss bytes, every move with its reason, and refusals.
//!
//! Members' callbacks run outside the governor's lock: a member may call
//! back into the governor from [`Member::set_limit`].

// Byte counts become floats only for rates, ratios and gauges.
#![allow(clippy::cast_precision_loss)]

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

/// What memory is spent on. The order of the variants is the default
/// shrink order (first shrinks first); pools come last.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Class {
    /// Vector indexes' cached node blocks.
    VectorHot,
    /// RocksDB's block cache (row, index and document data).
    BlockCache,
    /// Vector graphs' links held in memory.
    VectorLinks,
    /// Full-text index writers' buffers.
    FulltextWriter,
    /// Raft log entries cached in memory.
    RaftTail,
    /// Vector indexes' compressed vectors (what a search needs at least).
    VectorCompressed,
    /// RocksDB's memtables.
    Memtables,
    /// The engine's apply-time index pool.
    Index,
    /// The engine's query pool (reader permits).
    Query,
    /// The engine's transaction pool (write sets, locks).
    Txn,
}

impl Class {
    /// Every class, in the default shrink order.
    pub const ALL: [Class; 10] = [
        Class::VectorHot,
        Class::BlockCache,
        Class::VectorLinks,
        Class::FulltextWriter,
        Class::RaftTail,
        Class::VectorCompressed,
        Class::Memtables,
        Class::Index,
        Class::Query,
        Class::Txn,
    ];

    /// The class's name in settings and metrics.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Class::VectorHot => "vector_hot",
            Class::BlockCache => "block_cache",
            Class::VectorLinks => "vector_links",
            Class::FulltextWriter => "fulltext_writer",
            Class::RaftTail => "raft_tail",
            Class::VectorCompressed => "vector_compressed",
            Class::Memtables => "memtables",
            Class::Index => "index",
            Class::Query => "query",
            Class::Txn => "txn",
        }
    }

    /// The class named `s`.
    #[must_use]
    pub fn parse(s: &str) -> Option<Class> {
        Class::ALL.into_iter().find(|c| c.name() == s.trim())
    }

    /// A pool: it holds what callers asked for, so the governor never
    /// takes from it (it gives back by itself).
    #[must_use]
    pub fn is_pool(self) -> bool {
        matches!(self, Class::Index | Class::Query | Class::Txn)
    }
}

impl fmt::Display for Class {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What a member reports. The counters are cumulative.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Bytes held now.
    pub used: u64,
    /// Cache hits since the start.
    pub hits: u64,
    /// Cache misses since the start.
    pub misses: u64,
    /// Bytes read from disk because of misses, since the start.
    pub miss_bytes: u64,
}

impl Stats {
    fn add(&mut self, o: Stats) {
        self.used += o.used;
        self.hits += o.hits;
        self.misses += o.misses;
        self.miss_bytes += o.miss_bytes;
    }
}

/// A cache or pool the governor sizes.
pub trait Member: Send + Sync {
    /// What it holds now, and how its cache did.
    fn stats(&self) -> Stats;
    /// Its new limit: a cache evicts down to it, a pool refuses past it.
    fn set_limit(&self, bytes: u64);
}

/// The governor's settings.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// The order caches shrink in, first first. Pools are always after
    /// every cache; a class left out goes after the ones named.
    pub order: Vec<Class>,
    /// The least each class keeps, bytes.
    pub floors: BTreeMap<Class, u64>,
    /// The most of the process's limit the budget grows to, percent.
    pub max_pct: u64,
    /// Memory kept free on the node, percent of the limit.
    pub reserve_pct: u64,
    /// ... and at least this many bytes (capped at a quarter of the limit).
    pub reserve_min: u64,
    /// The smallest move, bytes; a move is at least 1/32 of the budget.
    pub step: u64,
    /// A rebalance moves a step when the receiver's miss cost is more than
    /// this many times the giver's.
    pub rebalance_ratio: f64,
    /// Miss costs under this many bytes a second count as none.
    pub min_miss_rate: f64,
    /// The longest a write waits for memory before it is refused (write
    /// admission, [`Governor::admit_write`]).
    pub write_wait: Duration,
    /// The longest a large commit waits for its copies to fit
    /// ([`Governor::wait_free`]) before it is refused: it holds its row
    /// locks meanwhile, so it waits less than a statement's first write
    /// (SE1756).
    pub commit_wait: Duration,
}

impl Default for Config {
    fn default() -> Self {
        let mut floors = BTreeMap::new();
        // Below these the block cache thrashes and tiny memtables flush
        // without pause (write stalls hold the Raft driver up).
        floors.insert(Class::BlockCache, 32 << 20);
        floors.insert(Class::Memtables, 32 << 20);
        floors.insert(Class::Query, 16 << 20);
        floors.insert(Class::Txn, 8 << 20);
        floors.insert(Class::Index, 0);
        Self {
            order: Class::ALL.into_iter().filter(|c| !c.is_pool()).collect(),
            floors,
            max_pct: 75,
            reserve_pct: 15,
            reserve_min: 512 << 20,
            step: 16 << 20,
            rebalance_ratio: 2.0,
            min_miss_rate: f64::from(1u32 << 20) / 10.0,
            write_wait: Duration::from_secs(30),
            commit_wait: Duration::from_secs(10),
        }
    }
}

impl Config {
    /// Parses `memory.shrink_order` (class names, comma separated).
    ///
    /// # Errors
    /// An unknown name, a pool, or a name twice.
    pub fn parse_order(s: &str) -> Result<Vec<Class>, String> {
        let mut out = Vec::new();
        for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let c = Class::parse(part).ok_or_else(|| format!("unknown memory class '{part}'"))?;
            if c.is_pool() {
                return Err(format!("'{part}' is a pool: pools never shrink for others"));
            }
            if out.contains(&c) {
                return Err(format!("'{part}' is named twice"));
            }
            out.push(c);
        }
        Ok(out)
    }

    /// Parses `memory.floors_mb` (`class=MiB` pairs, comma separated).
    ///
    /// # Errors
    /// An unknown name or a value that isn't a number.
    pub fn parse_floors(s: &str) -> Result<BTreeMap<Class, u64>, String> {
        let mut out = BTreeMap::new();
        for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (k, v) = part
                .split_once('=')
                .ok_or_else(|| format!("'{part}' is not class=MiB"))?;
            let c =
                Class::parse(k).ok_or_else(|| format!("unknown memory class '{}'", k.trim()))?;
            let mb: u64 = v
                .trim()
                .parse()
                .map_err(|_| format!("'{}' is not a number of MiB", v.trim()))?;
            out.insert(c, mb << 20);
        }
        Ok(out)
    }

    /// The memory kept free on a node with `limit` bytes.
    #[must_use]
    pub fn reserve(&self, limit: u64) -> u64 {
        (limit / 100 * self.reserve_pct).max(self.reserve_min.min(limit / 4))
    }

    /// The rank of `c` in the shrink order (lower shrinks first).
    fn rank(&self, c: Class) -> usize {
        if c.is_pool() {
            return usize::MAX;
        }
        self.order
            .iter()
            .position(|o| *o == c)
            .unwrap_or_else(|| self.order.len() + c as usize)
    }

    /// Classes that may shrink, in order.
    fn shrinkable(&self) -> Vec<Class> {
        let mut v: Vec<Class> = Class::ALL.into_iter().filter(|c| !c.is_pool()).collect();
        v.sort_by_key(|c| self.rank(*c));
        v
    }
}

/// Why a cap moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// A class asked for room ([`Governor::make_room`]).
    Request,
    /// The process was over its high mark, or the budget shrank.
    Pressure,
    /// Free budget went to a cache that wanted it.
    Grow,
    /// A step moved from a cheap cache to a costly one.
    Rebalance,
    /// A pool gave back what it no longer used.
    Decay,
}

impl Reason {
    /// The reason's name in metrics.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Reason::Request => "request",
            Reason::Pressure => "pressure",
            Reason::Grow => "grow",
            Reason::Rebalance => "rebalance",
            Reason::Decay => "decay",
        }
    }
}

/// One move of bytes between classes; `None` is the budget's free part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Move {
    /// Where the bytes came from.
    pub from: Option<Class>,
    /// Where they went.
    pub to: Option<Class>,
    /// How many.
    pub bytes: u64,
    /// Why.
    pub reason: Reason,
}

/// The node as the governor sees it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Node {
    /// The process's memory limit: its cgroup's, else the machine's.
    pub limit: Option<u64>,
    /// The process's resident memory the kernel can't reclaim (anonymous
    /// and shared; mapped files are page cache).
    pub rss: Option<u64>,
    /// The node's available memory (`MemAvailable`), where the system says.
    pub system_available: Option<u64>,
}

impl Node {
    /// Memory still available to the process: its limit less its resident
    /// set, and no more than the node has.
    #[must_use]
    pub fn available(&self) -> Option<u64> {
        let own = self.limit?.saturating_sub(self.rss?);
        Some(self.system_available.map_or(own, |s| s.min(own)))
    }
}

impl Node {
    /// The node now (Linux; elsewhere both are `None`).
    #[must_use]
    pub fn probe() -> Self {
        Self {
            limit: crate::memory::cgroup_limit().or_else(|| meminfo("MemTotal:")),
            rss: crate::memory::anon_rss_bytes().or_else(crate::memory::rss_bytes),
            system_available: meminfo("MemAvailable:"),
        }
    }
}

fn meminfo(field: &str) -> Option<u64> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kb: u64 = s
        .lines()
        .find_map(|l| l.strip_prefix(field))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some(kb << 10)
}

/// One class's view, for reports and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ClassView {
    /// Its cap.
    pub cap: u64,
    /// Its floor.
    pub floor: u64,
    /// What it holds (members' use plus charges).
    pub used: u64,
    /// Bytes charged with [`Governor::charge`].
    pub charged: u64,
    /// Hits / (hits + misses) over the last tick, if there were reads.
    pub hit_ratio: Option<f64>,
    /// Bytes read from disk on misses per second (smoothed).
    pub miss_rate: f64,
    /// Requests for room refused.
    pub refused: u64,
}

#[derive(Default)]
struct Slot {
    cap: u64,
    charged: u64,
    members: Vec<Weak<dyn Member>>,
    last: Stats,
    used: u64,
    hit_ratio: Option<f64>,
    miss_rate: f64,
    refused: u64,
    /// Refusals since the last tick: the class wants more.
    refused_since: u64,
}

struct State {
    cfg: Config,
    budget: u64,
    slots: BTreeMap<Class, Slot>,
    last_tick: Option<Instant>,
    moves: u64,
    /// The first look at a known node clamped the budget to its ceiling.
    clamped: bool,
    /// The memory the governor doesn't size (the resident set less what
    /// the members hold) at the last look while the pools held at most
    /// [`QUIET_POOLS_STEPS`] steps: the ceiling's floor for that memory
    /// while pools hold charges not yet resident.
    other_quiet: Option<u64>,
}

/// Pools holding at most this many steps leave the memory outside the
/// governor readable from the resident set (their charges ahead are small).
const QUIET_POOLS_STEPS: u64 = 4;

impl State {
    fn assigned(&self) -> u64 {
        self.slots.values().map(|s| s.cap).sum()
    }

    fn free(&self) -> u64 {
        self.budget.saturating_sub(self.assigned())
    }

    fn floor(&self, c: Class) -> u64 {
        self.cfg.floors.get(&c).copied().unwrap_or(0)
    }

    fn step(&self) -> u64 {
        self.cfg.step.max(self.budget / 32)
    }

    fn slot(&mut self, c: Class) -> &mut Slot {
        self.slots.entry(c).or_default()
    }

    /// Takes up to `want` bytes from `c` (down to its floor and, for
    /// charges, to what is charged); returns what it took.
    fn take(&mut self, c: Class, want: u64) -> u64 {
        let floor = self.floor(c);
        let s = self.slot(c);
        let keep = floor.max(s.charged);
        let t = s.cap.saturating_sub(keep).min(want);
        s.cap -= t;
        t
    }
}

/// A member's new limit, applied after the lock is let go.
type Apply = Vec<(Arc<dyn Member>, u64)>;

/// Called when the governor finds the node under pressure.
type Hook = Box<dyn Fn() + Send + Sync>;

/// The node's memory governor.
pub struct Governor {
    st: Mutex<State>,
    /// Less than the reserve was available at the last look.
    pressed: std::sync::atomic::AtomicBool,
    on_pressure: Mutex<Vec<Hook>>,
    /// When the hook last ran (ms since `epoch`), to run it at most every
    /// [`HOOK_EVERY_MS`].
    hook_at: std::sync::atomic::AtomicU64,
    /// When a request last cut the budget for pressure (same clock).
    cut_at: std::sync::atomic::AtomicU64,
    /// When a long write hold was last logged (same clock), and the long
    /// holds since then (SE2582).
    hold_log_at: std::sync::atomic::AtomicU64,
    holds_unlogged: std::sync::atomic::AtomicU64,
    /// Holds of [`HOLD_LOG_MIN`] or more so far.
    holds_long: std::sync::atomic::AtomicU64,
    epoch: Instant,
}

/// A write held this long or longer is logged ([`HOLD_LOG_EVERY_MS`]).
const HOLD_LOG_MIN: Duration = Duration::from_millis(100);
/// Long holds are logged at most this often, ms; the line counts the ones
/// in between.
const HOLD_LOG_EVERY_MS: u64 = 1000;

/// A held write looks at the node again this often.
const WRITE_POLL: Duration = Duration::from_millis(20);

/// The pressure hook runs at most this often, ms.
const HOOK_EVERY_MS: u64 = 1000;
/// A pressure cut of the budget happens at most this often, ms: freed cache
/// memory stays in the allocator (and in the resident set) until a trim, so
/// cutting again before that would shrink caches for nothing.
const CUT_EVERY_MS: u64 = 2000;

impl fmt::Debug for Governor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let st = self.lock();
        f.debug_struct("Governor")
            .field("budget", &st.budget)
            .field("assigned", &st.assigned())
            .finish_non_exhaustive()
    }
}

impl Governor {
    /// A governor with `budget` bytes.
    #[must_use]
    pub fn new(budget: u64, cfg: Config) -> Arc<Self> {
        Arc::new(Self {
            st: Mutex::new(State {
                cfg,
                budget,
                slots: BTreeMap::new(),
                last_tick: None,
                moves: 0,
                clamped: false,
                other_quiet: None,
            }),
            pressed: std::sync::atomic::AtomicBool::new(false),
            on_pressure: Mutex::new(Vec::new()),
            hook_at: std::sync::atomic::AtomicU64::new(0),
            cut_at: std::sync::atomic::AtomicU64::new(0),
            hold_log_at: std::sync::atomic::AtomicU64::new(0),
            holds_unlogged: std::sync::atomic::AtomicU64::new(0),
            holds_long: std::sync::atomic::AtomicU64::new(0),
            epoch: Instant::now(),
        })
    }

    /// Whether the node was under pressure at the governor's last look
    /// (its tick, or a pool's request for room): less than the reserve
    /// available. The malloc trimmer trims on it (SE680's trimmer, under a
    /// governor).
    #[must_use]
    pub fn pressed(&self) -> bool {
        self.pressed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Runs `f` whenever the governor finds the node under pressure, at
    /// most once a second, outside the governor's lock (every hook added
    /// runs, in order). For work that must not wait for a poll: giving the
    /// allocator's free memory back during a burst.
    pub fn on_pressure(&self, f: impl Fn() + Send + Sync + 'static) {
        self.on_pressure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Box::new(f));
    }

    /// Write admission (SE900): whether a new write may go on now, waiting
    /// while less than the reserve is available; meanwhile the caches
    /// shrink and the allocator is asked to give memory back (the pressure
    /// hooks). Held,
    /// the write looks at the node every 20 ms, calling `between` first
    /// (the engine lets applied commits go there), for at most
    /// `Config::write_wait`. `Err` gives how long it waited: refuse the
    /// write, retryably. Without pressure this is one atomic load.
    ///
    /// # Errors
    /// The node stayed short for the whole wait.
    pub fn admit_write(&self, between: impl FnMut()) -> Result<(), Duration> {
        self.admit_write_with(Node::probe, between)
    }

    /// [`Governor::admit_write`] with the node as `probe` says.
    ///
    /// # Errors
    /// As for [`Governor::admit_write`].
    pub fn admit_write_with(
        &self,
        probe: impl Fn() -> Node,
        mut between: impl FnMut(),
    ) -> Result<(), Duration> {
        if !self.pressed() {
            return Ok(());
        }
        let first = probe();
        if !self.writes_held(first) {
            return Ok(());
        }
        let started = Instant::now();
        let max = self.write_wait();
        metrics::counter!("sprig_memory_write_waits_total").increment(1);
        let got = loop {
            between();
            std::thread::sleep(WRITE_POLL.min(max));
            if !self.writes_held(probe()) {
                break Ok(());
            }
            if started.elapsed() >= max {
                break Err(started.elapsed());
            }
        };
        metrics::histogram!("sprig_memory_write_wait_seconds")
            .record(started.elapsed().as_secs_f64());
        if got.is_err() {
            metrics::counter!("sprig_memory_writes_refused_total").increment(1);
        }
        self.log_hold(
            "less than the reserve is available",
            started.elapsed(),
            first,
            got.is_err(),
        );
        got
    }

    /// Logs a write hold of [`HOLD_LOG_MIN`] or more, at most once every
    /// [`HOLD_LOG_EVERY_MS`] (SE2582): without it a hold is seen only in
    /// `sprig_memory_write_wait_seconds` (OCI 12 Dec: a 5.1 s hold of every
    /// write on a node logged nothing, SE2580). `node` is the node when the
    /// hold began.
    fn log_hold(&self, reason: &'static str, waited: Duration, node: Node, refused: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        if waited < HOLD_LOG_MIN {
            return;
        }
        self.holds_long.fetch_add(1, Relaxed);
        self.holds_unlogged.fetch_add(1, Relaxed);
        if !self.due(&self.hold_log_at, HOLD_LOG_EVERY_MS) {
            return;
        }
        let holds = self.holds_unlogged.swap(0, Relaxed);
        let limit = node.limit.unwrap_or(0);
        let reserve = self.lock().cfg.reserve(limit);
        let mb = |b: u64| b >> 20;
        tracing::warn!(
            reason,
            waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
            refused,
            available_mb = node.available().map_or(0, mb),
            reserve_mb = mb(reserve),
            rss_mb = node.rss.map_or(0, mb),
            limit_mb = mb(limit),
            budget_mb = mb(self.budget()),
            long_holds = holds,
            "writes waited for memory"
        );
    }

    /// How many write holds lasted [`HOLD_LOG_MIN`] or more so far.
    #[must_use]
    pub fn long_holds(&self) -> u64 {
        self.holds_long.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The longest a write waits for memory (`Config::write_wait`).
    #[must_use]
    pub fn write_wait(&self) -> Duration {
        self.lock().cfg.write_wait
    }

    /// The longest a large commit waits for its copies (`Config::commit_wait`).
    #[must_use]
    pub fn commit_wait(&self) -> Duration {
        self.lock().cfg.commit_wait
    }

    /// Whether new writes would wait now ([`Governor::admit_write`]'s
    /// test), for callers that wait asynchronously: a large request before
    /// it is parsed. One atomic load without pressure.
    #[must_use]
    pub fn writes_held_now(&self) -> bool {
        self.pressed() && self.writes_held(Node::probe())
    }

    /// Whether writes wait at `node`: less than the reserve is available.
    fn writes_held(&self, node: Node) -> bool {
        self.note(node) > 0
    }

    /// Notes what `node` says about pressure; runs the hook if pressed.
    /// Returns how many bytes short of the reserve the node is (0: none).
    fn note(&self, node: Node) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        let (Some(limit), Some(avail)) = (node.limit, node.available()) else {
            return 0;
        };
        let reserve = self.lock().cfg.reserve(limit);
        let short = reserve.saturating_sub(avail);
        self.pressed.store(short > 0, Relaxed);
        // The trimmer reads this: short, it gives glibc's free memory back
        // without waiting for a quarter of the heap; near, it trims early
        // (SE2581).
        crate::memory::note_governor_view(avail, reserve);
        if short > 0 && self.due(&self.hook_at, HOOK_EVERY_MS) {
            for f in self
                .on_pressure
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
            {
                f();
            }
        }
        short
    }

    /// Whether `at` (ms since the epoch plus one; 0: never) is at least
    /// `every` ms old; if so it becomes now.
    /// Waits until the node has `bytes` free beyond half the reserve: the
    /// memory a large commit is about to take at once (its copies; a
    /// 400,000-row commit at 2,560 MB came within 19 MB of the cap with a
    /// quarter). The caches made room for its charge already, but what they
    /// gave back stays with the allocator until a trim: meanwhile the
    /// pressure hooks ask for one at most once a second, and `between`
    /// runs every 20 ms (the engine lets applied commits go). Counted as a
    /// write wait. `Err` gives how long it waited (`Config::commit_wait`:
    /// the commit holds its locks meanwhile): refuse the commit, retryably.
    /// Without a known limit, no wait.
    ///
    /// # Errors
    /// The node never had the room within the wait.
    pub fn wait_free(&self, bytes: u64, between: impl FnMut()) -> Result<(), Duration> {
        self.wait_free_with(Node::probe, bytes, between)
    }

    /// [`Governor::wait_free`] with the node as `probe` says.
    ///
    /// # Errors
    /// As for [`Governor::wait_free`].
    pub fn wait_free_with(
        &self,
        probe: impl Fn() -> Node,
        bytes: u64,
        mut between: impl FnMut(),
    ) -> Result<(), Duration> {
        let room = |n: Node| match (n.limit, n.available()) {
            (Some(limit), Some(avail)) => {
                avail >= bytes.saturating_add(self.lock().cfg.reserve(limit) / 2)
            }
            _ => true,
        };
        let first = probe();
        if room(first) {
            return Ok(());
        }
        let started = Instant::now();
        let max = self.commit_wait();
        metrics::counter!("sprig_memory_write_waits_total").increment(1);
        let got = loop {
            if self.due(&self.hook_at, HOOK_EVERY_MS) {
                for f in self
                    .on_pressure
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .iter()
                {
                    f();
                }
            }
            between();
            std::thread::sleep(WRITE_POLL.min(max));
            if room(probe()) {
                break Ok(());
            }
            if started.elapsed() >= max {
                break Err(started.elapsed());
            }
        };
        metrics::histogram!("sprig_memory_write_wait_seconds")
            .record(started.elapsed().as_secs_f64());
        if got.is_err() {
            metrics::counter!("sprig_memory_writes_refused_total").increment(1);
        }
        self.log_hold(
            "a large commit waits for room for its copies",
            started.elapsed(),
            first,
            got.is_err(),
        );
        got
    }

    fn due(&self, at: &std::sync::atomic::AtomicU64, every: u64) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let now = u64::try_from(self.epoch.elapsed().as_millis())
            .unwrap_or(u64::MAX - 1)
            .saturating_add(1);
        let last = at.load(Relaxed);
        (last == 0 || now.saturating_sub(last) >= every)
            && at.compare_exchange(last, now, Relaxed, Relaxed).is_ok()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The budget, bytes.
    #[must_use]
    pub fn budget(&self) -> u64 {
        self.lock().budget
    }

    /// Sets the budget (the engine's starting share). Caches over it
    /// shrink at once.
    pub fn set_budget(&self, bytes: u64) {
        let apply = {
            let mut st = self.lock();
            st.budget = bytes;
            let mut moves = Vec::new();
            fit(&mut st, &mut moves);
            finish(&mut st, &moves)
        };
        run(apply);
    }

    /// Replaces the settings. Caps below a new floor rise at the next
    /// request or tick.
    pub fn set_config(&self, cfg: Config) {
        self.lock().cfg = cfg;
    }

    /// The settings.
    #[must_use]
    pub fn config(&self) -> Config {
        self.lock().cfg.clone()
    }

    /// Adds `m` to `class`, and gives the class `initial` bytes of cap if
    /// that is more than it has (from the free budget only). The member is
    /// told its limit at once.
    pub fn register(&self, class: Class, m: &Arc<dyn Member>, initial: u64) {
        let apply = {
            let mut st = self.lock();
            let free = st.free();
            let s = st.slot(class);
            s.members.push(Arc::downgrade(m));
            let add = initial.saturating_sub(s.cap).min(free);
            s.cap += add;
            let mut moves = Vec::new();
            if add > 0 {
                moves.push(Move {
                    from: None,
                    to: Some(class),
                    bytes: add,
                    reason: Reason::Grow,
                });
            }
            let mut apply = finish(&mut st, &moves);
            if add == 0 {
                apply.extend(limits(&st, class));
            }
            apply
        };
        run(apply);
    }

    /// Room for `bytes` more in `class`: from the free budget first, then
    /// from the classes earlier in the shrink order, each down to its
    /// floor. On success the class's cap rose by `bytes` and its members
    /// were told; on failure nothing changed.
    ///
    /// A pool's request looks at the node first: a burst can outrun the
    /// tick. Under pressure the budget drops by what is short of the
    /// reserve and the caches shrink to fit before any room is given (write
    /// admission: a write set that can't be covered by shrinking caches is
    /// refused, retryably, before the process meets its limit).
    #[must_use]
    pub fn make_room(&self, class: Class, bytes: u64) -> bool {
        let node = if class.is_pool() {
            Node::probe()
        } else {
            Node::default()
        };
        self.make_room_on(class, bytes, node)
    }

    /// [`Governor::make_room`] with the node as `node` says.
    #[must_use]
    pub fn make_room_on(&self, class: Class, bytes: u64, node: Node) -> bool {
        let short = self.note(node);
        let apply = {
            let mut st = self.lock();
            let mut moves = Vec::new();
            // Cut what is short, never below what pools hold and floors
            // keep, at most every 250 ms: the resident set lags evictions
            // (glibc keeps freed memory until a trim), so requests in one
            // burst must not cut again and again for the same shortfall.
            if short > 0 && self.due(&self.cut_at, CUT_EVERY_MS) {
                let least = least(&st);
                let cut = (short / 2).max(st.step());
                let aim = st.assigned().saturating_sub(cut).max(least);
                st.budget = st.budget.min(aim);
                fit(&mut st, &mut moves);
            }
            let Some(more) = room(&mut st, class, bytes) else {
                let apply = finish(&mut st, &moves);
                let s = st.slot(class);
                s.refused += 1;
                s.refused_since += 1;
                metrics::counter!("sprig_memory_refusals_total", "class" => class.name())
                    .increment(1);
                drop(st);
                run(apply);
                return false;
            };
            moves.extend(more);
            finish(&mut st, &moves)
        };
        run(apply);
        true
    }

    /// Charges `bytes` to `class` (a writer buffer, a log tail): within its
    /// cap, or with room made. With `must`, the charge stands even when no
    /// room could be made (the class runs over its cap until it gives
    /// back); otherwise a refusal changes nothing.
    #[must_use = "a charge without `must` may be refused"]
    pub fn charge(&self, class: Class, bytes: u64, must: bool) -> bool {
        {
            let mut st = self.lock();
            let s = st.slot(class);
            if s.charged + bytes <= s.cap {
                s.charged += bytes;
                return true;
            }
        }
        let need = {
            let mut st = self.lock();
            let s = st.slot(class);
            (s.charged + bytes).saturating_sub(s.cap)
        };
        let ok = self.make_room(class, need);
        if ok || must {
            let mut st = self.lock();
            let s = st.slot(class);
            s.charged += bytes;
            s.cap = s.cap.max(s.charged);
        }
        ok
    }

    /// Gives back `bytes` charged to `class`.
    pub fn discharge(&self, class: Class, bytes: u64) {
        let mut st = self.lock();
        let s = st.slot(class);
        s.charged = s.charged.saturating_sub(bytes);
    }

    /// One class's view.
    #[must_use]
    pub fn view(&self, class: Class) -> ClassView {
        let st = self.lock();
        let floor = st.floor(class);
        st.slots.get(&class).map_or(
            ClassView {
                floor,
                ..ClassView::default()
            },
            |s| ClassView {
                cap: s.cap,
                floor,
                used: s.used.max(s.charged),
                charged: s.charged,
                hit_ratio: s.hit_ratio,
                miss_rate: s.miss_rate,
                refused: s.refused,
            },
        )
    }

    /// Whether every cache is at its floor (nothing left to shrink).
    #[must_use]
    pub fn caches_at_floor(&self) -> bool {
        let st = self.lock();
        Class::ALL.into_iter().filter(|c| !c.is_pool()).all(|c| {
            st.slots
                .get(&c)
                .is_none_or(|s| s.cap <= st.floor(c).max(s.charged))
        })
    }

    /// Moves made so far.
    #[must_use]
    pub fn moves(&self) -> u64 {
        self.lock().moves
    }

    /// One round: read the members, follow the node with the budget,
    /// let pools give back, fit the caps in the budget, and move free or
    /// cheap memory to the caches whose misses cost most. Returns the moves.
    #[allow(clippy::must_use_candidate)] // the moves are for tests and logs
    pub fn tick(&self, node: Node, now: Instant) -> Vec<Move> {
        let may_cut = self.note(node) > 0 && self.due(&self.cut_at, CUT_EVERY_MS);
        // Members are read outside the lock.
        let members: Vec<(Class, Vec<Arc<dyn Member>>)> = {
            let mut st = self.lock();
            st.slots
                .iter_mut()
                .map(|(c, s)| {
                    s.members.retain(|w| w.strong_count() > 0);
                    (*c, s.members.iter().filter_map(Weak::upgrade).collect())
                })
                .collect()
        };
        let stats: Vec<(Class, Stats)> = members
            .iter()
            .map(|(c, ms)| {
                let mut t = Stats::default();
                for m in ms {
                    t.add(m.stats());
                }
                (*c, t)
            })
            .collect();
        drop(members);
        let (moves, apply) = {
            let mut st = self.lock();
            let dt = st
                .last_tick
                .map_or(1.0, |t| now.saturating_duration_since(t).as_secs_f64())
                .max(0.001);
            st.last_tick = Some(now);
            for (c, t) in stats {
                observe(st.slot(c), t, dt);
            }
            let moves = plan(&mut st, node, may_cut);
            let apply = finish(&mut st, &moves);
            (moves, apply)
        };
        run(apply);
        self.report(node);
        moves
    }

    fn report(&self, node: Node) {
        let st = self.lock();
        metrics::gauge!("sprig_memory_budget_bytes").set(st.budget as f64);
        metrics::gauge!("sprig_memory_free_bytes").set(st.free() as f64);
        if let Some(l) = node.limit {
            metrics::gauge!("sprig_memory_limit_bytes").set(l as f64);
        }
        for (c, s) in &st.slots {
            let n = c.name();
            metrics::gauge!("sprig_memory_class_cap_bytes", "class" => n).set(s.cap as f64);
            metrics::gauge!("sprig_memory_class_used_bytes", "class" => n)
                .set(s.used.max(s.charged) as f64);
            metrics::gauge!("sprig_memory_class_miss_read_bytes_per_second", "class" => n)
                .set(s.miss_rate);
            if let Some(h) = s.hit_ratio {
                metrics::gauge!("sprig_memory_class_hit_ratio", "class" => n).set(h);
            }
            metrics::counter!("sprig_memory_class_miss_read_bytes_total", "class" => n)
                .absolute(s.last.miss_bytes);
        }
    }
}

/// Folds a member reading into the slot: use, hit ratio and miss rate over
/// `dt` seconds.
fn observe(s: &mut Slot, t: Stats, dt: f64) {
    let hits = t.hits.saturating_sub(s.last.hits);
    let misses = t.misses.saturating_sub(s.last.misses);
    let bytes = t.miss_bytes.saturating_sub(s.last.miss_bytes);
    s.hit_ratio = (hits + misses > 0).then(|| hits as f64 / (hits + misses) as f64);
    let rate = bytes as f64 / dt;
    // Smoothed over a few ticks, so one burst doesn't move memory.
    s.miss_rate = if s.last == Stats::default() {
        rate
    } else {
        0.5 * s.miss_rate + 0.5 * rate
    };
    s.used = t.used;
    s.last = t;
}

/// What the budget can't go below: what pools hold, what is charged, and
/// every floor.
fn least(st: &State) -> u64 {
    Class::ALL
        .into_iter()
        .map(|c| {
            let held = st.slots.get(&c).map_or(0, |s| {
                if c.is_pool() {
                    s.used.max(s.charged)
                } else {
                    s.charged
                }
            });
            held.max(st.floor(c))
        })
        .sum()
}

/// Room for `bytes` in `class`: the moves, or `None` (nothing changed).
fn room(st: &mut State, class: Class, bytes: u64) -> Option<Vec<Move>> {
    let mut moves = Vec::new();
    let mut need = bytes;
    let free = st.free().min(need);
    if free > 0 {
        moves.push(Move {
            from: None,
            to: Some(class),
            bytes: free,
            reason: Reason::Request,
        });
        need -= free;
    }
    let rank = st.cfg.rank(class);
    let mut taken: Vec<(Class, u64)> = Vec::new();
    for c in st.cfg.shrinkable() {
        if need == 0 {
            break;
        }
        if st.cfg.rank(c) >= rank || c == class {
            continue;
        }
        let t = st.take(c, need);
        if t > 0 {
            taken.push((c, t));
            moves.push(Move {
                from: Some(c),
                to: Some(class),
                bytes: t,
                reason: Reason::Request,
            });
            need -= t;
        }
    }
    if need > 0 {
        for (c, t) in taken {
            st.slot(c).cap += t;
        }
        return None;
    }
    // What was taken from others is no longer theirs: the budget's total
    // doesn't change.
    st.slot(class).cap += bytes;
    Some(moves)
}

/// Shrinks caches, in order, until the caps fit in the budget.
fn fit(st: &mut State, moves: &mut Vec<Move>) {
    let mut over = st.assigned().saturating_sub(st.budget);
    for c in st.cfg.shrinkable() {
        if over == 0 {
            break;
        }
        let t = st.take(c, over);
        if t > 0 {
            moves.push(Move {
                from: Some(c),
                to: None,
                bytes: t,
                reason: Reason::Pressure,
            });
            over -= t;
        }
    }
}

/// A class wants more: its cache is near full and its misses cost reads,
/// or it was refused room since the last tick.
fn wants(st: &State, c: Class, s: &Slot) -> bool {
    s.refused_since > 0
        || (!c.is_pool()
            && s.used >= s.cap.saturating_mul(9) / 10
            && s.miss_rate >= st.cfg.min_miss_rate)
}

/// The tick's policy (no member calls): budget, decay, fit, grow,
/// rebalance.
#[allow(clippy::too_many_lines)] // five steps, in order
fn plan(st: &mut State, node: Node, may_cut: bool) -> Vec<Move> {
    let mut moves = Vec::new();
    let step = st.step();

    // 1. The budget follows the node.
    let any_wants = st.slots.iter().any(|(c, s)| wants(st, *c, s));
    if let (Some(limit), Some(avail)) = (node.limit, node.available()) {
        let reserve = st.cfg.reserve(limit);
        // Growth stops where the caches would meet the memory the governor
        // doesn't size (the process's own heap, threads, requests): the
        // resident set less what the members report holding (SE907).
        // Charges are estimates, not yet resident, so they don't count as
        // governed here.
        let held: u64 = st.slots.values().map(|s| s.used).sum();
        let other_now = node.rss.unwrap_or(0).saturating_sub(held);
        // A pool's use is mostly what it was charged ahead: a large
        // transaction's write set is charged with its commit's copies
        // before they exist, so while pools hold much, the resident set
        // less `held` understates the memory outside the governor, and
        // the ceiling grew with every charge (a 400,000-row UPDATE at
        // 1280 MB grew the budget 548 -> 723 MB, then its commit got the
        // node killed). That memory is taken from the last look while the
        // pools held little.
        let pools: u64 = st
            .slots
            .iter()
            .filter(|(c, _)| c.is_pool())
            .map(|(_, s)| s.used.max(s.charged))
            .sum();
        if pools <= QUIET_POOLS_STEPS * step {
            st.other_quiet = Some(other_now);
        }
        let other = other_now.max(st.other_quiet.unwrap_or(0));
        let ceiling = limit.saturating_sub(reserve).saturating_sub(other);
        let max = (limit / 100 * st.cfg.max_pct).min(ceiling);
        // The budget never drops below what pools hold and floors keep.
        let least = least(st);
        // The first look at the node also brings a starting share that is
        // already past the ceiling down to it: nothing was evicted yet, so
        // the memory it frees goes back at once (SE907).
        if !st.clamped {
            st.clamped = true;
            if st.budget > max {
                st.budget = max.max(least);
            }
        }
        if avail < reserve {
            // Half of what is short, at most every 2 s (see CUT_EVERY_MS).
            if may_cut {
                let cut = ((reserve - avail) / 2).max(step);
                st.budget = st.budget.saturating_sub(cut).max(least);
            }
        } else if avail > reserve + 2 * step && any_wants && st.budget < max {
            st.budget = (st.budget + step).min(max);
        }
    }

    // 2. Pools give back what they don't use: only once they use less
    // than a quarter of their cap, keeping twice their use and a step, so
    // a busy pool doesn't ask for room on every request.
    for c in Class::ALL.into_iter().filter(|c| c.is_pool()) {
        let floor = st.floor(c);
        if let Some(s) = st.slots.get_mut(&c) {
            let held = s.used.max(s.charged);
            let keep = floor.max(held * 2 + step);
            if s.refused_since == 0 && held < s.cap / 4 && s.cap > keep {
                let t = s.cap - keep;
                s.cap = keep;
                moves.push(Move {
                    from: Some(c),
                    to: None,
                    bytes: t,
                    reason: Reason::Decay,
                });
            }
        }
    }

    // 3. Fit in the budget.
    fit(st, &mut moves);

    // 4. Free budget to the caches that want it, costliest misses first.
    let mut wanting: Vec<(Class, f64)> = st
        .slots
        .iter()
        .filter(|(c, s)| !c.is_pool() && wants(st, **c, s))
        .map(|(c, s)| (*c, s.miss_rate))
        .collect();
    wanting.sort_by(|a, b| b.1.total_cmp(&a.1));
    for (c, _) in &wanting {
        let give = st.free().min(step);
        if give == 0 {
            break;
        }
        st.slot(*c).cap += give;
        moves.push(Move {
            from: None,
            to: Some(*c),
            bytes: give,
            reason: Reason::Grow,
        });
    }

    // 5. No free budget: a step from the cheapest cache to the costliest.
    if st.free() < step
        && let Some(&(to, cost)) = wanting.first()
    {
        let giver = st
            .slots
            .iter()
            .filter(|(c, s)| {
                **c != to
                    && !c.is_pool()
                    && s.cap.saturating_sub(st.floor(**c).max(s.charged)) >= step
                    // Only caches that read, or that hold much less than
                    // their cap: memtables and buffers that are busy stay.
                    && (s.hit_ratio.is_some() || s.used < s.cap / 2)
            })
            .min_by(|a, b| {
                a.1.miss_rate
                    .total_cmp(&b.1.miss_rate)
                    .then(st.cfg.rank(*a.0).cmp(&st.cfg.rank(*b.0)))
            })
            .map(|(c, s)| (*c, s.miss_rate));
        if let Some((from, low)) = giver
            && cost > low * st.cfg.rebalance_ratio
        {
            let t = st.take(from, step);
            st.slot(to).cap += t;
            if t > 0 {
                moves.push(Move {
                    from: Some(from),
                    to: Some(to),
                    bytes: t,
                    reason: Reason::Rebalance,
                });
            }
        }
    }

    for s in st.slots.values_mut() {
        s.refused_since = 0;
    }
    moves
}

/// Counts and logs `moves`, and lists the limits to tell members.
fn finish(st: &mut State, moves: &[Move]) -> Apply {
    let mut touched: Vec<Class> = Vec::new();
    for m in moves {
        st.moves += 1;
        let from = m.from.map_or("free", Class::name);
        let to = m.to.map_or("free", Class::name);
        metrics::counter!("sprig_memory_moves_total", "from" => from, "to" => to, "reason" => m.reason.name())
            .increment(1);
        metrics::counter!("sprig_memory_moved_bytes_total", "from" => from, "to" => to, "reason" => m.reason.name())
            .increment(m.bytes);
        if m.reason != Reason::Decay && m.bytes >= 1 << 20 {
            tracing::debug!(
                from,
                to,
                mb = m.bytes >> 20,
                reason = m.reason.name(),
                "memory moved"
            );
        }
        for c in [m.from, m.to].into_iter().flatten() {
            if !touched.contains(&c) {
                touched.push(c);
            }
        }
    }
    touched.into_iter().flat_map(|c| limits(st, c)).collect()
}

/// The limits of `c`'s members: its cap less what is charged, split by
/// what each holds (evenly when none holds anything).
fn limits(st: &State, c: Class) -> Apply {
    let Some(s) = st.slots.get(&c) else {
        return Vec::new();
    };
    let live: Vec<Arc<dyn Member>> = s.members.iter().filter_map(Weak::upgrade).collect();
    if live.is_empty() {
        return Vec::new();
    }
    let cap = s.cap.saturating_sub(s.charged);
    if live.len() == 1 {
        return live.into_iter().map(|m| (m, cap)).collect();
    }
    let used: Vec<u64> = live.iter().map(|m| m.stats().used).collect();
    let total: u64 = used.iter().sum();
    let n = live.len() as u64;
    live.into_iter()
        .zip(used)
        .map(|(m, u)| {
            let share = if total == 0 {
                cap / n
            } else {
                u128::from(cap)
                    .saturating_mul(u128::from(u))
                    .checked_div(u128::from(total))
                    .and_then(|v| u64::try_from(v).ok())
                    .unwrap_or(cap / n)
            };
            (m, share)
        })
        .collect()
}

fn run(apply: Apply) {
    for (m, b) in apply {
        m.set_limit(b);
    }
}

static GLOBAL: OnceLock<Arc<Governor>> = OnceLock::new();

/// The process's governor, if one was installed.
#[must_use]
pub fn global() -> Option<&'static Arc<Governor>> {
    GLOBAL.get()
}

/// Installs `g` as the process's governor (the first call wins) and
/// starts its thread, ticking every `every`. Returns the installed one.
#[must_use]
pub fn install(g: Arc<Governor>, every: Duration) -> &'static Arc<Governor> {
    let mut started = false;
    let got = GLOBAL.get_or_init(|| {
        started = true;
        g
    });
    if started {
        let g = Arc::clone(got);
        let spawned = std::thread::Builder::new()
            .name("sprig-memgov".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(every);
                    let _ = g.tick(Node::probe(), Instant::now());
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(error = %e, "the memory governor's thread didn't start: caps stay where they are");
        }
    }
    got
}

#[cfg(test)]
mod tests;
