//! The node's memory governor in the gateway (SE890): its settings, its
//! start, and the vector indexes' seam to it.
//!
//! - The governor ([`sprig_common::memgov`]) is created and installed when
//!   the node's engine opens ([`governor`]); its budget starts at the
//!   engine's share (`SPRIGDB_ENGINE_MB`, else 40% of the process's limit)
//!   and then follows the node.
//! - `memory.*` settings (process scope, live) set its shrink order, floors,
//!   reserve and ceiling; [`follow`] re-reads them every few seconds.
//! - Vector graphs take their memory from the engine's index pool, which
//!   asks the governor for room; they read the governor's reserve through
//!   [`node_pressed_by`] instead of computing free memory themselves, and
//!   are shed once every cache is at its floor and the node is still short
//!   ([`caches_exhausted_and_pressed`]).

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use sprig_common::ids::DcId;
use sprig_common::memgov::{self, Config, Governor};
use sprig_settings::{Apply, HardBounds, LiveSettings, Scopes, Setting, SettingCtx};

/// How often the governor ticks.
pub(crate) const TICK: Duration = Duration::from_millis(500);
/// How often the settings are re-read.
const FOLLOW_EVERY: Duration = Duration::from_secs(5);

/// The LLD chapter that owns the keys (57, the engine core).
const OWNER: u8 = 57;

macro_rules! num {
    ($NAME:ident, $key:literal, $default:expr, $min:expr, $max:expr, $doc:literal) => {
        #[doc = concat!("`", $key, "`.")]
        pub(crate) static $NAME: Setting<u64> = Setting {
            key: $key,
            default: $default,
            scopes: Scopes::PROCESS,
            hard: HardBounds::range($min, $max),
            apply: Apply::Live,
            operator_only: true,
            owner: OWNER,
            doc: $doc,
        };
        sprig_settings::register!($NAME);
    };
}

num!(
    MAX_PCT,
    "memory.max_pct",
    75,
    10,
    95,
    "The most of the process's memory limit the node's memory governor gives the engine's caches and pools, percent"
);
num!(
    RESERVE_PCT,
    "memory.reserve_pct",
    15,
    0,
    50,
    "Memory the governor keeps free on the node, percent of the limit; below it caches shrink in memory.shrink_order"
);
num!(
    RESERVE_MIN_MB,
    "memory.reserve_min_mb",
    512,
    0,
    1_048_576,
    "The least memory the governor keeps free, MiB (never more than a quarter of the limit)"
);

num!(
    WRITE_WAIT_MS,
    "memory.write_wait_ms",
    30_000,
    0,
    600_000,
    "The longest a write waits while the node is short of memory before it is refused with 39003, retryably, ms (write admission)"
);

num!(
    COMMIT_WAIT_MS,
    "memory.commit_wait_ms",
    10_000,
    0,
    600_000,
    "The longest a large commit (copies of 32 MiB or more) waits for the node to have its memory free before it is refused with 39003 and rolled back, ms; it holds its row locks meanwhile"
);

num!(
    PLAIN_CACHE_MB,
    "stream.plain_cache_mb",
    64,
    0,
    1_048_576,
    "With encryption at rest, the decrypted bytes of stream segments, note blobs and change-log segments a node keeps in memory, MiB (0: off): reads of the same stream bytes decrypt them once"
);

/// Applies `stream.plain_cache_mb` to the sealed files' plaintext cache
/// (SE2077) and exports its counts.
#[allow(clippy::cast_precision_loss)]
fn plain_cache(live: &LiveSettings, dc: &DcId) {
    use sprig_engine::crypt::plain_cache;
    let want = live
        .get(&PLAIN_CACHE_MB, &SettingCtx::process(dc))
        .saturating_mul(1 << 20);
    if want != plain_cache::capacity() {
        tracing::info!(mb = want >> 20, "stream.plain_cache_mb");
        plain_cache::set_capacity(want);
    }
    let s = plain_cache::stats();
    metrics::gauge!("sprig_stream_plain_cache_bytes").set(s.used as f64);
    metrics::counter!("sprig_stream_plain_cache_hits_total").absolute(s.hits);
    metrics::counter!("sprig_stream_plain_cache_misses_total").absolute(s.misses);
    metrics::counter!("sprig_stream_plain_cache_evictions_total").absolute(s.evictions);
}

/// `memory.shrink_order`.
pub(crate) static SHRINK_ORDER: Setting<Cow<'static, str>> = Setting {
    key: "memory.shrink_order",
    default: Cow::Borrowed(
        "vector_hot,block_cache,vector_links,fulltext_writer,raft_tail,vector_compressed,memtables",
    ),
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "The order caches give memory back under pressure, first first (vector_hot, block_cache, vector_links, fulltext_writer, raft_tail, vector_compressed, memtables); the query, txn and index pools come after every cache",
};
sprig_settings::register!(SHRINK_ORDER);

/// `memory.floors_mb`.
pub(crate) static FLOORS_MB: Setting<Cow<'static, str>> = Setting {
    key: "memory.floors_mb",
    default: Cow::Borrowed("block_cache=32,memtables=32,query=16,txn=8"),
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: OWNER,
    doc: "The least memory each class keeps, as class=MiB pairs (the classes of memory.shrink_order, and query, txn, index)",
};
sprig_settings::register!(FLOORS_MB);

/// The governor's settings from `live` (process scope in `dc`). A value
/// that doesn't parse keeps the default and is reported.
pub(crate) fn config_from(live: &LiveSettings, dc: &DcId) -> Config {
    let ctx = SettingCtx::process(dc);
    let mut c = Config {
        max_pct: live.get(&MAX_PCT, &ctx),
        reserve_pct: live.get(&RESERVE_PCT, &ctx),
        reserve_min: live.get(&RESERVE_MIN_MB, &ctx) << 20,
        write_wait: Duration::from_millis(live.get(&WRITE_WAIT_MS, &ctx)),
        commit_wait: Duration::from_millis(live.get(&COMMIT_WAIT_MS, &ctx)),
        ..Config::default()
    };
    let order = live.get(&SHRINK_ORDER, &ctx);
    match Config::parse_order(&order) {
        Ok(o) => c.order = o,
        Err(e) => sprig_settings::not_applied(SHRINK_ORDER.key, &e),
    }
    let floors = live.get(&FLOORS_MB, &ctx);
    match Config::parse_floors(&floors) {
        Ok(f) => c.floors = f,
        Err(e) => sprig_settings::not_applied(FLOORS_MB.key, &e),
    }
    c
}

/// The node's governor, created and installed on the first call, with a
/// budget of `engine_bytes`.
pub(crate) fn governor(engine_bytes: u64) -> Arc<Governor> {
    if let Some(g) = memgov::global() {
        return Arc::clone(g);
    }
    let g = Governor::new(engine_bytes, Config::default());
    // The governor never trims the allocator itself: under pressure it asks
    // the process's one malloc trimmer (sprig-common memory.rs, SE825),
    // which keeps its own gaps and cost rule.
    g.on_pressure(sprig_common::memory::request_trim);
    let got = memgov::install(g, TICK);
    tracing::info!(
        budget_mb = got.budget() >> 20,
        "memory governor started: caches and pools follow the node's load"
    );
    Arc::clone(got)
}

/// How often [`report_on`] looks.
const REPORT_EVERY: Duration = Duration::from_secs(5);

/// Logs where the node's memory is, every few seconds: at `info` while the
/// process holds more than half its limit, else at `debug`. The engine's
/// classes, the pending overlay (commits not yet applied), the Raft log in
/// memory and the apply backlog, and the platform allocator's own counts.
pub(crate) fn report_on(eng: &sprig_engine::Engine) {
    static STARTED: OnceLock<()> = OnceLock::new();
    if STARTED.set(()).is_err() {
        return;
    }
    let eng = eng.clone();
    let spawned = std::thread::Builder::new()
        .name("sprig-memgov-report".into())
        .spawn(move || {
            loop {
                std::thread::sleep(REPORT_EVERY);
                report(&eng);
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "the memory report thread didn't start");
    }
}

fn report(eng: &sprig_engine::Engine) {
    use memgov::Class;
    let node = memgov::Node::probe();
    let (Some(limit), Some(rss)) = (node.limit, node.rss) else {
        return;
    };
    let mb = |b: u64| b >> 20;
    let loud = rss > limit / 2;
    if !loud && !tracing::enabled!(tracing::Level::DEBUG) {
        return;
    }
    let shared = eng.txn_shared();
    let pending = shared.pending_bytes() as u64;
    let versions = shared.pending_versions();
    let budgets = eng.budgets();
    let (log_mem, backlog_n, backlog, inbox_n, inbox) =
        crate::node_engine::raft_node().map_or((0, 0, 0, 0, 0), |n| {
            let (bn, bb) = n.apply_backlog();
            let (inn, ib) = n.inbox_backlog();
            (n.log_mem_bytes() as u64, bn, bb, inn, ib)
        });
    let classes: String = memgov::global().map_or_else(String::new, |g| {
        [
            Class::BlockCache,
            Class::Memtables,
            Class::RaftTail,
            Class::FulltextWriter,
            Class::Txn,
            Class::Query,
            Class::Index,
        ]
        .into_iter()
        .fold(String::new(), |mut out, c| {
            use std::fmt::Write as _;
            let v = g.view(c);
            let _ = write!(out, "{c}={}/{} ", mb(v.used), mb(v.cap));
            out
        })
    });
    let budget = memgov::global().map_or(0, |g| g.budget());
    // glibc's counts walk every arena: only when the report is loud.
    let malloc = if loud {
        sprig_common::memory::malloc_stats()
            .map_or_else(String::new, |m| format!("{}/{}", mb(m.in_use), mb(m.free)))
    } else {
        String::new()
    };
    macro_rules! line {
        ($lvl:ident) => {
            tracing::$lvl!(
                rss_mb = mb(rss),
                limit_mb = mb(limit),
                budget_mb = mb(budget),
                classes_used_cap_mb = %classes.trim_end(),
                txn_pool_mb = mb(budgets.txn.used()),
                pending_mb = mb(pending),
                pending_versions = versions,
                raft_log_mb = mb(log_mem),
                apply_backlog_entries = backlog_n,
                apply_backlog_mb = mb(backlog),
                inbox_frames = inbox_n,
                inbox_mb = mb(inbox),
                glibc_in_use_free_mb = %malloc,
                "memory report"
            )
        };
    }
    if loud {
        line!(info);
    } else {
        line!(debug);
    }
}

static FOLLOWING: OnceLock<()> = OnceLock::new();

/// Re-reads the `memory.*` settings into the governor every few seconds
/// (once per process; the tenant registry's start calls it), and
/// `stream.plain_cache_mb` into the plaintext cache.
pub(crate) fn follow(live: &LiveSettings) {
    if FOLLOWING.set(()).is_err() {
        return;
    }
    let live = live.clone();
    let spawned = std::thread::Builder::new()
        .name("sprig-memgov-cfg".into())
        .spawn(move || {
            let dc = live.stores().dc_id().clone();
            loop {
                if let Some(g) = memgov::global() {
                    let c = config_from(&live, &dc);
                    if c != g.config() {
                        tracing::info!(order = ?c.order, max_pct = c.max_pct, reserve_pct = c.reserve_pct, "memory governor settings changed");
                        g.set_config(c);
                    }
                }
                plain_cache(&live, &dc);
                std::thread::sleep(FOLLOW_EVERY);
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "memory.* settings won't be followed: their defaults stay");
    }
}

/// Whether the node's limit and use are known (Linux).
pub(crate) fn node_known() -> bool {
    memgov::Node::probe().available().is_some()
}

/// Whether taking `extra` more bytes would leave less than the governor's
/// reserve available. Unknown (not Linux): no.
pub(crate) fn node_pressed_by(extra: u64) -> bool {
    #[cfg(test)]
    if super::vector::PRESSED.load(std::sync::atomic::Ordering::Relaxed) {
        return true;
    }
    let node = memgov::Node::probe();
    let (Some(limit), Some(avail)) = (node.limit, node.available()) else {
        return false;
    };
    let cfg = memgov::global().map_or_else(Config::default, |g| g.config());
    avail.saturating_sub(extra) < cfg.reserve(limit)
}

/// What a large request holds while it runs, per byte of its text: its
/// tokens, syntax tree, rows, write set and the commit's copies. Measured on
/// the capped bulk load: sysbench's 512 KiB multi-row `INSERT`s moved the
/// process's Rust heap by about 50 MB each on average, with peaks of about
/// twice that (SE906).
const LARGE_REQUEST_FACTOR: u64 = 192;

/// Write admission for a large request (a bulk load's multi-row
/// statement), before it is parsed (SE900, SE906): its working set
/// ([`LARGE_REQUEST_FACTOR`] times its size, at most a quarter of the
/// budget) is charged to the governor's query class, so the caches make
/// room for it before it runs instead of the process growing past its
/// limit. While the node is short of memory, or no room can be made, it
/// waits here holding only its text, at most `memory.write_wait_ms`; then
/// it runs with a charge that stands (its first write is admitted again in
/// the engine, which refuses it if the node is still short). The guard
/// gives the charge back when the request ends.
pub(crate) async fn admit_large(size: usize) -> Option<Charge> {
    let g = memgov::global()?;
    let class = memgov::Class::Query;
    let bytes = (size as u64)
        .saturating_mul(LARGE_REQUEST_FACTOR)
        .min(g.budget() / 4);
    let started = std::time::Instant::now();
    let max = g.write_wait();
    let mut waited = false;
    loop {
        if !g.writes_held_now() && g.charge(class, bytes, false) {
            break;
        }
        if started.elapsed() >= max {
            let _ = g.charge(class, bytes, true);
            break;
        }
        if !waited {
            waited = true;
            metrics::counter!("sprig_memory_large_request_waits_total").increment(1);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Some(Charge { class, bytes })
}

/// Under a governor: every cache is at its floor and the node is still
/// under pressure, so pools' holders (vector graphs) shed what they can.
pub(crate) fn caches_exhausted_and_pressed() -> bool {
    // The node's real state only (not the tests' `PRESSED` switch, which
    // stands for "past the engine's budget" in vec-graph's tests).
    memgov::global().is_some_and(|g| g.caches_at_floor() && g.pressed())
}

/// Bytes charged to the node's governor for as long as this lives: a
/// full-text writer's buffer ([`Charge::new`], always stands) or a
/// transient copy such as a vector graph's save or compaction
/// ([`transient`], only with room).
#[derive(Debug)]
pub(crate) struct Charge {
    class: memgov::Class,
    bytes: u64,
}

impl Charge {
    /// Charges `bytes` to `class` (nothing without a governor).
    pub(crate) fn new(class: memgov::Class, bytes: u64) -> Self {
        let bytes = match memgov::global() {
            Some(g) => {
                let _ = g.charge(class, bytes, true);
                bytes
            }
            None => 0,
        };
        Self { class, bytes }
    }
}

/// Room for a transient copy of `bytes` (a vector graph's save copy, a
/// compaction's second graph): a guard holding it until dropped, or `None`
/// when the node has none even after the caches before the index pool
/// shrank (the caller waits and tries again later, as a refused steady
/// charge does). Under the governor the bytes are charged to the `index`
/// class, which every cache gives room to; without one, `None` when taking
/// them would leave less than the governor's reserve (cgroup-aware:
/// [`memgov::Node::probe`]).
pub(crate) fn transient(bytes: u64) -> Option<Charge> {
    let class = memgov::Class::Index;
    match memgov::global() {
        Some(g) => g
            .charge(class, bytes, false)
            .then_some(Charge { class, bytes }),
        None => (!node_pressed_by(bytes)).then_some(Charge { class, bytes: 0 }),
    }
}

impl Charge {
    /// `bytes` of the query class, only with room (the caches before the
    /// pools shrink for it first): a guard, or `None` when none could be
    /// made. Without a governor, a guard holding nothing (SE1111).
    pub(crate) fn with_room(bytes: u64) -> Option<Self> {
        let class = memgov::Class::Query;
        match memgov::global() {
            Some(g) => g
                .charge(class, bytes, false)
                .then_some(Self { class, bytes }),
            None => Some(Self { class, bytes: 0 }),
        }
    }

    /// `more` bytes on top, only with room. `false`: none could be made
    /// (what the guard holds stays). Without a governor, always room.
    pub(crate) fn grow(&mut self, more: u64) -> bool {
        let Some(g) = memgov::global() else {
            return true;
        };
        if !g.charge(self.class, more, false) {
            return false;
        }
        self.bytes += more;
        true
    }

    /// Bytes this guard holds from the governor (0 without one).
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// A guard holding nothing (tests' roomy node).
    #[cfg(test)]
    pub(crate) fn none() -> Self {
        Self {
            class: memgov::Class::Index,
            bytes: 0,
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.bytes > 0
            && let Some(g) = memgov::global()
        {
            g.discharge(self.class, self.bytes);
        }
    }
}
