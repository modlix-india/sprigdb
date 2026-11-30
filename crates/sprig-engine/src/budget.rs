//! Memory budgets: the engine's share of node memory, split into pools.
//!
//! The split below is where the engine *starts*. Under a node's memory
//! governor ([`sprig_common::memgov`], SE890) none of it is fixed: the
//! governor moves memory between the caches and pools from what is free on
//! the node and what queries hit, and shrinks caches before anything fails.
//!
//! | Budget | Starting share of the engine | Mechanism |
//! |---|---|---|
//! | Block cache | 40% | RocksDB's `HyperClock` cache, resized live |
//! | Memtables | 15% | RocksDB's write buffer manager, charged to the cache, resized live |
//! | Log buffers | 5% | raft-engine's index and the commit queue |
//! | Transactions | 10% | [`Pool`]: write sets, the lock table, pending versions |
//! | Queries | 20% | [`Pool`]: reader permits for scans and operators |
//! | Apply-time indexes | 10% | [`Pool`]: graphs and full-text buffers |
//!
//! A [`Pool::try_acquire`] past the pool's limit asks the governor for room
//! (it shrinks caches in the node's shrink order); only when none can be
//! made does it fail, and the caller spills or refuses with the protocol's
//! error. Without a governor the limits are fixed, as before.
//!
//! **Tenants** share the query pool. A tenant's share is bounded only
//! while the pool is contended (a request was refused in the last second):
//! then each tenant holds at most its fair part, the pool over the tenants
//! holding memory, and never less than `tenant_query_pct` of it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Instant;

use sprig_common::memgov::{self, Class, Governor, Member};

/// How the engine's memory is split at the start.
#[derive(Debug, Clone, PartialEq)]
pub struct BudgetConfig {
    /// The engine's memory in MiB.
    pub engine_mb: u64,
    /// Block cache share, percent.
    pub block_cache_pct: u64,
    /// Memtable share, percent.
    pub memtable_pct: u64,
    /// Log buffer share, percent.
    pub log_pct: u64,
    /// Transaction share, percent.
    pub txn_pct: u64,
    /// Query share, percent.
    pub query_pct: u64,
    /// Apply-time index share, percent.
    pub index_pct: u64,
    /// Under contention, the least share of the query pool a tenant may
    /// hold, percent.
    pub tenant_query_pct: u64,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            engine_mb: 1024,
            block_cache_pct: 40,
            memtable_pct: 15,
            log_pct: 5,
            txn_pct: 10,
            query_pct: 20,
            index_pct: 10,
            tenant_query_pct: 25,
        }
    }
}

impl BudgetConfig {
    /// The default split of `share_pct` percent of a node with
    /// `node_memory_mb`.
    #[must_use]
    pub fn for_node(node_memory_mb: u64, share_pct: u64) -> Self {
        Self {
            engine_mb: node_memory_mb * share_pct / 100,
            ..Self::default()
        }
    }

    /// The engine's memory in bytes.
    #[must_use]
    pub fn engine_bytes(&self) -> u64 {
        self.engine_mb << 20
    }

    fn bytes(&self, pct: u64) -> u64 {
        self.engine_bytes() * pct / 100
    }
}

/// A pool asks the governor for at least this much room at a time.
const ROOM_STEP: u64 = 16 << 20;
/// A refusal counts as contention for this long, ms.
const CONTENDED_MS: u64 = 1000;

fn millis_now() -> u64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let e = *EPOCH.get_or_init(Instant::now);
    u64::try_from(e.elapsed().as_millis())
        .unwrap_or(u64::MAX)
        .max(1)
}

/// A byte budget that hands out permits. Pools nest: a permit from a child
/// is charged to every ancestor too.
#[derive(Debug)]
pub struct Pool {
    name: String,
    limit: AtomicU64,
    used: AtomicU64,
    peak: AtomicU64,
    refused: AtomicU64,
    parent: Option<Arc<Pool>>,
    /// The governor and class that size this pool.
    gov: OnceLock<(Arc<Governor>, Class)>,
    /// When a request was last refused here (ms since the process's
    /// epoch; 0: never).
    refused_at: AtomicU64,
    /// Children holding memory now.
    active: AtomicU64,
    /// A tenant child: the least share of the parent it keeps under
    /// contention, percent (0: not a tenant child).
    tenant_pct: u64,
}

impl Pool {
    /// A top-level pool.
    #[must_use]
    pub fn new(name: impl Into<String>, limit: u64) -> Arc<Self> {
        Self::with_parent(name, limit, None, 0)
    }

    fn with_parent(
        name: impl Into<String>,
        limit: u64,
        parent: Option<Arc<Pool>>,
        tenant_pct: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            name: name.into(),
            limit: AtomicU64::new(limit),
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            parent,
            gov: OnceLock::new(),
            refused_at: AtomicU64::new(0),
            active: AtomicU64::new(0),
            tenant_pct,
        })
    }

    /// Puts the pool under `gov` as `class`: its limit becomes the
    /// governor's, and a request past it asks for room.
    pub fn govern(self: &Arc<Self>, gov: &Arc<Governor>, class: Class) {
        if self.gov.set((Arc::clone(gov), class)).is_ok() {
            let m: Arc<dyn Member> = Arc::clone(self) as Arc<dyn Member>;
            gov.register(class, &m, self.limit());
        }
    }

    /// The governor sizing this pool, if any.
    #[must_use]
    pub fn governor(&self) -> Option<&Arc<Governor>> {
        self.gov.get().map(|(g, _)| g)
    }

    /// The pool's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Its limit in bytes now.
    #[must_use]
    pub fn limit(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }

    /// Bytes held now.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    /// The most bytes ever held at once.
    #[must_use]
    pub fn peak(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }

    /// Requests refused because they didn't fit.
    #[must_use]
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    /// Whether a request was refused here in the last second.
    #[must_use]
    pub fn contended(&self) -> bool {
        let at = self.refused_at.load(Ordering::Relaxed);
        at != 0 && millis_now().saturating_sub(at) < CONTENDED_MS
    }

    fn refuse(&self) -> bool {
        self.refused.fetch_add(1, Ordering::Relaxed);
        self.refused_at.store(millis_now(), Ordering::Relaxed);
        false
    }

    /// Asks the governor for room for `need` more bytes: a step at a time
    /// when it can, else just what is needed.
    fn grow_limit(&self, need: u64) -> bool {
        match self.gov.get() {
            Some((g, class)) => {
                (need < ROOM_STEP && g.make_room(*class, ROOM_STEP)) || g.make_room(*class, need)
            }
            None => false,
        }
    }

    /// Under contention, the most a tenant child may hold.
    fn fair_share(&self, parent: &Pool) -> u64 {
        let limit = parent.limit();
        let active = parent.active.load(Ordering::Relaxed).max(1);
        (limit / active).max(limit / 100 * self.tenant_pct)
    }

    fn charge(&self, bytes: u64) -> bool {
        if self.tenant_pct > 0
            && let Some(p) = &self.parent
            && p.contended()
            && self.used().saturating_add(bytes) > self.fair_share(p)
        {
            return self.refuse();
        }
        let mut cur = self.used.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_add(bytes);
            let limit = self.limit();
            if next > limit {
                if self.grow_limit(next - limit) {
                    cur = self.used.load(Ordering::Relaxed);
                    continue;
                }
                return self.refuse();
            }
            match self
                .used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => {
                    self.peak.fetch_max(next, Ordering::Relaxed);
                    break;
                }
                Err(c) => cur = c,
            }
        }
        if let Some(p) = &self.parent {
            if !p.charge(bytes) {
                self.used.fetch_sub(bytes, Ordering::AcqRel);
                return false;
            }
            if cur == 0 && bytes > 0 {
                p.active.fetch_add(1, Ordering::Relaxed);
            }
        }
        true
    }

    fn release(&self, bytes: u64) {
        let before = self.used.fetch_sub(bytes, Ordering::AcqRel);
        if let Some(p) = &self.parent {
            if before == bytes && bytes > 0 {
                p.active.fetch_sub(1, Ordering::Relaxed);
            }
            p.release(bytes);
        }
    }

    /// A permit for `bytes`, if it fits here and in every ancestor.
    #[must_use]
    pub fn try_acquire(self: &Arc<Self>, bytes: u64) -> Option<Permit> {
        self.charge(bytes).then(|| Permit {
            pool: Arc::clone(self),
            bytes,
        })
    }
}

impl Member for Pool {
    fn stats(&self) -> memgov::Stats {
        memgov::Stats {
            used: self.used(),
            ..memgov::Stats::default()
        }
    }

    fn set_limit(&self, bytes: u64) {
        self.limit.store(bytes, Ordering::Relaxed);
    }
}

/// Bytes held from a [`Pool`], returned on drop.
#[derive(Debug)]
#[must_use]
pub struct Permit {
    pool: Arc<Pool>,
    bytes: u64,
}

impl Permit {
    /// Bytes held.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Holds `more` bytes too, if they fit. On failure nothing changes.
    pub fn grow(&mut self, more: u64) -> bool {
        if self.pool.charge(more) {
            self.bytes += more;
            true
        } else {
            false
        }
    }

    /// Returns `less` bytes early.
    pub fn shrink(&mut self, less: u64) {
        let less = less.min(self.bytes);
        self.pool.release(less);
        self.bytes -= less;
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.pool.release(self.bytes);
        }
    }
}

/// The engine's budgets.
#[derive(Debug)]
pub struct Budgets {
    cfg: BudgetConfig,
    /// RocksDB block cache bytes.
    pub block_cache_bytes: u64,
    /// RocksDB memtable bytes (charged to the cache).
    pub memtable_bytes: u64,
    /// Log buffer bytes: the commit queue's cap.
    pub log_bytes: u64,
    /// Transactions: write sets, locks, pending versions.
    pub txn: Arc<Pool>,
    /// Queries: reader permits.
    pub query: Arc<Pool>,
    /// Apply-time indexes.
    pub index: Arc<Pool>,
    tenants: Mutex<HashMap<u64, Arc<Pool>>>,
    gov: Option<Arc<Governor>>,
}

impl Budgets {
    /// Budgets from a split.
    #[must_use]
    pub fn new(cfg: &BudgetConfig) -> Self {
        Self {
            block_cache_bytes: cfg.bytes(cfg.block_cache_pct),
            memtable_bytes: cfg.bytes(cfg.memtable_pct),
            log_bytes: cfg.bytes(cfg.log_pct),
            txn: Pool::new("engine.txn", cfg.bytes(cfg.txn_pct)),
            query: Pool::new("engine.query", cfg.bytes(cfg.query_pct)),
            index: Pool::new("engine.index", cfg.bytes(cfg.index_pct)),
            tenants: Mutex::new(HashMap::new()),
            cfg: cfg.clone(),
            gov: None,
        }
    }

    /// Budgets from a split, with the pools under `gov` (its budget is set
    /// to the engine's share if it has none yet).
    #[must_use]
    pub fn governed(cfg: &BudgetConfig, gov: &Arc<Governor>) -> Self {
        let mut b = Self::new(cfg);
        if gov.budget() == 0 {
            gov.set_budget(cfg.engine_bytes());
        }
        b.txn.govern(gov, Class::Txn);
        b.query.govern(gov, Class::Query);
        b.index.govern(gov, Class::Index);
        b.gov = Some(Arc::clone(gov));
        b
    }

    /// The governor sizing these budgets, if any.
    #[must_use]
    pub fn governor(&self) -> Option<&Arc<Governor>> {
        self.gov.as_ref()
    }

    /// The query pool of one tenant: a child of the query pool, bounded
    /// only while the pool is contended (see the module's notes).
    #[must_use]
    pub fn tenant_query(&self, tenant: u64) -> Arc<Pool> {
        let mut t = self.tenants.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(t.entry(tenant).or_insert_with(|| {
            Pool::with_parent(
                format!("engine.query.tenant.{tenant}"),
                u64::MAX,
                Some(Arc::clone(&self.query)),
                self.cfg.tenant_query_pct.max(1),
            )
        }))
    }
}

/// The block cache as a governor member.
struct BlockCacheMember(std::sync::Weak<crate::store::RocksStore>);

impl Member for BlockCacheMember {
    fn stats(&self) -> memgov::Stats {
        self.0
            .upgrade()
            .map(|r| r.block_cache_stats())
            .unwrap_or_default()
    }

    fn set_limit(&self, bytes: u64) {
        if let Some(r) = self.0.upgrade() {
            r.set_block_cache_bytes(usize::try_from(bytes).unwrap_or(usize::MAX));
        }
    }
}

/// The memtables as a governor member.
struct MemtableMember(std::sync::Weak<crate::store::RocksStore>);

impl Member for MemtableMember {
    fn stats(&self) -> memgov::Stats {
        self.0
            .upgrade()
            .map(|r| r.memtable_stats())
            .unwrap_or_default()
    }

    fn set_limit(&self, bytes: u64) {
        if let Some(r) = self.0.upgrade() {
            r.set_memtable_bytes(usize::try_from(bytes).unwrap_or(usize::MAX));
        }
    }
}

/// Registers RocksDB's block cache and memtables with `gov`, starting at
/// the split's sizes. The caller keeps the members (the governor holds them
/// weakly).
pub(crate) fn govern_rocks(
    gov: &Arc<Governor>,
    rocks: &Arc<crate::store::RocksStore>,
    b: &Budgets,
) -> Vec<Arc<dyn Member>> {
    let block: Arc<dyn Member> = Arc::new(BlockCacheMember(Arc::downgrade(rocks)));
    let mem: Arc<dyn Member> = Arc::new(MemtableMember(Arc::downgrade(rocks)));
    gov.register(Class::BlockCache, &block, b.block_cache_bytes);
    gov.register(Class::Memtables, &mem, b.memtable_bytes);
    vec![block, mem]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_and_permits() {
        let b = Budgets::new(&BudgetConfig::for_node(1000, 70));
        assert_eq!(b.block_cache_bytes, (700u64 << 20) * 40 / 100);
        let q = &b.query;
        let mut p = q.try_acquire(q.limit() / 2).unwrap();
        assert!(q.try_acquire(q.limit()).is_none());
        assert!(!p.grow(q.limit()));
        assert!(p.grow(10));
        p.shrink(10);
        drop(p);
        assert_eq!(q.used(), 0);
        assert_eq!(q.refused(), 2);
    }

    #[test]
    fn a_tenant_is_bounded_only_under_contention() {
        let b = Budgets::new(&BudgetConfig::default());
        let limit = b.query.limit();
        let t1 = b.tenant_query(1);
        // Alone, a tenant may use the whole pool.
        let a = t1.try_acquire(limit / 2).unwrap();
        let a2 = t1.try_acquire(limit / 2).unwrap();
        assert_eq!(b.query.used(), limit, "charged to the parent");
        // Another tenant is refused: the pool is full, and now contended.
        let t2 = b.tenant_query(2);
        assert!(t2.try_acquire(1).is_none());
        assert!(b.query.contended());
        assert_eq!(t2.used(), 0, "a refused parent charge is rolled back");
        drop(a2);
        // Under contention the first tenant holds at most its fair share
        // (half the pool between two tenants holding memory)...
        let small = t2.try_acquire(1 << 20).unwrap();
        assert!(t1.try_acquire(1).is_none(), "t1 is at half the pool");
        // ...while the second may still grow to its own half.
        let more = t2.try_acquire(limit / 4).unwrap();
        drop((a, small, more));
        assert_eq!(b.query.used(), 0);
    }

    #[test]
    fn a_governed_pool_takes_room_from_caches_before_refusing() {
        use sprig_common::memgov::{Config, Stats};
        struct Cache(AtomicU64);
        impl Member for Cache {
            fn stats(&self) -> Stats {
                Stats::default()
            }
            fn set_limit(&self, bytes: u64) {
                self.0.store(bytes, Ordering::Relaxed);
            }
        }
        let cfg = BudgetConfig {
            engine_mb: 100,
            ..BudgetConfig::default()
        };
        let gov = Governor::new(0, Config::default());
        let b = Budgets::governed(&cfg, &gov);
        assert_eq!(gov.budget(), 100 << 20);
        let cache = Arc::new(Cache(AtomicU64::new(0)));
        let m: Arc<dyn Member> = Arc::clone(&cache) as Arc<dyn Member>;
        gov.register(Class::BlockCache, &m, 60 << 20);
        assert_eq!(
            cache.0.load(Ordering::Relaxed),
            60 << 20,
            "all that was free"
        );
        let q = &b.query;
        let start = q.limit();
        // Twice the pool's start: the block cache gives the rest.
        let p = q.try_acquire(2 * start).unwrap();
        assert!(q.limit() >= 2 * start);
        assert!(
            cache.0.load(Ordering::Relaxed) < 60 << 20,
            "the cache shrank"
        );
        assert_eq!(q.refused(), 0);
        // Past every cache's floor: refused.
        assert!(q.try_acquire(1 << 30).is_none());
        drop(p);
    }
}
