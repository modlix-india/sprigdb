//! Limits and admission.
//!
//! Per gateway:
//!
//! - **Connections:** `gateway.max_connections` client connections, checked
//!   at accept ([`Limiter::try_connection`]; MySQL gets 1040 in place of the
//!   greeting, HTTP a 503); `limits.tenant_connections` sessions per tenant,
//!   checked after login ([`Limiter::attach`]; 39001).
//! - **The clock stop (SE1610):** while this node serves nothing because of
//!   its clock (`ops::clock`, with `replication.global_snapshot` on), every
//!   statement is refused here with 38702 before anything else, except a
//!   `ROLLBACK` and statement housekeeping (close, reset, long data), and
//!   the session is asked to close at its next command. One relaxed load
//!   per statement otherwise.
//! - **An unfinished restore (SE1960):** a session the restore guard marked
//!   (its tenant holds an unfinished restore) has every statement refused
//!   with 39561 here; one more relaxed load per statement.
//! - **Statements:** `limits.tenant_active_statements` and
//!   `limits.user_active_statements` running at once ([`Limited`], a wrapper
//!   around the executor, so the MySQL wire and HTTP share it):
//!
//! ```text
//! admit(session, cmd):
//!   if cmd ends a transaction or is a ping or close: free permit
//!   if nobody waits and the tenant's then the user's counter (atomics the
//!     session holds) both count it in under their limits: return permit
//!   else, under the lock: enqueue on the tenant's queue; high priority if
//!     session.state == InTransaction
//!   leaving: count out; if anyone waits, grant under the lock in queue
//!     order, high priority first, skipping users at their limit
//!   past limits.queue_timeout_ms: 39002
//! ```
//!
//! A session resolves its tenant's statement limits again at most every
//! [`LIMITS_RECHECK`] (1 s): a changed limit reaches running sessions
//! within that.
//!
//! - **Memory:** what the gateway buffers is charged to three nested
//!   budgets ([`Limiter::charge`]): the gateway (`gateway.memory_limit_mb`,
//!   0 = 75% of the cgroup's limit, unlimited without one), the tenant
//!   (`limits.tenant_memory_mb`) and the user (a quarter of the tenant's). A
//!   charge succeeds only if all three have room; otherwise 39003.
//!
//! **As built.** The `limits.*` keys resolve for the session's tenant
//! (tenant, its ancestors, dc, global) from the tenant's catalog settings,
//! memoized per tenant until either the etcd snapshot or the tenant's
//! settings snapshot changes. A tenant whose catalog isn't cached here is
//! loaded before its login attaches and before its statements are admitted
//! (SE760); the last snapshot seen serves the synchronous checks in between,
//! and a tenant never seen and not loadable is refused with 39301. Never
//! the dc and global values in place of the tenant's: that would lift a
//! tenant held below them. The gateway
//! keys (`gateway.max_connections`, `gateway.memory_limit_mb`) stay at dc
//! and global. There is no deficit round robin across tenants: with a
//! separate cap per tenant there is no shared pool to divide, so each
//! tenant's queue is served on its own (round robin across tenants would
//! matter only with a gateway-wide statement cap). Memory is charged for HTTP results
//! the gateway buffers (`Sql.Execute`); the MySQL relay is bounded by
//! `gateway.relay_buffer_kb` per session and not charged yet.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use sprig_common::ids::{DcId, TenantId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_settings::{
    Apply, HardBounds, LiveSettings, Scopes, Setting, SettingCtx, SettingValue, TenantSettings,
};
use tokio::sync::oneshot;

use crate::pipeline::{
    Abandon, ExecCtx, ExecSummary, Executor, LoginInfo, Request, ResultSink, SessionExec,
    SharedExecutor,
};
use crate::session::{CloseReason, Session, SessionState};

macro_rules! key {
    ($NAME:ident, $key:literal, $default:expr, $scopes:expr, $op:expr, $min:expr, $max:expr, $doc:literal) => {
        #[doc = concat!("`", $key, "`.")]
        pub static $NAME: Setting<u64> = Setting {
            key: $key,
            default: $default,
            scopes: $scopes,
            hard: HardBounds::range($min, $max),
            apply: Apply::Live,
            operator_only: $op,
            owner: 4,
            doc: $doc,
        };
        sprig_settings::register!($NAME);
    };
}

key!(
    MAX_CONNECTIONS,
    "gateway.max_connections",
    20_000,
    Scopes::PROCESS,
    false,
    1,
    10_000_000,
    "Client connections per gateway"
);
key!(
    MEMORY_LIMIT_MB,
    "gateway.memory_limit_mb",
    0,
    Scopes::PROCESS,
    false,
    0,
    10_000_000,
    "Gateway memory budget; 0 = 75% of the cgroup limit"
);
key!(
    TENANT_CONNECTIONS,
    "limits.tenant_connections",
    2000,
    Scopes::TREE,
    true,
    1,
    10_000_000,
    "Client connections per tenant per gateway"
);
key!(
    TENANT_ACTIVE_STATEMENTS,
    "limits.tenant_active_statements",
    256,
    Scopes::TREE,
    true,
    1,
    1_000_000,
    "Statements a tenant runs at once per gateway"
);
key!(
    USER_ACTIVE_STATEMENTS,
    "limits.user_active_statements",
    64,
    Scopes::TREE,
    false,
    1,
    1_000_000,
    "Statements a user runs at once per gateway"
);
key!(
    TENANT_MEMORY_MB,
    "limits.tenant_memory_mb",
    1024,
    Scopes::TREE,
    true,
    1,
    10_000_000,
    "Session memory per tenant per gateway"
);
key!(
    QUEUE_TIMEOUT_MS,
    "limits.queue_timeout_ms",
    5000,
    Scopes::TREE,
    false,
    1,
    3_600_000,
    "Longest admission wait"
);

/// The limits in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// `gateway.max_connections`.
    pub max_connections: usize,
    /// The gateway's memory budget in bytes; `None` for none.
    pub gateway_memory: Option<usize>,
    /// `limits.tenant_connections`.
    pub tenant_connections: usize,
    /// `limits.tenant_active_statements`.
    pub tenant_active: usize,
    /// `limits.user_active_statements`.
    pub user_active: usize,
    /// `limits.tenant_memory_mb` in bytes.
    pub tenant_memory: usize,
    /// `limits.queue_timeout_ms`.
    pub queue_timeout: Duration,
}

fn us(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn mb(n: u64) -> usize {
    us(n).saturating_mul(1 << 20)
}

/// 75% of the cgroup's memory limit, when the process has one: read once
/// per process (every statement asks for the limits twice, and reading
/// the file each time cost two `open` calls per statement).
fn cgroup_budget() -> Option<usize> {
    static BUDGET: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
    *BUDGET.get_or_init(read_cgroup_budget)
}

/// The limit of the process's own cgroup (`/proc/self/cgroup`), not the
/// root's: a `systemd-run -p MemoryMax` unit sits below the root, whose
/// `memory.max` doesn't apply (SE680).
fn read_cgroup_budget() -> Option<usize> {
    let limit = usize::try_from(sprig_common::memory::cgroup_limit()?).ok()?;
    Some(limit / 4 * 3)
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_connections: us(MAX_CONNECTIONS.default),
            gateway_memory: cgroup_budget(),
            tenant_connections: us(TENANT_CONNECTIONS.default),
            tenant_active: us(TENANT_ACTIVE_STATEMENTS.default),
            user_active: us(USER_ACTIVE_STATEMENTS.default),
            tenant_memory: mb(TENANT_MEMORY_MB.default),
            queue_timeout: Duration::from_millis(QUEUE_TIMEOUT_MS.default),
        }
    }
}

/// A tenant's settings snapshot as the catalog cache holds it now, without
/// loading (`None`: not cached here).
pub type TenantSettingsLookup = Arc<dyn Fn(TenantId) -> Option<Arc<TenantSettings>> + Send + Sync>;

/// Loads a tenant's catalog into the cache and returns its settings
/// snapshot (39301 when it can't be loaded).
pub type TenantSettingsLoad = Arc<
    dyn Fn(TenantId) -> futures::future::BoxFuture<'static, Result<Arc<TenantSettings>>>
        + Send
        + Sync,
>;

/// The tenants' settings for the tenant-scoped `limits.*` keys.
#[derive(Clone)]
pub struct TenantLimitSource {
    /// What the cache holds now.
    pub cached: TenantSettingsLookup,
    /// A load on a miss.
    pub load: TenantSettingsLoad,
}

/// Where the limits come from.
#[derive(Clone)]
pub enum LimitSource {
    /// Fixed values (tests).
    Fixed(Limits),
    /// The live settings at this DC's process scopes.
    Live {
        /// The mirror.
        live: LiveSettings,
        /// The DC.
        dc: DcId,
        /// The tenants' settings, for the tenant-scoped `limits.*` keys
        /// (`None`: a gateway without tenant catalogs, dc and global only).
        tenants: Option<TenantLimitSource>,
    },
}

impl std::fmt::Debug for LimitSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fixed(l) => f.debug_tuple("Fixed").field(l).finish(),
            Self::Live { dc, .. } => f
                .debug_struct("Live")
                .field("dc", dc)
                .finish_non_exhaustive(),
        }
    }
}

impl LimitSource {
    fn current(&self) -> Limits {
        match self {
            Self::Fixed(l) => *l,
            Self::Live { live, .. } => self.current_in(&live.snapshot()),
        }
    }

    /// The limits in `snap` for `tenant`'s settings `ts` (fixed values
    /// ignore both): the `limits.*` keys at tenant scope, the gateway keys
    /// at dc and global.
    fn current_for(&self, snap: &sprig_settings::watch::Snapshot, ts: &TenantSettings) -> Limits {
        let Self::Live { dc, .. } = self else {
            return self.current_in(snap);
        };
        let base = self.current_in(snap);
        let ctx = ts.ctx(dc);
        let get = |k: &Setting<u64>| {
            ts.resolve(snap, k.key, &ctx)
                .ok()
                .and_then(|r| u64::from_value(&r.value))
                .unwrap_or(k.default)
        };
        Limits {
            tenant_connections: us(get(&TENANT_CONNECTIONS)),
            tenant_active: us(get(&TENANT_ACTIVE_STATEMENTS)),
            user_active: us(get(&USER_ACTIVE_STATEMENTS)),
            tenant_memory: mb(get(&TENANT_MEMORY_MB)),
            queue_timeout: Duration::from_millis(get(&QUEUE_TIMEOUT_MS)),
            ..base
        }
    }

    /// The limits in `snap` (fixed values ignore it).
    fn current_in(&self, snap: &sprig_settings::watch::Snapshot) -> Limits {
        match self {
            Self::Fixed(l) => *l,
            Self::Live { dc, .. } => {
                let ctx = SettingCtx::process(dc);
                let g = snap.get(&MEMORY_LIMIT_MB, &ctx);
                Limits {
                    max_connections: us(snap.get(&MAX_CONNECTIONS, &ctx)),
                    gateway_memory: if g == 0 { cgroup_budget() } else { Some(mb(g)) },
                    tenant_connections: us(snap.get(&TENANT_CONNECTIONS, &ctx)),
                    tenant_active: us(snap.get(&TENANT_ACTIVE_STATEMENTS, &ctx)),
                    user_active: us(snap.get(&USER_ACTIVE_STATEMENTS, &ctx)),
                    tenant_memory: mb(snap.get(&TENANT_MEMORY_MB, &ctx)),
                    queue_timeout: Duration::from_millis(snap.get(&QUEUE_TIMEOUT_MS, &ctx)),
                }
            }
        }
    }
}

type Key = Option<TenantId>;

/// A tenant's resolved limits, with the snapshots they came from.
type TenantMemo = (sprig_settings::watch::Snapshot, Arc<TenantSettings>, Limits);

/// Tenants whose limits are memoized at most; past it the memo starts over.
const TENANT_MEMO_MAX: usize = 4096;

/// Tenants whose last settings snapshot is kept at most; past it the oldest
/// half goes (a tenant dropped is loaded again before its next admission).
const KNOWN_MAX: usize = 16_384;

struct Waiter {
    id: u64,
    user: Arc<AtomicUsize>,
    high: bool,
    tx: oneshot::Sender<()>,
}

/// How long a session uses its tenant's statement limits before resolving
/// them again: a changed `limits.tenant_active_statements`,
/// `limits.user_active_statements` or `limits.queue_timeout_ms` reaches
/// running sessions within this (new sessions at once).
pub const LIMITS_RECHECK: Duration = Duration::from_secs(1);

/// A tenant's running statements here, counted without the limiter's lock.
///
/// A statement counts itself in with two atomic steps (tenant, then user)
/// while nobody waits. Only when a limit is reached does it take the lock
/// and queue. A statement that leaves checks for waiters after it counted
/// itself out, and a waiter checks for room after it counted itself in
/// (both sequentially consistent), so a slot freed while a waiter queues is
/// never missed: either the waiter sees it, or the leaver sees the waiter
/// and grants under the lock.
#[derive(Debug, Default)]
struct Gate {
    active: AtomicUsize,
    queued: AtomicUsize,
    tenant_limit: AtomicUsize,
    user_limit: AtomicUsize,
    queue_timeout_ms: AtomicU64,
    /// When the limits were last resolved, in microseconds since the
    /// limiter started (0: never).
    resolved_us: AtomicU64,
}

impl Gate {
    /// Counts a statement of `user` in if both limits have room.
    fn try_take(&self, user: &AtomicUsize) -> bool {
        if self.active.fetch_add(1, Ordering::SeqCst) >= self.tenant_limit.load(Ordering::Relaxed) {
            self.active.fetch_sub(1, Ordering::SeqCst);
            return false;
        }
        if user.fetch_add(1, Ordering::SeqCst) >= self.user_limit.load(Ordering::Relaxed) {
            user.fetch_sub(1, Ordering::SeqCst);
            self.active.fetch_sub(1, Ordering::SeqCst);
            return false;
        }
        true
    }

    /// Counts a statement of `user` out.
    fn put_back(&self, user: &AtomicUsize) {
        user.fetch_sub(1, Ordering::SeqCst);
        self.active.fetch_sub(1, Ordering::SeqCst);
    }

    fn full(&self) -> bool {
        self.active.load(Ordering::SeqCst) >= self.tenant_limit.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
struct TenantState {
    conns: usize,
    gate: Arc<Gate>,
    /// Each user's running statements; a user's counter stays (at 0) while
    /// the tenant has state here.
    users: HashMap<String, Arc<AtomicUsize>>,
    mem: usize,
    user_mem: HashMap<String, usize>,
    queue: VecDeque<Waiter>,
}

impl TenantState {
    fn idle(&self) -> bool {
        self.conns == 0
            && self.mem == 0
            && self.queue.is_empty()
            && self.gate.active.load(Ordering::SeqCst) == 0
            // No session holds the counters.
            && Arc::strong_count(&self.gate) == 1
    }

    fn user(&mut self, user: &str) -> Arc<AtomicUsize> {
        if let Some(u) = self.users.get(user) {
            return Arc::clone(u);
        }
        let u = Arc::new(AtomicUsize::new(0));
        self.users.insert(user.to_owned(), Arc::clone(&u));
        u
    }
}

#[derive(Default)]
struct State {
    tenants: HashMap<Key, TenantState>,
    next_waiter: u64,
}

/// The gateway's limits.
pub struct Limiter {
    source: LimitSource,
    /// The limits last resolved, with the settings snapshot they came from:
    /// every statement asks, and resolving seven keys each time was 4% of a
    /// point select's gateway CPU.
    memo: Mutex<Option<(sprig_settings::watch::Snapshot, Limits)>>,
    /// The same per tenant, for the tenant-scoped keys.
    tenant_memo: Mutex<HashMap<TenantId, TenantMemo>>,
    /// Each tenant's settings snapshot last seen (from the cache or a
    /// load), with when, for the synchronous checks while its catalog is
    /// out of the cache (SE760).
    known: Mutex<HashMap<TenantId, (Instant, Arc<TenantSettings>)>>,
    connections: AtomicUsize,
    memory: AtomicUsize,
    state: Mutex<State>,
    /// The origin of [`Gate::resolved_us`].
    epoch: Instant,
}

impl std::fmt::Debug for Limiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Limiter")
            .field("connections", &self.connections.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// One client connection's place under `gateway.max_connections`.
#[derive(Debug)]
pub struct ConnPermit(Arc<Limiter>);

impl Drop for ConnPermit {
    fn drop(&mut self) {
        self.0.connections.fetch_sub(1, Ordering::SeqCst);
    }
}

/// One session's place under `limits.tenant_connections`.
#[derive(Debug)]
pub struct Attached {
    limiter: Arc<Limiter>,
    tenant: Key,
}

impl Drop for Attached {
    fn drop(&mut self) {
        let mut st = self.limiter.lock();
        if let Some(t) = st.tenants.get_mut(&self.tenant) {
            t.conns = t.conns.saturating_sub(1);
        }
        Limiter::forget_if_idle(&mut st, self.tenant);
    }
}

/// One running statement's admission permit.
pub struct ActivePermit {
    limiter: Arc<Limiter>,
    tenant: Key,
    gate: Arc<Gate>,
    user: Arc<AtomicUsize>,
}

impl std::fmt::Debug for ActivePermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActivePermit")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

impl Drop for ActivePermit {
    fn drop(&mut self) {
        self.limiter.release(self.tenant, &self.gate, &self.user);
    }
}

/// One session's admission: its tenant's and user's counters, kept for the
/// session's life so a statement counts itself in and out without the
/// limiter's lock or a name lookup.
pub struct SessionGate {
    limiter: Arc<Limiter>,
    tenant: Key,
    user_name: Arc<str>,
    /// Looked up at the session's first statement.
    held: Option<(Arc<Gate>, Arc<AtomicUsize>)>,
}

impl std::fmt::Debug for SessionGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionGate")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

/// A statement admitted through a [`SessionGate`]; counts it out when
/// dropped.
pub struct Admitted<'a> {
    limiter: &'a Limiter,
    tenant: Key,
    gate: &'a Gate,
    user: &'a AtomicUsize,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.limiter.release(self.tenant, self.gate, self.user);
    }
}

/// A queued statement's wait (see [`Limiter::admit_on`]).
struct WaitGuard<'a> {
    limiter: &'a Limiter,
    tenant: Key,
    gate: &'a Gate,
    user: &'a AtomicUsize,
    id: u64,
    /// Granted and received: nothing to undo.
    done: bool,
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut st = self.limiter.lock();
        let queued = st.tenants.get_mut(&self.tenant).is_some_and(|t| {
            match t.queue.iter().position(|w| w.id == self.id) {
                Some(i) => {
                    t.queue.remove(i);
                    self.gate.queued.fetch_sub(1, Ordering::SeqCst);
                    true
                }
                None => false,
            }
        });
        drop(st);
        if !queued {
            // Granted after all: the slot goes back.
            self.limiter.release(self.tenant, self.gate, self.user);
        }
    }
}

impl SessionGate {
    /// Admits one statement; `high` for a session inside a transaction.
    ///
    /// # Errors
    /// 39002 past `limits.queue_timeout_ms`.
    pub async fn admit(&mut self, high: bool) -> Result<Admitted<'_>> {
        if self.held.is_none() {
            let mut st = self.limiter.lock();
            let t = st.tenants.entry(self.tenant).or_default();
            self.held = Some((Arc::clone(&t.gate), t.user(&self.user_name)));
        }
        let Some((gate, user)) = self.held.as_ref() else {
            return Err(SprigError::internal("admission: no counters"));
        };
        self.limiter
            .refresh_limits(
                self.tenant,
                gate,
                sprig_common::time::poll::now(),
                LIMITS_RECHECK,
            )
            .await?;
        self.limiter.admit_on(self.tenant, gate, user, high).await?;
        Ok(Admitted {
            limiter: &self.limiter,
            tenant: self.tenant,
            gate,
            user,
        })
    }
}

impl Drop for SessionGate {
    fn drop(&mut self) {
        if self.held.take().is_some() {
            let mut st = self.limiter.lock();
            Limiter::forget_if_idle(&mut st, self.tenant);
        }
    }
}

/// Bytes charged to the gateway, tenant and user budgets.
#[derive(Debug)]
pub struct MemCharge {
    limiter: Arc<Limiter>,
    tenant: Key,
    user: String,
    bytes: usize,
}

impl MemCharge {
    /// Adds `bytes` to the charge.
    ///
    /// # Errors
    /// 39003 if a budget has no room; the charge is unchanged.
    pub fn grow(&mut self, bytes: usize) -> Result<()> {
        self.limiter.take(self.tenant, &self.user, bytes)?;
        self.bytes += bytes;
        Ok(())
    }

    /// Bytes charged.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for MemCharge {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        self.limiter.memory.fetch_sub(self.bytes, Ordering::SeqCst);
        let mut st = self.limiter.lock();
        if let Some(t) = st.tenants.get_mut(&self.tenant) {
            t.mem = t.mem.saturating_sub(self.bytes);
            if let Some(u) = t.user_mem.get_mut(&self.user) {
                *u = u.saturating_sub(self.bytes);
            }
        }
        Limiter::forget_if_idle(&mut st, self.tenant);
    }
}

fn admission_timeout(waited: Duration) -> SprigError {
    SprigError::new(
        SprigCode::AdmissionTimeout,
        format!(
            "the statement waited {} ms for an admission slot (limits.tenant_active_statements, limits.user_active_statements)",
            waited.as_millis()
        ),
    )
}

impl Limiter {
    /// A limiter reading `source`.
    #[must_use]
    pub fn new(source: LimitSource) -> Arc<Self> {
        Arc::new(Self {
            source,
            memo: Mutex::new(None),
            tenant_memo: Mutex::new(HashMap::new()),
            known: Mutex::new(HashMap::new()),
            connections: AtomicUsize::new(0),
            memory: AtomicUsize::new(0),
            state: Mutex::new(State::default()),
            epoch: Instant::now(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn forget_if_idle(st: &mut State, tenant: Key) {
        if st.tenants.get(&tenant).is_some_and(TenantState::idle) {
            st.tenants.remove(&tenant);
        }
    }

    /// The limits in force now.
    #[must_use]
    pub fn limits(&self) -> Limits {
        let LimitSource::Live { live, .. } = &self.source else {
            return self.source.current();
        };
        let snap = live.snapshot();
        let mut memo = self.memo.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((s, l)) = memo.as_ref()
            && Arc::ptr_eq(s, &snap)
        {
            return *l;
        }
        let l = self.source.current_in(&snap);
        *memo = Some((snap, l));
        l
    }

    /// `t`'s settings snapshot: the cache's now, else the last one seen.
    fn tenant_settings(&self, src: &TenantLimitSource, t: TenantId) -> Option<Arc<TenantSettings>> {
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(ts) = (src.cached)(t) {
            remember(&mut known, t, &ts);
            return Some(ts);
        }
        known.get(&t).map(|(_, ts)| Arc::clone(ts))
    }

    /// Loads `tenant`'s catalog when this gateway doesn't cache it, so its
    /// tenant-scoped limits are its own (SE760). Nothing to do without a
    /// tenant or on a gateway without tenant catalogs.
    ///
    /// # Errors
    /// 39301 when the catalog isn't cached and can't be loaded.
    pub async fn ensure(&self, tenant: Key) -> Result<()> {
        let (
            LimitSource::Live {
                tenants: Some(src), ..
            },
            Some(t),
        ) = (&self.source, tenant)
        else {
            return Ok(());
        };
        if let Some(ts) = (src.cached)(t) {
            remember(
                &mut self.known.lock().unwrap_or_else(PoisonError::into_inner),
                t,
                &ts,
            );
            return Ok(());
        }
        let ts = (src.load)(t).await?;
        remember(
            &mut self.known.lock().unwrap_or_else(PoisonError::into_inner),
            t,
            &ts,
        );
        Ok(())
    }

    /// The limits in force now for `tenant`: its tenant-scoped values from
    /// its catalog settings ([`Self::ensure`] loads them), else
    /// [`limits`](Self::limits) without a tenant or tenant catalogs.
    ///
    /// # Errors
    /// 39301 for a tenant whose settings this gateway has never seen (not
    /// cached, and not loaded by [`Self::ensure`]).
    pub fn limits_for(&self, tenant: Key) -> Result<Limits> {
        let (
            LimitSource::Live {
                live,
                tenants: Some(src),
                ..
            },
            Some(t),
        ) = (&self.source, tenant)
        else {
            return Ok(self.limits());
        };
        let Some(ts) = self.tenant_settings(src, t) else {
            return Err(crate::tenant::settings_unavailable(&format!(
                "tenant {} isn't loaded here",
                t.0
            )));
        };
        let snap = live.snapshot();
        let mut memo = self
            .tenant_memo
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some((s, m, l)) = memo.get(&t)
            && Arc::ptr_eq(s, &snap)
            && Arc::ptr_eq(m, &ts)
        {
            return Ok(*l);
        }
        let l = self.source.current_for(&snap, &ts);
        if memo.len() >= TENANT_MEMO_MAX && !memo.contains_key(&t) {
            memo.clear();
        }
        memo.insert(t, (snap, ts, l));
        Ok(l)
    }

    /// Client connections now.
    #[must_use]
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// A place for a new connection, or `None` at `gateway.max_connections`.
    #[must_use]
    pub fn try_connection(self: &Arc<Self>) -> Option<ConnPermit> {
        let max = self.limits().max_connections;
        let prev = self.connections.fetch_add(1, Ordering::SeqCst);
        if prev >= max {
            self.connections.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(ConnPermit(Arc::clone(self)))
    }

    /// Attaches a logged-in session to its tenant, loading the tenant's
    /// catalog first when it isn't cached here.
    ///
    /// # Errors
    /// 39001 at `limits.tenant_connections`; 39301 when the tenant's
    /// catalog can't be loaded.
    pub async fn attach(self: &Arc<Self>, tenant: Key) -> Result<Attached> {
        self.ensure(tenant).await?;
        let max = self.limits_for(tenant)?.tenant_connections;
        let mut st = self.lock();
        let t = st.tenants.entry(tenant).or_default();
        if t.conns >= max {
            metrics::counter!("sprig_gateway_connections_rejected_total", "listener" => "any", "reason" => "tenant_limit").increment(1);
            return Err(SprigError::new(
                SprigCode::TenantConnectionLimit,
                format!(
                    "the tenant has {max} connections to this gateway (limits.tenant_connections)"
                ),
            ));
        }
        t.conns += 1;
        Ok(Attached {
            limiter: Arc::clone(self),
            tenant,
        })
    }

    /// Admits one statement of `user` of `tenant`; `high` for a session
    /// inside a transaction.
    ///
    /// # Errors
    /// 39002 past `limits.queue_timeout_ms`.
    pub async fn admit(
        self: &Arc<Self>,
        tenant: Key,
        user: &str,
        high: bool,
    ) -> Result<ActivePermit> {
        self.admit_shared(tenant, &Arc::from(user), high).await
    }

    /// [`Self::admit`] with the user's name shared. Resolves the limits
    /// again on every call; a session uses [`Self::session_gate`] instead.
    ///
    /// # Errors
    /// 39002 past `limits.queue_timeout_ms`.
    pub async fn admit_shared(
        self: &Arc<Self>,
        tenant: Key,
        user: &Arc<str>,
        high: bool,
    ) -> Result<ActivePermit> {
        let (gate, user) = {
            let mut st = self.lock();
            let t = st.tenants.entry(tenant).or_default();
            (Arc::clone(&t.gate), t.user(user))
        };
        self.refresh_limits(tenant, &gate, Instant::now(), Duration::ZERO)
            .await?;
        self.admit_on(tenant, &gate, &user, high).await?;
        Ok(ActivePermit {
            limiter: Arc::clone(self),
            tenant,
            gate,
            user,
        })
    }

    /// The admission of one session of `user` of `tenant`.
    #[must_use]
    pub fn session_gate(self: &Arc<Self>, tenant: Key, user: Arc<str>) -> SessionGate {
        SessionGate {
            limiter: Arc::clone(self),
            tenant,
            user_name: user,
            held: None,
        }
    }

    /// Resolves `tenant`'s statement limits into `gate` when they are
    /// older than `max_age` at `now`, loading the tenant's catalog when it
    /// isn't cached here.
    ///
    /// # Errors
    /// 39301 when the tenant's catalog can't be loaded.
    async fn refresh_limits(
        &self,
        tenant: Key,
        gate: &Gate,
        now: Instant,
        max_age: Duration,
    ) -> Result<()> {
        let now_us = u64::try_from(now.saturating_duration_since(self.epoch).as_micros())
            .unwrap_or(u64::MAX)
            .max(1);
        let at = gate.resolved_us.load(Ordering::Relaxed);
        let max_us = u64::try_from(max_age.as_micros()).unwrap_or(u64::MAX);
        if at != 0 && max_us > 0 && now_us.saturating_sub(at) < max_us {
            return Ok(());
        }
        self.ensure(tenant).await?;
        let l = self.limits_for(tenant)?;
        gate.tenant_limit.store(l.tenant_active, Ordering::Relaxed);
        gate.user_limit.store(l.user_active, Ordering::Relaxed);
        gate.queue_timeout_ms.store(
            u64::try_from(l.queue_timeout.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        gate.resolved_us.store(now_us, Ordering::Relaxed);
        Ok(())
    }

    /// Counts one statement in on `gate` and `user`, queueing when a limit
    /// is reached.
    async fn admit_on(
        &self,
        tenant: Key,
        gate: &Gate,
        user: &Arc<AtomicUsize>,
        high: bool,
    ) -> Result<()> {
        // Nobody waits: two atomic steps.
        if gate.queued.load(Ordering::SeqCst) == 0 {
            if gate.try_take(user) {
                return Ok(());
            }
            // A slot the attempt held for a moment may have turned a
            // waiter away.
            if gate.queued.load(Ordering::SeqCst) > 0 {
                self.grant(tenant);
            }
        }
        let (rx, id) = {
            let mut st = self.lock();
            let next = st.next_waiter;
            let t = st.tenants.entry(tenant).or_default();
            gate.queued.fetch_add(1, Ordering::SeqCst);
            // Room freed before this waiter counted itself: take it, unless
            // others wait first.
            if t.queue.is_empty() && gate.try_take(user) {
                gate.queued.fetch_sub(1, Ordering::SeqCst);
                return Ok(());
            }
            let (tx, rx) = oneshot::channel();
            let w = Waiter {
                id: next,
                user: Arc::clone(user),
                high,
                tx,
            };
            // High priority goes after the other high-priority waiters.
            let at = if high {
                t.queue
                    .iter()
                    .position(|w| !w.high)
                    .unwrap_or(t.queue.len())
            } else {
                t.queue.len()
            };
            t.queue.insert(at, w);
            st.next_waiter += 1;
            (rx, next)
        };
        // Leaves the queue, or gives back a slot granted too late, however
        // the wait ends (timed out, or the statement cancelled).
        let mut guard = WaitGuard {
            limiter: self,
            tenant,
            gate,
            user,
            id,
            done: false,
        };
        // A slot freed between the attempt and the queueing.
        self.grant(tenant);
        let timeout = Duration::from_millis(gate.queue_timeout_ms.load(Ordering::Relaxed));
        let started = Instant::now();
        let r = tokio::time::timeout(timeout, rx).await;
        metrics::histogram!("sprig_gateway_admission_wait_seconds")
            .record(started.elapsed().as_secs_f64());
        if let Ok(Ok(())) = r {
            guard.done = true;
            return Ok(());
        }
        drop(guard);
        Err(admission_timeout(started.elapsed()))
    }

    /// A statement ended: count it out, and grant waiters if any.
    fn release(&self, tenant: Key, gate: &Gate, user: &AtomicUsize) {
        gate.put_back(user);
        if gate.queued.load(Ordering::SeqCst) > 0 {
            self.grant(tenant);
        }
    }

    /// Grants waiting statements of `tenant` while there is room, in queue
    /// order (high priority first), skipping users at their own limit.
    fn grant(&self, tenant: Key) {
        let mut st = self.lock();
        let Some(t) = st.tenants.get_mut(&tenant) else {
            return;
        };
        let gate = Arc::clone(&t.gate);
        let mut i = 0;
        while i < t.queue.len() && !gate.full() {
            // A waiter whose statement left removes itself
            // ([`WaitGuard`]); a user at its own limit waits.
            if t.queue[i].tx.is_closed() || !gate.try_take(&t.queue[i].user) {
                i += 1;
                continue;
            }
            let Some(w) = t.queue.remove(i) else { break };
            gate.queued.fetch_sub(1, Ordering::SeqCst);
            // A waiter that left between the check and the send finds
            // itself granted and gives the slot back.
            let _ = w.tx.send(());
        }
        drop(gate);
        Limiter::forget_if_idle(&mut st, tenant);
    }

    /// An empty charge for `user` of `tenant`, grown as bytes are buffered.
    #[must_use]
    pub fn charge(self: &Arc<Self>, tenant: Key, user: &str) -> MemCharge {
        MemCharge {
            limiter: Arc::clone(self),
            tenant,
            user: user.to_owned(),
            bytes: 0,
        }
    }

    fn take(&self, tenant: Key, user: &str, bytes: usize) -> Result<()> {
        let l = self.limits_for(tenant)?;
        let full = |what: &str| {
            SprigError::new(
                SprigCode::MemoryLimit,
                format!("the {what} memory budget on this gateway is spent"),
            )
        };
        let prev = self.memory.fetch_add(bytes, Ordering::SeqCst);
        if l.gateway_memory.is_some_and(|g| prev + bytes > g) {
            self.memory.fetch_sub(bytes, Ordering::SeqCst);
            return Err(full("gateway"));
        }
        let mut st = self.lock();
        let t = st.tenants.entry(tenant).or_default();
        let um = t.user_mem.get(user).copied().unwrap_or(0);
        let r = if t.mem + bytes > l.tenant_memory {
            Err(full("tenant"))
        } else if um + bytes > l.tenant_memory / 4 {
            Err(full("user"))
        } else {
            t.mem += bytes;
            *t.user_mem.entry(user.to_owned()).or_default() += bytes;
            Ok(())
        };
        if r.is_err() {
            self.memory.fetch_sub(bytes, Ordering::SeqCst);
            Self::forget_if_idle(&mut st, tenant);
        }
        r
    }

    /// Bytes charged to the gateway now.
    #[must_use]
    pub fn memory(&self) -> usize {
        self.memory.load(Ordering::SeqCst)
    }
}

/// Records `ts` as `t`'s settings last seen, dropping the oldest half when
/// [`KNOWN_MAX`] tenants are kept.
fn remember(
    known: &mut HashMap<TenantId, (Instant, Arc<TenantSettings>)>,
    t: TenantId,
    ts: &Arc<TenantSettings>,
) {
    if known.len() >= KNOWN_MAX && !known.contains_key(&t) {
        let mut ages: Vec<Instant> = known.values().map(|(at, _)| *at).collect();
        ages.sort_unstable();
        let cut = ages[ages.len() / 2];
        known.retain(|_, (at, _)| *at > cut);
    }
    known.insert(t, (Instant::now(), Arc::clone(ts)));
}

/// Refuses a statement text whose operator chains nest deeper than
/// [`sprig_sql::depth::MAX_CHAIN`] (1436), before anything parses it:
/// every walker after the parser recurses once per link, and a statement
/// deeper than a worker's stack would abort the gateway. The client's
/// statements meet it at admission; a text the session builds itself (a
/// `PREPARE` source from a variable, `EXECUTE IMMEDIATE`, a statement with
/// a stored function written in) meets it where it is built (SE1304).
///
/// # Errors
/// 1436 when the text is too deep.
pub(crate) fn too_deep(sql: &[u8]) -> Result<()> {
    match sprig_sql::depth::check(sql) {
        Ok(()) => Ok(()),
        Err(depth) => Err(SprigError::standard(
            1436,
            *b"HY000",
            format!(
                "Thread stack overrun: the statement's operators nest {depth} levels deep, more than {}; split long AND/OR chains (an IN list has no such limit)",
                sprig_sql::depth::MAX_CHAIN
            ),
        )),
    }
}

/// Whether a request skips admission: it ends a transaction or answers
/// nothing that runs.
fn free_pass(req: &Request) -> bool {
    match req {
        Request::CloseStmt { .. } | Request::LongData { .. } | Request::ResetStmt { .. } => true,
        Request::Query { sql, .. } => {
            let t = sql.iter().skip_while(|b| b.is_ascii_whitespace()).take(8);
            let head: Vec<u8> = t.map(u8::to_ascii_uppercase).collect();
            head.starts_with(b"COMMIT") || head.starts_with(b"ROLLBACK")
        }
        _ => false,
    }
}

/// Requests a node that serves nothing still takes: a `ROLLBACK` (it ends
/// work) and statement housekeeping. A `COMMIT` is refused: its timestamp
/// would come from a clock out of bounds.
fn clock_pass(req: &Request) -> bool {
    match req {
        Request::CloseStmt { .. } | Request::LongData { .. } | Request::ResetStmt { .. } => true,
        Request::Query { sql, .. } => {
            let head: Vec<u8> = sql
                .iter()
                .skip_while(|b| b.is_ascii_whitespace())
                .take(8)
                .map(u8::to_ascii_uppercase)
                .collect();
            head.starts_with(b"ROLLBACK")
        }
        _ => false,
    }
}

/// The clock stop at admission (SE1610): while this node serves nothing,
/// refuses `req` (`None`: a point read) with 38702 and asks the session to
/// close at its next command.
fn clock_gate(session: &Session, req: Option<&Request>) -> Result<()> {
    if !crate::ops::clock::not_serving() || req.is_some_and(clock_pass) {
        return Ok(());
    }
    session
        .flags()
        .close_at_safe_point(CloseReason::ClockOffset);
    crate::ops::clock::check_serving("statement")
}

/// An unfinished restore holds the session's tenant (SE1960): once the
/// restore guard marked the session ([`crate::restore_guard`]), every
/// statement on every protocol sharing this executor is refused with 39561
/// until the session closes. One relaxed load per statement otherwise.
fn restore_gate(session: &Session) -> Result<()> {
    if session.flags().close_reason() == Some(CloseReason::RestoreUnfinished) {
        return Err(CloseReason::RestoreUnfinished.error());
    }
    Ok(())
}

/// The executor behind admission control.
pub struct Limited {
    inner: SharedExecutor,
    limiter: Arc<Limiter>,
}

impl std::fmt::Debug for Limited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Limited").finish_non_exhaustive()
    }
}

/// `exec` behind `limiter`'s admission.
#[must_use]
pub fn limited(exec: SharedExecutor, limiter: Arc<Limiter>) -> SharedExecutor {
    Arc::new(Limited {
        inner: exec,
        limiter,
    })
}

impl Executor for Limited {
    fn open(&self, login: &LoginInfo) -> Box<dyn SessionExec> {
        Box::new(LimitedSession {
            inner: self.inner.open(login),
            gate: self.limiter.session_gate(
                login.principal.tenant,
                Arc::from(login.principal.user.as_str()),
            ),
        })
    }
}

struct LimitedSession {
    inner: Box<dyn SessionExec>,
    gate: SessionGate,
}

#[async_trait]
impl SessionExec for LimitedSession {
    async fn point_read(
        &mut self,
        cx: &mut ExecCtx<'_>,
        stmt: crate::pipeline::StmtRef,
        params: &sprig_proto_mysql::command::ExecuteParams,
    ) -> Result<crate::pipeline::PointRead> {
        clock_gate(cx.session, None)?;
        restore_gate(cx.session)?;
        let high = cx.session.state() == SessionState::InTransaction;
        let _permit = self.gate.admit(high).await?;
        self.inner.point_read(cx, stmt, params).await
    }

    fn holds_idle(&self) -> bool {
        self.inner.holds_idle()
    }

    fn release_idle(&mut self) {
        self.inner.release_idle();
    }

    fn keep_idle(&mut self, on: bool) {
        self.inner.keep_idle(on);
    }

    async fn execute(
        &mut self,
        cx: &mut ExecCtx<'_>,
        req: Request,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        // Every walker after the parser recurses once per operator of a
        // chain: a statement deeper than a worker's stack would abort the
        // gateway, so it is refused here, before anything parses it.
        clock_gate(cx.session, Some(&req))?;
        restore_gate(cx.session)?;
        if let Request::Query { sql, .. } | Request::Prepare { sql } = &req {
            too_deep(sql)?;
        }
        let _permit = if free_pass(&req) {
            None
        } else {
            let high = cx.session.state() == SessionState::InTransaction;
            Some(self.gate.admit(high).await?)
        };
        self.inner.execute(cx, req, out).await
    }

    async fn init_db(&mut self, cx: &mut ExecCtx<'_>, schema: &str) -> Result<()> {
        self.inner.init_db(cx, schema).await
    }

    async fn reset(&mut self, cx: &mut ExecCtx<'_>) -> Result<()> {
        self.inner.reset(cx).await
    }

    async fn abandoned(&mut self, cx: &mut ExecCtx<'_>, why: Abandon) {
        self.inner.abandoned(cx, why).await;
    }

    fn take_cut_commit(&mut self) -> Option<Result<()>> {
        self.inner.take_cut_commit()
    }

    async fn close(&mut self) {
        self.inner.close().await;
    }

    fn attach_capture(&mut self, capture: crate::workload::SessionCapture) {
        self.inner.attach_capture(capture);
    }

    fn workload(&self, db: &str, table: &str) -> Option<crate::workload::FrontCapture> {
        self.inner.workload(db, table)
    }

    fn idle_timeout(&self) -> Option<std::time::Duration> {
        self.inner.idle_timeout()
    }

    fn net_timeouts(&self) -> (Option<std::time::Duration>, Option<std::time::Duration>) {
        self.inner.net_timeouts()
    }

    fn set_internal(&mut self, on: bool) {
        self.inner.set_internal(on);
    }

    fn relations_of(&self, text: &[u8]) -> Result<Option<crate::pipeline::Relations>> {
        self.inner.relations_of(text)
    }

    fn row_policy_binds(&self, object: u64) -> Option<bool> {
        self.inner.row_policy_binds(object)
    }

    async fn row_policy_predicate(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        name: &str,
        qual: &str,
        using: &[sprig_sql::rls::Cmd],
        check: Option<u8>,
    ) -> Option<Result<Option<String>>> {
        self.inner
            .row_policy_predicate(session, db, name, qual, using, check)
            .await
    }

    async fn row_policy_texts(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        name: &str,
        qual: &str,
        collation: u16,
    ) -> Option<Result<Option<crate::tenant::rls::PolicyTexts>>> {
        self.inner
            .row_policy_texts(session, db, name, qual, collation)
            .await
    }

    fn engine_database(&self, name: &str) -> bool {
        self.inner.engine_database(name)
    }

    fn row_policy_docs(&self) -> Option<std::sync::Arc<crate::tenant::rls::DocViews>> {
        self.inner.row_policy_docs()
    }

    fn holds_tenant_privilege(&self, action: sprig_auth::authz::Action) -> Option<bool> {
        self.inner.holds_tenant_privilege(action)
    }

    fn holds_privilege_on(
        &self,
        action: sprig_auth::authz::Action,
        db: &str,
        name: Option<&str>,
    ) -> Option<bool> {
        self.inner.holds_privilege_on(action, db, name)
    }

    fn row_guard(&self) -> Option<std::sync::Arc<sprig_doc::docstore::guard::RowGuard>> {
        self.inner.row_guard()
    }

    fn set_claims(&mut self, claims: Option<std::sync::Arc<serde_json::Value>>) {
        self.inner.set_claims(claims);
    }

    fn lend_engine_txn(
        &mut self,
        txn: Option<sprig_engine::txn::Txn>,
    ) -> Option<crate::pipeline::LentBack> {
        self.inner.lend_engine_txn(txn)
    }
}

#[cfg(test)]
mod tests;
