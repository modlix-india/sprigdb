//! Draining older table definitions (SE2535): a gateway acknowledges a
//! tenant's catalog version only once the statements and transactions
//! that use an older definition of one of its tables here have finished,
//! and a transaction that used a definition older than the one the
//! gateway acknowledged can't commit.
//!
//! ```text
//! publication request for tenant t (mongo::publish::Publisher::on_request):
//!   load t's catalog
//!   drain: wait until no statement or transaction here uses a table
//!     definition older than the loaded one (Engine::drain_older), for at
//!     most ddl.definition_drain_ms
//!   note the loaded versions; the commits that passed their check before
//!     the note finish first
//!   acknowledge
//! commit of a transaction that wrote (store::Tx::finish):
//!   it used a table under a definition older than the one noted, or the
//!   gateway's lease lapsed and t's catalog wasn't reloaded since: 1412
//! ```
//!
//! So no gateway holds a transaction of an older definition that can still
//! commit once a change goes past the barrier (`ddl_barrier`): at most two
//! adjacent definitions are in use (LLD 08). Without the drain a
//! transaction on another gateway that wrote a table before `ADD UNIQUE`
//! and committed after its build left index entries missing (IMPOSSIBLE
//! row 7).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use sprig_catalog::TenantCatalog;
use sprig_common::Result;
use sprig_common::ids::TenantId;
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use super::Engine;

/// `ddl.definition_drain_ms`: how long a gateway waits for the statements
/// and transactions using a table's older definition before it
/// acknowledges the newer one (SE2535).
pub(crate) static DEFINITION_DRAIN_MS: Setting<u64> = Setting {
    key: "ddl.definition_drain_ms",
    default: 2_000,
    scopes: Scopes::TREE,
    hard: HardBounds::range(0, 60_000),
    apply: Apply::Live,
    operator_only: false,
    owner: 21,
    doc: "How long each gateway waits for its open statements and transactions on a table's older definition before it acknowledges a definition change; past it, those transactions end with 1412 at COMMIT",
};
sprig_settings::register!(DEFINITION_DRAIN_MS);

/// What one engine noted of one tenant's definitions, and its commits in
/// flight.
#[derive(Default)]
struct Defs {
    /// The newest catalog version of each table (object) acknowledged.
    newest: RwLock<HashMap<u32, u64>>,
    /// Counts the notes; its parity picks the counter of `active` a
    /// commit enters.
    epoch: AtomicU64,
    /// Commits that passed their check and haven't finished, by the
    /// parity of the epoch they entered in.
    active: [AtomicUsize; 2],
    /// One note at a time.
    one: tokio::sync::Mutex<()>,
}

impl Defs {
    fn newer(&self, object: u32, version: u64) -> bool {
        self.newest
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&object)
            .is_some_and(|n| *n > version)
    }
}

/// Per (engine address, tenant).
type Noted = HashMap<(usize, u64), Arc<Defs>>;

static DEFS: LazyLock<RwLock<Noted>> = LazyLock::new(RwLock::default);

/// Something was noted in this process: commits check from then on.
static ANY: AtomicBool = AtomicBool::new(false);

fn defs(eng: usize, tenant: u64) -> Option<Arc<Defs>> {
    DEFS.read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&(eng, tenant))
        .cloned()
}

/// The newest catalog version of table `object` noted for `tenant`.
pub(crate) fn newest(eng: usize, tenant: u64, object: u32) -> Option<u64> {
    if !ANY.load(Ordering::Acquire) {
        return None;
    }
    defs(eng, tenant)?
        .newest
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&object)
        .copied()
}

/// Forgets what was noted for the engine at `eng`.
pub(crate) fn forget(eng: usize) {
    if ANY.load(Ordering::Acquire) {
        DEFS.write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(e, _), _| *e != eng);
    }
}

/// A commit that passed its check: a note waits until it is dropped.
pub(crate) struct Committing {
    defs: Arc<Defs>,
    slot: usize,
}

impl Committing {
    fn enter(defs: Arc<Defs>) -> Self {
        loop {
            let e = defs.epoch.load(Ordering::SeqCst);
            let slot = usize::from(e % 2 == 1);
            defs.active[slot].fetch_add(1, Ordering::SeqCst);
            if defs.epoch.load(Ordering::SeqCst) == e {
                return Self { defs, slot };
            }
            defs.active[slot].fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Drop for Committing {
    fn drop(&mut self) {
        self.defs.active[self.slot].fetch_sub(1, Ordering::SeqCst);
    }
}

/// The check before the commit of a transaction of the engine at `eng`
/// that wrote, over the tables it used: (tenant, object, catalog version
/// of the definition used). Keep what it returns until the commit is
/// durable.
///
/// # Errors
/// 1412 when one of them was used under a definition older than the one
/// noted, or the gateway's lease lapsed and the tenant's catalog wasn't
/// reloaded since (the gateway may have been fenced while a change went
/// on).
pub(crate) fn check(
    eng: usize,
    uses: impl IntoIterator<Item = (u64, u32, u64)>,
) -> Result<Vec<Committing>> {
    let watching = crate::mongo::publish::watching();
    if !watching && !ANY.load(Ordering::Acquire) {
        return Ok(Vec::new());
    }
    let mut seen: Vec<(u64, Option<Arc<Defs>>)> = Vec::new();
    let mut out = Vec::new();
    for (tenant, object, version) in uses {
        let d = if let Some((_, d)) = seen.iter().find(|(t, _)| *t == tenant) {
            d.clone()
        } else {
            if watching && crate::mongo::publish::stale(TenantId(tenant)).is_some() {
                return Err(super::ddl::definition_changed());
            }
            let d = defs(eng, tenant);
            if let Some(d) = &d {
                out.push(Committing::enter(Arc::clone(d)));
            }
            seen.push((tenant, d.clone()));
            d
        };
        if d.is_some_and(|d| d.newer(object, version)) {
            return Err(super::ddl::definition_changed());
        }
    }
    Ok(out)
}

/// Notes `newest` (object to catalog version) for `tenant` on the engine
/// at `eng`: transactions that used an older definition fail their commit
/// check from now on; returns once the commits that passed it before
/// are done.
pub(crate) async fn note(eng: usize, tenant: u64, newest: &HashMap<u32, u64>) {
    let d = {
        let mut m = DEFS.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(m.entry((eng, tenant)).or_default())
    };
    ANY.store(true, Ordering::Release);
    let _one = d.one.lock().await;
    {
        let mut m = d.newest.write().unwrap_or_else(PoisonError::into_inner);
        for (o, v) in newest {
            let e = m.entry(*o).or_insert(0);
            *e = (*e).max(*v);
        }
    }
    let slot = usize::from(d.epoch.fetch_add(1, Ordering::SeqCst) % 2 == 1);
    let started = Instant::now();
    let mut said = 0;
    while d.active[slot].load(Ordering::SeqCst) > 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let s = started.elapsed().as_secs() / 5;
        if s > said {
            said = s;
            tracing::warn!(
                tenant,
                waited_s = s * 5,
                "a definition note still waits for commits that passed their check before it"
            );
        }
    }
}

/// The catalog version of each of the tenant's engine tables in `cat`.
fn versions(cat: &TenantCatalog) -> HashMap<u32, u64> {
    super::catalog::of(cat).map_or_else(HashMap::new, |ec| {
        ec.tables
            .iter()
            .filter_map(|(o, p)| {
                let d = p.as_ref().as_ref().ok()?;
                Some((u32::try_from(o.0).ok()?, d.version))
            })
            .collect()
    })
}

/// The drain's bound for `tenant` (the barrier gives the gateways this
/// long more before it fences one).
pub(crate) fn bound(tenant: u64) -> Duration {
    Duration::from_millis(
        crate::reader::tenant_value(&DEFINITION_DRAIN_MS, tenant)
            .unwrap_or(DEFINITION_DRAIN_MS.default),
    )
}

/// Drains `tenant`'s older definitions on `e` for at most `bound` (when
/// given), then notes `newest`. Returns how many statements and
/// transactions still used an older definition when it gave up waiting.
pub(crate) async fn settle_on(
    e: &Engine,
    tenant: u64,
    newest: &HashMap<u32, u64>,
    bound: Option<Duration>,
) -> usize {
    let left = match bound {
        Some(b) => e.drain_older(tenant, newest, b).await,
        None => 0,
    };
    note(e.addr(), tenant, newest).await;
    left
}

/// After this gateway loaded `tenant`'s catalog `cat` for a publication
/// request (`drain`), or reloaded it after its lease lapsed: drains and
/// notes its definitions on the node's engine, when it is open.
pub(crate) async fn settle(tenant: u64, cat: &TenantCatalog, drain: bool) {
    let Some(e) = super::engine_if_open() else {
        return;
    };
    let newest = versions(cat);
    if newest.is_empty() {
        return;
    }
    let b = drain.then(|| bound(tenant));
    let started = Instant::now();
    let left = settle_on(e, tenant, &newest, b).await;
    if left > 0 {
        metrics::counter!("sprig_ddl_definition_drain_left_total").increment(left as u64);
        tracing::warn!(
            tenant,
            version = cat.version,
            left,
            waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "statements and transactions on an older table definition outlived ddl.definition_drain_ms: their commits fail with 1412"
        );
    }
}
