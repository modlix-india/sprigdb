//! Tenant bootstrap and deletion in the tenant tree.
//!
//! ```text
//! sprigctl tenant create acme --dc mum1 [--under platform] [--residency ...] [--admin admin]
//! global controller: validate name, parent and residency; allocate the id; create
//!   tenant-names/acme and tenants/<id> (state creating, versions 0) in one txn
//! home DC controller, job tenant_bootstrap (idempotent, progress in sprig.bootstrap):
//!   pick a cluster (least busy without a hint); create shardmaps/<id>/0;
//!   CREATE DATABASE t<id>_sprig; run all migrations; insert internal keys;
//!   copy the ancestry and ancestors' settings (tree_settings reconcile);
//!   create the admin user with backend grants; state creating → active
//! ```
//!
//! [`TenantService`] serves the Admin API's tenant calls and runs the
//! bootstrap; the [`TenantLifecycle`] loop (`tenant_bootstrap`, DC leader)
//! finishes what a crash or a lost request left behind: a tenant still
//! `creating` is bootstrapped again, and one past
//! `catalog.bootstrap_timeout_minutes` becomes `failed` with an alert; a
//! tenant `deleting` is cleaned up. Every step is idempotent:
//!
//! 1. **Placement.** The shard map `shardmaps/<id>/0` records the choice,
//!    written once with a `Missing` guard and the DC leader's token, so two
//!    runs agree. Placement: the `--cluster` asked for, else the active cluster of the DC holding the
//!    fewest catalogs, ties to the lower cluster number. The choice, its
//!    reason and the counts considered are logged as a `tenant.place`
//!    decision and kept in `sprig.bootstrap`.
//! 2. **Catalog.** Bootstrap creates `t<id>_sprig` with the tenant's
//!    owner mark as the schema's comment (`sprig tenant <id> <incarnation>`,
//!    in the same statement), then the migrator runs every module's
//!    migrations (`CREATE ... IF NOT EXISTS`, serialized by `GET_LOCK`). A
//!    schema that already exists is adopted only if it carries this
//!    tenant's mark (a re-run); any other is an earlier tenant's, and
//!    bootstrap refuses it: the catalog shard map is removed (so deleting
//!    the tenant never touches that schema) and the tenant becomes
//!    `failed` with an alert.
//! 3. **Ancestry.** The `tree_settings` reconcile (`TreeSync`) writes
//!    `sprig.ancestry`, `sprig.ancestor_versions` and the ancestors' rows,
//!    in one versioned change (`change()` doesn't check the tenant's state,
//!    so it works while `creating`).
//! 4. **Hooks** ([`BootstrapHooks`]): the admin user, the verifier tables,
//!    and the backend accounts and grants belong to other modules; they
//!    plug in here.
//! 5. **Active.** The entry goes `creating` → `active` in a transaction
//!    guarded by its mod revision.
//!
//! Bootstrap creates no logical database; the first one comes
//! from the tenant's own `CREATE DATABASE`.
//!
//! **Deletion** (`delete_tenant`): only a leaf that is
//! `active` or `failed`; the entry becomes `deleting` and the parent's
//! child count drops in one transaction. Cleanup ([`cleanup`]'s steps)
//! then ends the tenant's mover jobs, runs the hooks' `dropping`, waits
//! while the catalog lists live databases, removes the tenant's schemas,
//! accounts and name rows on every cluster of the DC by exact names
//! (`sprig_cluster::purge`), drops the catalog schema (left alone if it
//! carries another tenant's mark), deletes its finished job records and
//! its keys in the DC tier, and finally the entry and its name.
//!
//! **Ids are never reused.** Besides the directory's counter,
//! a new tenant's id is raised past every schema shaped like a tenant's
//! (`t<id>_sprig`, `t<id>_d...`) already on the DC's active clusters, so a
//! counter that was lost (a deployment rebuilt over clusters that kept an
//! earlier tenant's schemas) can't hand out an id whose schemas exist. The
//! owner mark is the backstop for a cluster that couldn't be read then.
//! Ids come from `tenant.id_min..=tenant.id_max` (global keys; by default
//! every id): the counter starts at the range's lowest id, only schemas
//! inside the range raise it, and a used-up range fails creation with
//! 39080. Deployments sharing MariaDB servers take separate ranges.
//!
//! Bootstrap doesn't go through the scheduler as a job: the Admin API call
//! runs it inline and the `tenant_bootstrap` loop is the crash backstop, so
//! `sprigctl tenant create` returns once the tenant is active. The
//! bootstrap deadline is measured from when this leader first saw the
//! tenant `creating` (the entry's `created_at` is for people only).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_catalog::bootstrap::{
    BootstrapProgress, BootstrapStep, CatalogClaim, catalog_owner, claim_catalog, create_catalog,
    drop_catalog, read_progress, read_progress_records, tenant_schema_ids, write_progress,
    write_progress_records,
};
use sprig_catalog::migrate::MigrateOpts;
use sprig_catalog::placement::ShardMap;
use sprig_catalog::settings::BOOTSTRAP_TIMEOUT_MINUTES;
use sprig_catalog::{CatalogEndpoint, Migrator, Module, SettingsBackend, SettingsTx, Store};
use sprig_common::ids::{ClusterId, DcId, JobId, TenantId};
use sprig_common::names::SchemaName;
use sprig_common::time::Clock;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::{Cmp, Consistency, ListOpts, MetaStore, Op, Record, Txn};
use sprig_settings::{LiveSettings, SettingCtx};

use crate::admin::types::{
    CreateTenantRequest, CreateTenantResponse, ListTenantsResponse, TenantView,
};
use crate::catalogs::ShardMapLocator;
use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler, WatchSpec};
use crate::settings::{TENANT_ID_MAX, TENANT_ID_MIN, TENANT_MAX_DEPTH};
use crate::tree::{Directory, DirectoryEntry, IdRange, NewTenant, StoredEntry, TenantState};
use crate::tree_settings::{SyncOutcome, TreeSync};

/// Other modules' parts of bootstrap and deletion.
#[async_trait::async_trait]
pub trait BootstrapHooks: Send + Sync + 'static {
    /// Catalog modules migrated with the core module (the verifier
    /// tables, the privileges, ...).
    fn modules(&self) -> Vec<Module> {
        Vec::new()
    }

    /// After the catalog and the ancestry: the admin user, the backend
    /// accounts and grants. Must be idempotent.
    ///
    /// # Errors
    /// The hook's error; bootstrap retries.
    async fn catalog_ready(
        &self,
        _tenant: &DirectoryEntry,
        _catalog: &CatalogEndpoint,
    ) -> Result<()> {
        Ok(())
    }

    /// Before a deleted tenant's catalog is dropped (`None` if it never
    /// got one): backend accounts are removed here. Must be idempotent.
    ///
    /// # Errors
    /// The hook's error; cleanup retries.
    async fn dropping(
        &self,
        _tenant: &DirectoryEntry,
        _catalog: Option<&CatalogEndpoint>,
    ) -> Result<()> {
        Ok(())
    }
}

/// No hooks.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoHooks;

impl BootstrapHooks for NoHooks {}

/// The Admin API's tenant calls (`sprig.admin.v1.Tenants`).
#[async_trait::async_trait]
pub trait TenantAdmin: Send + Sync {
    /// Creates a tenant and bootstraps it; re-running for a tenant still
    /// `creating` continues its bootstrap. `guard` is the DC leader's.
    ///
    /// # Errors
    /// As [`TenantService::create`].
    async fn create(
        &self,
        req: CreateTenantRequest,
        guard: Vec<Cmp>,
    ) -> Result<CreateTenantResponse>;
    /// Every tenant.
    ///
    /// # Errors
    /// The store's errors.
    async fn list(&self) -> Result<ListTenantsResponse>;
    /// One tenant by name, with its ancestry and catalog cluster.
    ///
    /// # Errors
    /// 39072 for an unknown name.
    async fn show(&self, name: &str) -> Result<TenantView>;
    /// Deletes a leaf tenant: `deleting`, then cleanup.
    ///
    /// # Errors
    /// As [`TenantService::delete`].
    async fn delete(&self, name: &str, guard: Vec<Cmp>) -> Result<TenantView>;
}

/// What a bootstrap run ended with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bootstrapped {
    /// The entry after the run.
    pub entry: DirectoryEntry,
    /// The catalog's cluster.
    pub cluster: ClusterId,
    /// Why it went there.
    pub placement: String,
}

/// Bootstraps, shows and deletes tenants homed in this DC.
pub struct TenantService<B: SettingsBackend>
where
    B::Tx: SettingsTx,
{
    directory: Directory,
    dc_store: Arc<dyn MetaStore>,
    dc: DcId,
    locator: ShardMapLocator,
    tree: Arc<TreeSync<B>>,
    hooks: Arc<dyn BootstrapHooks>,
    migrator: Migrator,
    clock: Arc<dyn Clock>,
    live: Option<LiveSettings>,
    /// The catalog reconciler's drop of a deleted tenant's databases.
    dropper: std::sync::OnceLock<Arc<dyn DeletedDatabases>>,
    /// When this controller first found each deleted tenant still holding
    /// databases.
    waiting_dbs: Mutex<HashMap<TenantId, Instant>>,
    /// One bootstrap per tenant at a time in this controller: the Admin
    /// API call and the `tenant_bootstrap` loop both start one for a new
    /// tenant ([`bootstrap`](Self::bootstrap)).
    bootstrapping: Mutex<HashMap<TenantId, Arc<tokio::sync::Mutex<()>>>>,
    /// The DC's unit descriptors, followed by a watch from the first
    /// placement on: how many units each node holds and is home to, without
    /// listing every descriptor for each new tenant.
    units: std::sync::OnceLock<Arc<sprig_catalog::units::UnitDirectory>>,
}

impl<B: SettingsBackend> std::fmt::Debug for TenantService<B>
where
    B::Tx: SettingsTx,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantService")
            .field("dc", &self.dc)
            .finish_non_exhaustive()
    }
}

/// Drops a deleted tenant's remaining databases through the DDL path (the
/// catalog reconciler's pass over a `deleting` tenant), so cleanup
/// needn't wait for the reconciler's next interval.
#[async_trait::async_trait]
pub trait DeletedDatabases: Send + Sync + 'static {
    /// Resolves the tenant's stuck DDL jobs and drops every database the
    /// catalog still lists; returns what failed, one line each.
    ///
    /// # Errors
    /// When the catalog or the cluster can't be read at all.
    async fn drop_databases(&self, tenant: TenantId) -> Result<Vec<String>>;
}

/// How long a deleted tenant's databases may resist the DDL path before
/// cleanup marks them dropped in the catalog it is about to drop anyway
/// (their schemas still go in step 3, by id): a stuck job, an instance
/// database the DDL path refuses, a cluster that keeps failing. The
/// reconciler resolves stuck jobs after
/// `catalog.stuck_state_minutes` (15), so this is longer.
pub const DELETED_DATABASES_GRACE: Duration = Duration::from_secs(20 * 60);

/// How a deleted tenant's cleanup ([`TenantService::cleanup`]) ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cleanup {
    /// Finished: nothing of the tenant is left (or it was already gone).
    Done,
    /// Waiting for this many mover jobs of the tenant to end (cancelled,
    /// or told to drop their retained copies now).
    WaitingForJobs(usize),
    /// Waiting for this many databases of the tenant to be dropped:
    /// the loop looks again soon, dropping them again.
    WaitingForDatabases(u64),
}

/// How soon the tenant loop looks again at a deletion waiting for its
/// mover jobs. Short: a worker finishes a job within seconds of its
/// retention being ended, and a blocked key would wait 30 s (longer than
/// `deploy/compose/gateway-dev.sh down` used to wait).
pub const CLEANUP_JOBS_RECHECK: Duration = Duration::from_secs(2);

/// How soon the tenant loop drops a deleted tenant's remaining databases
/// again (before, a blocked key waited 30 s and the databases
/// went only at the catalog reconciler's next pass, up to 5 minutes).
pub const CLEANUP_DATABASES_RECHECK: Duration = Duration::from_secs(5);

/// The cluster id a tenant's catalog shard map names when its DC has no
/// MariaDB cluster: no cluster has it, so nothing of the tenant can reach
/// MariaDB.
pub const ENGINE_ONLY_CLUSTER: &str = "engine-only";

fn engine_only_cluster() -> Result<ClusterId> {
    ClusterId::new(ENGINE_ONLY_CLUSTER).map_err(|e| SprigError::internal(e.to_string()))
}

fn placement_unavailable(message: String) -> SprigError {
    SprigError::new(SprigCode::PlacementUnavailable, message)
}

/// The mark a tenant's catalog schema carries as its comment: the id and
/// this creation's incarnation (`created_at` for entries made before
/// incarnations existed).
fn owner_mark(e: &DirectoryEntry) -> String {
    let incarnation = if e.incarnation.is_empty() {
        &e.created_at
    } else {
        &e.incarnation
    };
    format!("sprig tenant {} {incarnation}", e.tenant_id)
}

impl<B: SettingsBackend> TenantService<B>
where
    B::Tx: SettingsTx,
{
    /// The service of DC `dc_store`'s tier: catalogs found with `locator`,
    /// ancestry copied by `tree` (whose directory is used), `hooks` for
    /// other modules, `live` for `tenant.max_depth` and the bootstrap
    /// deadline (defaults without it).
    ///
    /// # Errors
    /// `Internal` if `dc_store` isn't a DC tier or a hook's module is
    /// invalid.
    pub fn new(
        dc_store: Arc<dyn MetaStore>,
        locator: ShardMapLocator,
        tree: Arc<TreeSync<B>>,
        hooks: Arc<dyn BootstrapHooks>,
        clock: Arc<dyn Clock>,
        live: Option<LiveSettings>,
    ) -> Result<Self> {
        let sprig_meta::Tier::Dc(dc) = dc_store.tier().clone() else {
            return Err(SprigError::internal(
                "tenant bootstrap needs a DC tier store",
            ));
        };
        let migrator = Migrator::new(&hooks.modules())?.with_clock(Arc::clone(&clock));
        Ok(Self {
            directory: tree.directory().clone(),
            dc_store,
            dc,
            locator,
            tree,
            hooks,
            migrator,
            clock,
            live,
            dropper: std::sync::OnceLock::new(),
            waiting_dbs: Mutex::new(HashMap::new()),
            bootstrapping: Mutex::new(HashMap::new()),
            units: std::sync::OnceLock::new(),
        })
    }

    /// Step 2: the deleted tenant's databases go here, through
    /// the DDL path (the catalog reconciler's pass for a `deleting`
    /// tenant: stuck jobs resolved, every listed database dropped, inherited
    /// instance databases included), not only when the reconciler's next
    /// interval comes. Databases that still resist after
    /// [`DELETED_DATABASES_GRACE`] are marked dropped in the catalog,
    /// whose schemas step 3 drops by id anyway. Returns how many are left.
    async fn drop_databases(&self, id: TenantId) -> Result<u64> {
        // A tenant placed with no MariaDB cluster has nothing there, even
        // if an older build noted otherwise: its drops ask MariaDB nothing.
        if self
            .locator
            .cluster_of(id)
            .await?
            .is_some_and(|c| c.as_str() == ENGINE_ONLY_CLUSTER)
        {
            sprig_catalog::migrate::note_no_mariadb(id).await?;
        }
        let mut live = cleanup::live_databases(id).await?;
        if live == 0 {
            self.waiting_dbs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&id);
            return Ok(0);
        }
        if let Some(d) = self.dropper.get() {
            match d.drop_databases(id).await {
                Ok(errors) => {
                    for e in errors {
                        tracing::warn!(tenant = %id, error = %e, "a deleted tenant's database wasn't dropped yet");
                    }
                }
                Err(e) => {
                    tracing::warn!(tenant = %id, error = %e, "the deleted tenant's databases weren't dropped yet");
                }
            }
            live = cleanup::live_databases(id).await?;
        }
        if live == 0 {
            self.waiting_dbs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&id);
            return Ok(0);
        }
        let since = *self
            .waiting_dbs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(id)
            .or_insert_with(Instant::now);
        if since.elapsed() < DELETED_DATABASES_GRACE {
            tracing::info!(tenant = %id, databases = live, "tenant cleanup waits for its databases to be dropped");
            return Ok(live);
        }
        let n = cleanup::mark_databases_dropped(id).await?;
        tracing::warn!(alert = "TenantCleanupForcedDatabases", tenant = %id, databases = n,
            "the deleted tenant's databases resisted the DDL path; marked dropped, their schemas go by id");
        self.waiting_dbs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
        cleanup::live_databases(id).await
    }

    /// Lets cleanup drop a deleted tenant's databases itself (the catalog
    /// reconciler); without it cleanup waits for the reconciler's loop.
    pub fn set_database_dropper(&self, d: Arc<dyn DeletedDatabases>) {
        let _ = self.dropper.set(d);
    }

    /// The directory.
    #[must_use]
    pub fn directory(&self) -> &Directory {
        &self.directory
    }

    /// The DC.
    #[must_use]
    pub fn dc(&self) -> &DcId {
        &self.dc
    }

    fn max_depth(&self) -> u32 {
        self.live.as_ref().map_or(TENANT_MAX_DEPTH.default, |l| {
            l.get(&TENANT_MAX_DEPTH, &SettingCtx::process(&self.dc))
        })
    }

    /// `tenant.id_min..=tenant.id_max` (global keys).
    fn id_range(&self) -> IdRange {
        self.live.as_ref().map_or(IdRange::ALL, |l| {
            let ctx = SettingCtx::process(&self.dc);
            IdRange {
                min: l.get(&TENANT_ID_MIN, &ctx),
                max: l.get(&TENANT_ID_MAX, &ctx),
            }
        })
    }

    fn bootstrap_timeout(&self) -> Duration {
        let m = self
            .live
            .as_ref()
            .map_or(BOOTSTRAP_TIMEOUT_MINUTES.default, |l| {
                l.get(&BOOTSTRAP_TIMEOUT_MINUTES, &SettingCtx::process(&self.dc))
            });
        Duration::from_secs(m.saturating_mul(60))
    }

    /// Creates `req.name` in the directory and bootstraps it
    /// here. A tenant of that name still `creating` under the same parent
    /// is bootstrapped again (a re-run after a crash); one already `active`
    /// is returned with `created: false`.
    ///
    /// # Errors
    /// 39792 for a bad name; 39360 if the name belongs to another tenant;
    /// 39072, 39303, 39508 or 39509 for the parent; 39507 when the
    /// parent's residency doesn't allow this DC; 39120 if no cluster can
    /// take the catalog; 39504 off the leader; catalog errors.
    pub async fn create(
        &self,
        req: &CreateTenantRequest,
        guard: &[Cmp],
    ) -> Result<CreateTenantResponse> {
        let parent = match &req.parent {
            Some(p) => Some(self.directory.require(p).await?),
            None => None,
        };
        let parent_id = parent.as_ref().map(|p| p.body().tenant_id);
        let (entry, created) = if let Some(e) = self.directory.by_name(&req.name).await? {
            let b = e.body();
            let same = b.parent() == parent_id && b.home_dc == self.dc;
            if !same || !matches!(b.state, TenantState::Creating | TenantState::Active) {
                return Err(SprigError::new(
                    SprigCode::TenantExists,
                    format!("a tenant named {:?} exists ({})", req.name, b.state),
                ));
            }
            (e, false)
        } else {
            if let Some(c) = &req.cluster
                && !self.locator.pools().placeable().await?.contains(c)
            {
                return Err(placement_unavailable(format!(
                    "cluster {c} is not an active cluster of dc {}",
                    self.dc
                )));
            }
            let now_ms = self
                .clock
                .wall()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
            let parent_raw = match &parent {
                Some(p) => {
                    sprig_shard::home::read_home(&**self.directory.store(), p.body().tenant_id)
                        .await?
                        .map(|pe| pe.raw)
                }
                None => None,
            };
            // Without a --cluster hint the tenant is
            // homed in the least busy DC its parent's residency allows.
            let home = match &req.cluster {
                Some(_) => self.dc.clone(),
                None => self.least_busy_home(parent_raw.as_ref(), now_ms).await?,
            };
            // A child's residency lies within its parent's;
            // its home must be one of the parent's allowed DCs.
            let inherited = match (&parent, &parent_raw) {
                (Some(p), Some(raw)) => {
                    crate::residency::child_block(&p.body().name, raw, &home, now_ms)?
                }
                _ => None,
            };
            let ids = self.id_range();
            self.reserve_ids_past_tenant_schemas(ids).await?;
            let new = NewTenant {
                name: req.name.clone(),
                parent: parent_id,
                home_dc: home.clone(),
                placement_hint: req.cluster.clone(),
            };
            let e = self
                .directory
                .create_in(&new, self.max_depth(), ids, self.clock.wall())
                .await?;
            if let Some(b) = &inherited {
                crate::residency::write_block(&**self.directory.store(), e.body().tenant_id, b)
                    .await?;
            }
            if home != self.dc {
                // That DC's leader bootstraps it (its `tenant_bootstrap`
                // loop takes every `creating` tenant homed there).
                return self.await_remote(e.body().tenant_id, &home).await;
            }
            (e, true)
        };
        // A new tenant's unit may still be electing its leader, or moving
        // it to the home node: such answers are retried for a while here
        // (the `tenant_bootstrap` loop finishes the tenant anyway).
        let id = entry.body().tenant_id;
        let deadline = Instant::now() + Duration::from_secs(15);
        let done = loop {
            match self.bootstrap(id, guard).await {
                Err(e)
                    if matches!(
                        e.code(),
                        Some(SprigCode::CatalogUnavailable | SprigCode::ShardMoved)
                    ) && Instant::now() < deadline =>
                {
                    tracing::debug!(tenant = %id, error = %e, "tenant bootstrap retried");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                r => break r?,
            }
        };
        let tenant = self.show_id(done.entry.tenant_id).await?;
        Ok(CreateTenantResponse {
            created,
            tenant,
            placement: Some(done.placement),
        })
    }

    /// The home of a new tenant without a `--cluster` hint (least-busy
    /// placement): the least busy active DC the parent's
    /// residency allows, by the `dc-load` records; this DC when none has a
    /// fresh record yet (a new deployment) and it is allowed.
    ///
    /// # Errors
    /// 39525 when no allowed DC can take it; the store's errors.
    async fn least_busy_home(
        &self,
        parent_raw: Option<&serde_json::Map<String, serde_json::Value>>,
        now_ms: u64,
    ) -> Result<DcId> {
        let allowed = parent_raw.and_then(sprig_shard::home::allowed_dcs);
        let ctx = SettingCtx::process(&self.dc);
        let (weights, stability_min) = self.live.as_ref().map_or_else(
            || {
                (
                    sprig_balancer::settings::LeastBusyWeights::default(),
                    sprig_balancer::settings::RECOVERY_STABILITY_MINUTES.default,
                )
            },
            |l| {
                (
                    sprig_balancer::settings::LeastBusyWeights::parse(
                        &l.get(&sprig_balancer::settings::LEAST_BUSY_WEIGHTS, &ctx),
                    ),
                    l.get(&sprig_balancer::settings::RECOVERY_STABILITY_MINUTES, &ctx),
                )
            },
        );
        match crate::least_busy::place_new_tenant(
            &**self.directory.store(),
            allowed.as_ref(),
            &weights,
            stability_min.saturating_mul(60_000),
            now_ms,
        )
        .await
        {
            Ok((dc, reason, scores)) => {
                tracing::info!(home = %dc, reason, ?scores, "tenant.place: new tenant's home DC");
                Ok(dc)
            }
            Err(e)
                if e.code() == Some(SprigCode::NoDcCapacity)
                    && allowed.as_ref().is_none_or(|a| a.contains(&self.dc)) =>
            {
                tracing::info!(home = %self.dc, error = %e, "tenant.place: no fresh dc-load; homed here");
                Ok(self.dc.clone())
            }
            Err(e) => Err(e),
        }
    }

    /// Waits until `id`, created here but homed in `home`, is bootstrapped
    /// by that DC's leader (up to `catalog.bootstrap_timeout_minutes`).
    async fn await_remote(&self, id: TenantId, home: &DcId) -> Result<CreateTenantResponse> {
        let t0 = Instant::now();
        let limit = self.bootstrap_timeout().min(Duration::from_secs(300));
        loop {
            match self.directory.get(id).await? {
                Some(e) if e.body().state == TenantState::Active => {
                    let tenant = self.show_id(e.body().tenant_id).await?;
                    return Ok(CreateTenantResponse {
                        created: true,
                        tenant,
                        placement: Some(format!("dc {home}: least busy allowed DC")),
                    });
                }
                Some(e) if e.body().state == TenantState::Failed => {
                    return Err(placement_unavailable(format!(
                        "tenant {id}'s bootstrap in dc {home} failed"
                    )));
                }
                Some(_) if t0.elapsed() < limit => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Some(_) => {
                    return Err(SprigError::new(
                        SprigCode::TenantNotReady,
                        format!(
                            "tenant {id} is homed in dc {home}; its bootstrap hasn't finished                              after {:?} (it goes on there)",
                            t0.elapsed()
                        ),
                    ));
                }
                None => return Err(SprigError::internal(format!("tenant {id} vanished"))),
            }
        }
    }

    /// Runs (or continues) `id`'s bootstrap; see the module docs.
    ///
    /// # Errors
    /// 39072 for a tenant that isn't `creating` or `active` here; 39120 if
    /// no cluster can take the catalog; 39504 off the leader; catalog
    /// errors (retryable ones are retried by the loop).
    pub async fn bootstrap(&self, id: TenantId, guard: &[Cmp]) -> Result<Bootstrapped> {
        // The Admin API call runs it inline while the `tenant_bootstrap`
        // loop, woken by the new directory entry, starts it too. Run
        // together, the second one's claim could read the first one's
        // schema in the middle of its `CREATE DATABASE`, with no mark yet,
        // and refuse the tenant's own catalog (39072).
        // Taking turns, the second finds the first's work done.
        let turn = Arc::clone(
            self.bootstrapping
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(id)
                .or_default(),
        );
        let r = {
            let _held = turn.lock().await;
            self.bootstrap_once(id, guard).await
        };
        let mut running = self
            .bootstrapping
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // The map's and ours: nobody else waits.
        if Arc::strong_count(&turn) == 2 {
            running.remove(&id);
        }
        r
    }

    /// [`bootstrap`](Self::bootstrap), with this tenant's turn held.
    #[allow(clippy::too_many_lines)] // checks, catalog (records or schema), steps
    async fn bootstrap_once(&self, id: TenantId, guard: &[Cmp]) -> Result<Bootstrapped> {
        let entry =
            self.directory.get(id).await?.ok_or_else(|| {
                SprigError::new(SprigCode::TenantNotReady, format!("no tenant {id}"))
            })?;
        let b = entry.body().clone();
        if b.home_dc != self.dc {
            return Err(SprigError::new(
                SprigCode::TenantNotReady,
                format!(
                    "tenant {} is homed in {}, not {}",
                    b.name, b.home_dc, self.dc
                ),
            ));
        }
        if !matches!(b.state, TenantState::Creating | TenantState::Active) {
            return Err(SprigError::new(
                SprigCode::TenantNotReady,
                format!("tenant {} is {}", b.name, b.state),
            ));
        }
        let (cluster, placement, considered) = self.place(&b, guard).await?;
        if b.state == TenantState::Creating {
            // Where its engine unit lives, before anything is written to it.
            self.place_unit(&b, guard).await?;
        }
        if b.state == TenantState::Active {
            return Ok(Bootstrapped {
                entry: b,
                cluster,
                placement,
            });
        }
        let pool = self.locator.pools().writer(&cluster).await?;
        let store = Store::new(self.locator.schema(id));
        let mark = owner_mark(&b);
        // Under the real naming the catalog is engine records only: no
        // `t<id>_sprig` until a module beyond the core one first needs it.
        // A test's naming keeps the schema made here.
        let records_only = store.schema() == SchemaName::catalog(id).to_string();
        if records_only {
            self.migrator
                .bootstrap_records(&*crate::catalog_records(), id, &mark)
                .await?;
        } else {
            match claim_catalog(&pool, store.schema(), &mark).await? {
                CatalogClaim::Created | CatalogClaim::Ours => {}
                CatalogClaim::Foreign(found) => {
                    return Err(self
                        .refuse_foreign_catalog(&b, &cluster, store.schema(), &found, guard)
                        .await);
                }
            }
            let opts = MigrateOpts {
                applied_by: format!("controller:{}", self.dc),
                ..MigrateOpts::default()
            };
            create_catalog(&pool, store.schema(), &self.migrator, &opts).await?;
        }
        let progress = |step| {
            let (pool, store, cluster, placement, considered) =
                (&pool, &store, &cluster, &placement, &considered);
            let at = self.clock.wall();
            async move {
                if records_only {
                    write_progress_records(
                        &*crate::catalog_records(),
                        id,
                        step,
                        cluster,
                        placement,
                        considered,
                        at,
                    )
                    .await
                } else {
                    write_progress(pool, store, step, cluster, placement, considered, at).await
                }
            }
        };
        progress(BootstrapStep::Migrated).await?;
        match self.tree.sync_entry(&b).await? {
            SyncOutcome::Current | SyncOutcome::Copied { .. } => {}
            SyncOutcome::Behind(x) => {
                return Err(SprigError::new(
                    SprigCode::CatalogUnavailable,
                    format!("ancestor {x}'s catalog is behind its directory; try again"),
                ));
            }
            SyncOutcome::Blocked(why) => {
                return Err(SprigError::new(SprigCode::TenantNotReady, why));
            }
        }
        progress(BootstrapStep::Ancestry).await?;
        let ep = CatalogEndpoint {
            pool: pool.clone(),
            store: store.clone(),
        };
        self.hooks.catalog_ready(&b, &ep).await?;
        progress(BootstrapStep::Hooks).await?;
        let after = self
            .directory
            .update(id, |e| {
                if e.state != TenantState::Creating {
                    return Ok(false);
                }
                e.state = TenantState::Active;
                e.placement_hint = None;
                Ok(true)
            })
            .await?;
        progress(BootstrapStep::Done).await?;
        tracing::info!(tenant = %id, name = %b.name, %cluster, placement, "tenant bootstrapped");
        Ok(Bootstrapped {
            entry: after.body().clone(),
            cluster,
            placement,
        })
    }

    /// Raises the directory's id counter past every schema shaped like a
    /// tenant's on the DC's active clusters (module docs) whose id is in
    /// `ids` (`tenant.id_min..=tenant.id_max`): another deployment's
    /// schemas on shared servers, outside the range, don't move it. A
    /// cluster that can't be read in 5 s is skipped with a warning: the
    /// owner mark still keeps its schemas from being adopted.
    ///
    /// # Errors
    /// The directory's errors.
    async fn reserve_ids_past_tenant_schemas(&self, ids: IdRange) -> Result<()> {
        // The naming around the id: `t` and `_sprig` in production.
        let probe = TenantId(u64::MAX);
        let name = self.locator.schema(probe);
        let Some((prefix, suffix)) = name.split_once(&probe.0.to_string()) else {
            return Ok(());
        };
        let mut highest = 0;
        for c in self.locator.pools().placeable().await? {
            let found = tokio::time::timeout(Duration::from_secs(5), async {
                let pool = self.locator.pools().writer(&c).await?;
                tenant_schema_ids(&pool, prefix, suffix).await
            })
            .await;
            match found {
                Ok(Ok(found)) => {
                    highest = found
                        .into_iter()
                        .filter(|i| ids.contains(*i))
                        .fold(highest, u64::max);
                }
                Ok(Err(e)) => tracing::warn!(cluster = %c, error = %e,
                    "couldn't list tenant schemas before allocating a tenant id"),
                Err(_) => tracing::warn!(cluster = %c,
                    "listing tenant schemas before allocating a tenant id timed out"),
            }
        }
        if highest > 0 {
            self.directory.reserve_ids_above(highest).await?;
        }
        Ok(())
    }

    /// Bootstrap met an earlier tenant's catalog schema under this
    /// tenant's id: removes the catalog shard map (so cleanup never drops
    /// that schema), marks the tenant `failed` with an alert, and returns
    /// the error for the caller. The map goes first: a crash in between
    /// leaves a `creating` tenant, whose next run refuses again.
    async fn refuse_foreign_catalog(
        &self,
        b: &DirectoryEntry,
        cluster: &ClusterId,
        schema: &str,
        found: &str,
        guard: &[Cmp],
    ) -> SprigError {
        let why = format!(
            "the catalog schema {schema} of tenant {} already exists on cluster {cluster} and \
             isn't this tenant's (its mark is {found:?}): an earlier tenant with id {} left it. \
             Check and drop it, then delete this tenant and create it again (it gets a new id)",
            b.name, b.tenant_id
        );
        let unmap = async {
            let key = ShardMap::catalog_key(self.dc_store.tier(), b.tenant_id)?;
            if let Some(kv) = self.dc_store.get(&key, Consistency::Linearizable).await? {
                let mut when = vec![Cmp::ModRev(key.clone(), kv.mod_revision)];
                when.extend_from_slice(guard);
                let r = self
                    .dc_store
                    .txn(Txn {
                        when,
                        then: vec![Op::Delete(key)],
                        otherwise: Vec::new(),
                    })
                    .await?;
                if !r.succeeded {
                    return Err(SprigError::new(
                        SprigCode::NotLeader,
                        "this controller no longer leads the DC",
                    ));
                }
            }
            self.fail(b.tenant_id, &why).await
        };
        if let Err(e) = unmap.await {
            tracing::warn!(tenant = %b.tenant_id, error = %e,
                "couldn't mark a tenant failed after refusing a foreign catalog; the loop will retry");
        }
        tracing::error!(alert = "TenantCatalogNotOwned", tenant = %b.tenant_id, name = %b.name,
            %cluster, schema, mark = found, "tenant bootstrap refused an existing catalog schema");
        SprigError::new(SprigCode::TenantNotReady, why)
    }

    /// Step 1: the recorded placement, or a new one written once. With no
    /// MariaDB cluster in the DC the placement is
    /// [`ENGINE_ONLY_CLUSTER`].
    async fn place(
        &self,
        b: &DirectoryEntry,
        guard: &[Cmp],
    ) -> Result<(ClusterId, String, Vec<(ClusterId, u64)>)> {
        let key = ShardMap::catalog_key(self.dc_store.tier(), b.tenant_id)?;
        if let Some(c) = self.locator.cluster_of(b.tenant_id).await? {
            let p = self.recorded_placement(b.tenant_id, &c).await;
            return Ok((
                c,
                p.as_ref()
                    .map_or_else(|| "recorded".to_owned(), |p| p.placement.clone()),
                p.map(|p| p.considered).unwrap_or_default(),
            ));
        }
        if b.state == TenantState::Active {
            return Err(SprigError::internal(format!(
                "active tenant {} has no catalog shard map in {}",
                b.name, self.dc
            )));
        }
        let placeable = self.locator.pools().placeable().await?;
        // Counting every tenant's catalog map is a listing of all of them:
        // only worth it when there is a cluster to choose among (an
        // engine-only DC has none).
        let counts = if placeable.is_empty() {
            HashMap::new()
        } else {
            self.catalogs_per_cluster().await?
        };
        let considered: Vec<(ClusterId, u64)> = placeable
            .iter()
            .map(|c| (c.clone(), counts.get(c).copied().unwrap_or(0)))
            .collect();
        let (cluster, reason) = match &b.placement_hint {
            Some(h) if placeable.contains(h) => (h.clone(), "requested"),
            Some(h) => {
                return Err(placement_unavailable(format!(
                    "cluster {h} is not an active cluster of dc {}",
                    self.dc
                )));
            }
            None => match considered
                .iter()
                .enumerate()
                .min_by_key(|(i, (_, n))| (*n, *i))
                .map(|(_, (c, _))| c.clone())
            {
                Some(best) => (best, "fewest_tenants"),
                // No MariaDB cluster in the DC: the tenant lives on the
                // engine only; its shard map names no real cluster.
                None => (engine_only_cluster()?, "engine_only"),
            },
        };
        let map = ShardMap::catalog(b.tenant_id, cluster.clone(), b.epoch);
        let mut when = vec![Cmp::Missing(key.clone())];
        when.extend_from_slice(guard);
        let r = self
            .dc_store
            .txn(Txn {
                when,
                then: vec![Op::Put {
                    key,
                    value: Record::new(map).encode()?,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if !r.succeeded {
            // Another run placed it first, or this controller lost the lead.
            return match self.locator.cluster_of(b.tenant_id).await? {
                Some(c) => Ok((c, "recorded".to_owned(), Vec::new())),
                None => Err(SprigError::new(
                    SprigCode::NotLeader,
                    "this controller no longer leads the DC",
                )),
            };
        }
        tracing::info!(event = "decision", component = "controller", kind = "tenant.place",
            tenant = %b.tenant_id, name = %b.name, %cluster, reason, considered = ?considered,
            "catalog placed");
        Ok((cluster, reason.to_owned(), considered))
    }

    /// Step 0 on an engine cluster whose nodes place units per tenant: the
    /// tenant's unit descriptor, written once (guarded by `Missing` and the
    /// DC leadership), so a rerun after a crash finds the same nodes. The
    /// voters are three active nodes in distinct failure domains with the
    /// fewest units, among those whose gateway is ready; the home node
    /// leads it. Returns `None` when no node places units (every node holds
    /// every unit).
    ///
    /// # Errors
    /// 39120 when no ready node places units yet some do (or fewer than
    /// three failure domains are ready); 39504 off the leader; the store's.
    async fn place_unit(
        &self,
        b: &DirectoryEntry,
        guard: &[Cmp],
    ) -> Result<Option<sprig_catalog::units::UnitDescriptor>> {
        use sprig_catalog::units;
        let tenant = b.tenant_id.0;
        if let Some(d) = units::read(&*self.dc_store, tenant).await? {
            return Ok(Some(d));
        }
        let nodes: Vec<units::NodeRecord> = units::nodes(&*self.dc_store)
            .await?
            .into_iter()
            .filter(|n| n.placement && n.state == "active")
            .collect();
        if nodes.is_empty() {
            return Ok(None);
        }
        let ready = self.ready_raft_nodes().await?;
        let dir = self.unit_directory().await;
        let counts = match &dir {
            Some(dir) => dir.counts(),
            None => units::list(&*self.dc_store).await?.into_iter().fold(
                BTreeMap::<u64, (usize, usize)>::new(),
                |mut m, d| {
                    for v in &d.voters {
                        m.entry(*v).or_default().0 += 1;
                    }
                    m.entry(d.home).or_default().1 += 1;
                    m
                },
            ),
        };
        let loads: Vec<sprig_balancer::units::NodeLoad> = nodes
            .iter()
            .filter(|n| ready.contains(&n.id))
            .map(|n| {
                let (units, homes) = counts.get(&n.id).copied().unwrap_or_default();
                sprig_balancer::units::NodeLoad {
                    id: n.id,
                    failure_domain: n.failure_domain.clone(),
                    units,
                    homes,
                }
            })
            .collect();
        // Three copies; a cluster of fewer nodes gets one on each. Nodes
        // not ready now are waited for (the bootstrap retries), so a unit
        // never gets fewer copies than the cluster can give it.
        let copies = nodes.len().min(3);
        if copies < 3 {
            tracing::warn!(tenant = %b.tenant_id, nodes = nodes.len(),
                "the cluster has fewer than three nodes: the tenant's unit gets fewer copies");
        }
        let p = sprig_balancer::units::place(&loads, copies)?;
        let desc = units::UnitDescriptor {
            tenant,
            unit: tenant,
            voters: p.voters.clone(),
            learners: Vec::new(),
            home: p.home,
            generation: 0,
            moving: None,
            last_move: None,
        };
        let stored = units::place_once(&*self.dc_store, &desc, guard).await?;
        if let Some(dir) = &dir {
            // The next placement counts it, whether or not the watch has
            // delivered it yet.
            dir.put(stored.clone());
        }
        if stored == desc {
            tracing::info!(event = "decision", component = "controller", kind = "unit.place",
                tenant = %b.tenant_id, name = %b.name, voters = ?stored.voters, home = stored.home,
                considered = ?loads.iter().map(|l| (l.id, l.units)).collect::<Vec<_>>(),
                "tenant unit placed");
        }
        Ok(Some(stored))
    }

    /// The DC's unit descriptors as a watch keeps them (started on first
    /// use); `None` while its first listing hasn't arrived within 2 s (the
    /// caller lists the descriptors itself).
    async fn unit_directory(&self) -> Option<Arc<sprig_catalog::units::UnitDirectory>> {
        let dir = Arc::clone(self.units.get_or_init(|| {
            let dir = sprig_catalog::units::UnitDirectory::new();
            // Runs as long as the process: the controller serves placement
            // whenever it leads the DC.
            tokio::spawn(Arc::clone(&dir).follow(
                Arc::clone(&self.dc_store),
                sprig_common::CancellationToken::new(),
            ));
            dir
        }));
        let deadline = Instant::now() + Duration::from_secs(2);
        while !dir.is_ready() {
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Some(dir)
    }

    /// Raft ids of the DC's ready gateways.
    async fn ready_raft_nodes(&self) -> Result<Vec<u64>> {
        #[derive(serde::Serialize, serde::Deserialize)]
        struct Gw {
            state: String,
            #[serde(default)]
            raft_node: Option<u64>,
        }
        impl sprig_meta::Versioned for Gw {
            const V: u32 = 1;
        }
        let prefix = self.dc_store.tier().key("gateways/")?;
        let page = self
            .dc_store
            .list(
                &prefix,
                ListOpts {
                    limit: 10_000,
                    ..ListOpts::default()
                },
            )
            .await?;
        Ok(page
            .kvs
            .iter()
            .filter_map(|kv| Record::<Gw>::decode(&kv.value).ok())
            .filter(|g| g.body.state == "ready")
            .filter_map(|g| g.body.raft_node)
            .collect())
    }

    async fn recorded_placement(&self, id: TenantId, c: &ClusterId) -> Option<BootstrapProgress> {
        if let Ok(Some(p)) = read_progress_records(&*crate::catalog_records(), id).await {
            return Some(p);
        }
        if let Ok(Some(_)) = sprig_catalog::migrate::lazy_schema(id).await {
            return None;
        }
        let pool = self.locator.pools().writer(c).await.ok()?;
        read_progress(&pool, &Store::new(self.locator.schema(id)))
            .await
            .ok()
            .flatten()
    }

    /// Catalog shard maps per cluster in this DC.
    async fn catalogs_per_cluster(&self) -> Result<HashMap<ClusterId, u64>> {
        let prefix = self.dc_store.tier().key("shardmaps/")?;
        let mut out: HashMap<ClusterId, u64> = HashMap::new();
        let mut opts = ListOpts::default();
        loop {
            let page = self.dc_store.list(&prefix, opts.clone()).await?;
            for kv in &page.kvs {
                if !kv.key.as_str().ends_with("/0") {
                    continue;
                }
                if let Ok(m) = Record::<ShardMap>::decode(&kv.value)
                    && let Some(c) = m.body.catalog_cluster()
                {
                    *out.entry(c.clone()).or_default() += 1;
                }
            }
            if !page.more {
                return Ok(out);
            }
            opts.at = Some(page.revision);
            opts.after = page.kvs.last().map(|kv| kv.key.clone());
        }
    }

    /// Marks a bootstrap that ran past its deadline `failed`.
    ///
    /// # Errors
    /// The store's errors.
    pub async fn fail(&self, id: TenantId, why: &str) -> Result<()> {
        let after = self
            .directory
            .update(id, |e| {
                if e.state != TenantState::Creating {
                    return Ok(false);
                }
                e.state = TenantState::Failed;
                Ok(true)
            })
            .await?;
        if after.body().state == TenantState::Failed {
            tracing::error!(alert = "TenantBootstrapFailed", tenant = %id,
                name = %after.body().name, why, "tenant bootstrap failed");
        }
        Ok(())
    }

    /// Deletes `name`: a leaf tenant that is `active` or `failed` becomes
    /// `deleting`, then cleanup runs (here, and in the loop until it
    /// finishes).
    ///
    /// # Errors
    /// 39072 for an unknown tenant, or one that isn't `active` or
    /// `failed`; 39362 while it has children; the store's errors.
    pub async fn delete(&self, name: &str, guard: &[Cmp]) -> Result<TenantView> {
        let e = self.directory.require(name).await?;
        let id = e.body().tenant_id;
        if e.body().home_dc != self.dc {
            return Err(SprigError::new(
                SprigCode::TenantNotReady,
                format!(
                    "tenant {name} is homed in {}; delete it there",
                    e.body().home_dc
                ),
            ));
        }
        let marked = self.directory.mark_deleting(id).await?;
        let view = Self::view(&marked, None, Vec::new(), None);
        match self.cleanup(id, guard).await {
            Ok(Cleanup::Done) => {}
            Ok(Cleanup::WaitingForJobs(n)) => {
                tracing::info!(tenant = %id, jobs = n, "tenant cleanup waits for its mover jobs to end; the loop finishes it");
            }
            Ok(Cleanup::WaitingForDatabases(n)) => {
                tracing::info!(tenant = %id, databases = n, "tenant cleanup waits for its databases to be dropped; the loop finishes it");
            }
            Err(err) => {
                tracing::warn!(tenant = %id, error = %err, "tenant cleanup will be retried by the loop");
            }
        }
        Ok(view)
    }

    /// Cleans up a `deleting` tenant; see the module docs and
    /// [`cleanup`]'s steps. [`Cleanup::WaitingForJobs`] while the tenant's
    /// mover jobs are still ending (a worker finishes them within seconds
    /// once their retention is ended; the loop looks again after
    /// [`CLEANUP_JOBS_RECHECK`], not the 30 s of a blocked key).
    ///
    /// # Errors
    /// 39072 while the catalog lists live databases; 39504 when `guard`
    /// fails; the store's, catalog's and clusters' errors.
    #[allow(clippy::too_many_lines)] // the steps in order
    pub async fn cleanup(&self, id: TenantId, guard: &[Cmp]) -> Result<Cleanup> {
        let Some(e) = self.directory.get(id).await? else {
            return Ok(Cleanup::Done);
        };
        if e.body().state != TenantState::Deleting {
            return Ok(Cleanup::Done);
        }
        // 1. Mover jobs end first: their copies and retained sources are
        //    dropped by the jobs themselves.
        let jobs = sprig_mover::JobStore::new(Arc::clone(&self.dc_store), Arc::clone(&self.clock));
        let settled = cleanup::settle_jobs(&jobs, id).await?;
        if !settled.open.is_empty() {
            return Ok(Cleanup::WaitingForJobs(settled.open.len()));
        }
        let mark = owner_mark(e.body());
        let mut on_mariadb = false;
        // Steps 2 to 4 ran already when the unit is gone (a pass that got
        // past step 5 and then failed at step 6).
        if !self.unit_gone(id).await {
            // 2. The catalog: hooks, the live-database guard, its database ids.
            let catalog_cluster = self.locator.cluster_of(id).await?;
            // A tenant bootstrapped without its catalog schema that never made
            // it, nor backend accounts, has nothing on MariaDB.
            // Nor does one placed with no MariaDB cluster.
            let engine_only = catalog_cluster
                .as_ref()
                .is_some_and(|c| c.as_str() == ENGINE_ONLY_CLUSTER);
            on_mariadb = !engine_only
                && sprig_catalog::migrate::lazy_schema(id)
                    .await?
                    .is_none_or(|l| l.mariadb);
            let mut catalog: Option<CatalogEndpoint> = None;
            let mut db_ids = std::collections::BTreeSet::new();
            if let Some(c) = catalog_cluster.as_ref().filter(|_| on_mariadb) {
                let ep = CatalogEndpoint {
                    pool: self.locator.pools().writer(c).await?,
                    store: Store::new(self.locator.schema(id)),
                };
                self.hooks.dropping(e.body(), Some(&ep)).await?;
                match catalog_owner(&ep.pool, ep.store.schema()).await? {
                    // Another tenant's mark: never this tenant's to drop.
                    Some(found) if !found.is_empty() && found != mark => {
                        tracing::warn!(tenant = %id, schema = ep.store.schema(), mark = found,
                            "the catalog schema carries another tenant's mark; left in place");
                    }
                    // Ours, unmarked (made before marks existed), or gone.
                    _ => {
                        let live = self.drop_databases(id).await?;
                        if live > 0 {
                            return Ok(Cleanup::WaitingForDatabases(live));
                        }
                        db_ids = cleanup::catalog_db_ids(id, &ep.pool, ep.store.schema()).await?;
                        catalog = Some(ep);
                    }
                }
            } else {
                self.hooks.dropping(e.body(), None).await?;
                // The databases are engine records: they go through the DDL
                // path here too, before step 4 deletes the records.
                let live = self.drop_databases(id).await?;
                if live > 0 {
                    return Ok(Cleanup::WaitingForDatabases(live));
                }
            }
            // 3. Every cluster of the DC, by exact names. Only under the real
            //    naming: a test's catalog naming says nothing about who owns
            //    `t<id>_` names on a shared server.
            if on_mariadb && self.locator.schema(id) == SchemaName::catalog(id).to_string() {
                let finished: Vec<JobId> = settled.finished.iter().map(|(r, _)| r.job_id).collect();
                for c in self.locator.pools().sweepable().await? {
                    let pool = self.locator.pools().writer(&c).await?;
                    let mut conn = crate::catalogs::acquire(&pool, "tenant cleanup").await?;
                    let known = sprig_cluster::purge::Known {
                        owner_mark: Some(mark.clone()),
                        drop_schemas: true,
                        db_ids: db_ids.clone(),
                        keep_catalog: catalog_cluster.as_ref() == Some(&c),
                        jobs: finished.clone(),
                    };
                    let p = sprig_cluster::purge::purge(&mut conn, id, &known).await?;
                    drop(conn);
                    if let Some(found) = &p.foreign {
                        tracing::warn!(alert = "TenantCleanupForeignCatalog", tenant = %id, cluster = %c, mark = found,
                            "another tenant with this id has a catalog here; its names were left alone");
                        continue;
                    }
                    for (schema, why) in &p.left {
                        tracing::warn!(tenant = %id, cluster = %c, schema, why, "a schema of the deleted tenant was left in place");
                    }
                    if !p.is_empty() {
                        tracing::info!(event = "tenant.cleanup", tenant = %id, cluster = %c,
                            schemas = ?p.drop_schemas,
                            accounts = ?p.drop_accounts.iter().map(|a| a.user.as_str()).collect::<Vec<_>>(),
                            names = p.delete_names.len(), jobs = p.jobs.len(),
                            "deleted tenant's objects removed");
                    }
                }
            }
            // 4. The catalog itself.
            //    Its engine records go too, also when the tenant never had a
            //    catalog cluster; only a catalog schema carrying another
            //    tenant's mark (left in place above) keeps them.
            if let Some(ep) = &catalog {
                drop_catalog(&ep.pool, &ep.store).await?;
            }
            if catalog.is_some() || catalog_cluster.is_none() || !on_mariadb {
                cleanup::delete_catalog_records(id).await?;
            }
        }
        // 5. Finished job records, then the tenant's keys in the DC tier
        //    (the catalog's shard map among them).
        for (rec, rev) in &settled.finished {
            if !jobs.remove_finished(rec, *rev, guard).await? {
                return Err(SprigError::new(
                    SprigCode::NotLeader,
                    "a job record changed, or this controller no longer leads the DC",
                ));
            }
        }
        let n = cleanup::purge_meta(&*self.dc_store, id, guard).await?;
        tracing::info!(event = "tenant.cleanup", tenant = %id, keys = n,
            jobs = settled.finished.len(), "deleted tenant's records removed");
        // 6. The entry and its name.
        //    Read again: dropping the databases above allocated catalog
        //    versions in this very entry, so `e` is stale by now (removing
        //    it failed with 39071, and the next pass found the unit gone).
        match self.directory.get(id).await? {
            Some(cur) if cur.body().state == TenantState::Deleting => {
                self.directory.remove(&cur).await?;
            }
            _ => return Ok(Cleanup::Done),
        }
        // 7. A gateway that hadn't seen the deletion
        //    yet may have made one of the tenant's backend accounts again
        //    after step 3 (a session's statement, a new login). Look again
        //    a little later, by exact names, accounts only.
        if on_mariadb && self.locator.schema(id) == SchemaName::catalog(id).to_string() {
            let pools = Arc::clone(self.locator.pools());
            tokio::spawn(async move {
                for wait in LATE_ACCOUNT_SWEEPS {
                    tokio::time::sleep(wait).await;
                    late_account_sweep(&*pools, id, &mark).await;
                }
            });
        }
        Ok(Cleanup::Done)
    }

    /// Whether an earlier pass of `id`'s cleanup already got past step 5
    /// on a DC whose nodes place units per tenant: the unit descriptor,
    /// deleted there after the records, is gone, so there is no catalog
    /// left to drop or delete (every call to it would answer 39072, "isn't
    /// placed on any node"). A tenant whose creation stopped before its
    /// unit was placed has no records either.
    async fn unit_gone(&self, id: TenantId) -> bool {
        matches!(
            sprig_catalog::units::read(self.dc_store.as_ref(), id.0).await,
            Ok(None)
        ) && sprig_catalog::units::nodes(self.dc_store.as_ref())
            .await
            .is_ok_and(|ns| ns.iter().any(|n| n.placement))
    }

    fn view(
        e: &StoredEntry,
        parent: Option<String>,
        ancestry: Vec<String>,
        cluster: Option<ClusterId>,
    ) -> TenantView {
        let b = e.body();
        TenantView {
            tenant_id: b.tenant_id,
            name: b.name.clone(),
            state: b.state.as_str().to_owned(),
            home_dc: b.home_dc.clone(),
            parent_tenant_id: b.parent_tenant_id,
            parent,
            path: b.path.clone(),
            depth: b.depth,
            child_count: b.child_count,
            catalog_version: b.catalog_version,
            auth_version: b.auth_version,
            settings_version: b.settings_version,
            cluster,
            suspended: b.suspended,
            suspended_reason: b.suspended_reason.clone(),
            ancestry,
            created_at: b.created_at.clone(),
            mod_revision: e.mod_revision,
        }
    }

    async fn show_id(&self, id: TenantId) -> Result<TenantView> {
        let e =
            self.directory.get(id).await?.ok_or_else(|| {
                SprigError::new(SprigCode::TenantNotReady, format!("no tenant {id}"))
            })?;
        let ancestry: Vec<String> = self
            .directory
            .ancestry(e.body())
            .await?
            .into_iter()
            .map(|(r, _)| r.name)
            .collect();
        let cluster = if e.body().home_dc == self.dc {
            self.locator.cluster_of(id).await?
        } else {
            None
        };
        Ok(Self::view(&e, ancestry.last().cloned(), ancestry, cluster))
    }
}

#[async_trait::async_trait]
impl<B: SettingsBackend> TenantAdmin for TenantService<B>
where
    B::Tx: SettingsTx,
{
    async fn create(
        &self,
        req: CreateTenantRequest,
        guard: Vec<Cmp>,
    ) -> Result<CreateTenantResponse> {
        TenantService::create(self, &req, &guard).await
    }

    async fn list(&self) -> Result<ListTenantsResponse> {
        let entries = self.directory.list().await?;
        let names: BTreeMap<u64, String> = entries
            .iter()
            .map(|e| (e.body().tenant_id.0, e.body().name.clone()))
            .collect();
        Ok(ListTenantsResponse {
            tenants: entries
                .iter()
                .map(|e| {
                    let parent = names.get(&e.body().parent_tenant_id).cloned();
                    Self::view(e, parent, Vec::new(), None)
                })
                .collect(),
        })
    }

    async fn show(&self, name: &str) -> Result<TenantView> {
        let e = self.directory.require(name).await?;
        self.show_id(e.body().tenant_id).await
    }

    async fn delete(&self, name: &str, guard: Vec<Cmp>) -> Result<TenantView> {
        TenantService::delete(self, name, &guard).await
    }
}

/// When a deleted tenant's backend accounts are looked for again after
/// its cleanup.
const LATE_ACCOUNT_SWEEPS: [Duration; 2] = [Duration::from_secs(10), Duration::from_secs(60)];

/// Drops deleted tenant `id`'s backend accounts and name rows that a
/// gateway made again after its cleanup, on every cluster of the DC, by
/// exact names (`sprig_cluster::purge`; no schema is touched). A cluster
/// whose `t<id>_sprig` carries another tenant's mark is left alone.
async fn late_account_sweep(pools: &dyn crate::catalogs::ClusterPools, id: TenantId, mark: &str) {
    let clusters = match pools.sweepable().await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(tenant = %id, error = %e, "late account sweep: clusters not listed");
            return;
        }
    };
    for c in clusters {
        let r = async {
            let pool = pools.writer(&c).await?;
            let mut conn = crate::catalogs::acquire(&pool, "late account sweep").await?;
            let known = sprig_cluster::purge::Known {
                owner_mark: Some(mark.to_owned()),
                ..sprig_cluster::purge::Known::default()
            };
            sprig_cluster::purge::purge(&mut conn, id, &known).await
        }
        .await;
        match r {
            Ok(p) if !p.drop_accounts.is_empty() => {
                tracing::warn!(alert = "TenantAccountMadeAgain", tenant = %id, cluster = %c,
                    accounts = ?p.drop_accounts.iter().map(|a| a.user.as_str()).collect::<Vec<_>>(),
                    "a deleted tenant's backend account was made again after its cleanup; dropped");
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(tenant = %id, cluster = %c, error = %e, "late account sweep failed");
            }
        }
    }
}

/// The guard every leader write carries: its leader key's create revision.
/// (It lived in the cluster monitor until P3 slice 5d.)
///
/// # Errors
/// 39504 when `cx` doesn't lead.
pub fn leader_guard(cx: &LoopCx) -> Result<Vec<Cmp>> {
    let l = cx.leader()?;
    Ok(vec![Cmp::CreateRev(l.key().clone(), l.token)])
}

/// The `tenant_bootstrap` loop: finishes or fails `creating` tenants and
/// cleans up `deleting` ones homed in this DC.
pub struct TenantLifecycle<B: SettingsBackend>
where
    B::Tx: SettingsTx,
{
    service: Arc<TenantService<B>>,
    first_seen: Mutex<HashMap<TenantId, Instant>>,
}

impl<B: SettingsBackend> std::fmt::Debug for TenantLifecycle<B>
where
    B::Tx: SettingsTx,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantLifecycle")
            .field("dc", self.service.dc())
            .finish_non_exhaustive()
    }
}

impl<B: SettingsBackend> TenantLifecycle<B>
where
    B::Tx: SettingsTx,
{
    /// The loop over `service`.
    #[must_use]
    pub fn new(service: Arc<TenantService<B>>) -> Self {
        Self {
            service,
            first_seen: Mutex::new(HashMap::new()),
        }
    }

    fn wants(&self, e: &DirectoryEntry) -> bool {
        e.home_dc == *self.service.dc()
            && matches!(e.state, TenantState::Creating | TenantState::Deleting)
    }

    fn first_seen(&self) -> std::sync::MutexGuard<'_, HashMap<TenantId, Instant>> {
        self.first_seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait::async_trait]
impl<B: SettingsBackend> Reconciler for TenantLifecycle<B>
where
    B::Tx: SettingsTx,
{
    type Key = TenantId;

    fn name(&self) -> &'static str {
        "tenant_bootstrap"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn watches(&self) -> Vec<WatchSpec> {
        vec![WatchSpec::global("tenants/")]
    }

    fn workers(&self) -> usize {
        4
    }

    fn keys_for(&self, ev: &MetaEvent) -> Vec<TenantId> {
        let Some(kv) = &ev.kv else {
            return Vec::new();
        };
        match StoredEntry::decode(kv) {
            Ok(e) if self.wants(e.body()) => vec![e.body().tenant_id],
            _ => Vec::new(),
        }
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<TenantId>> {
        Ok(self
            .service
            .directory()
            .list()
            .await?
            .iter()
            .map(StoredEntry::body)
            .filter(|e| self.wants(e))
            .map(|e| e.tenant_id)
            .collect())
    }

    async fn reconcile(&self, cx: &LoopCx, key: &TenantId) -> Result<Outcome> {
        let Some(e) = self.service.directory().get(*key).await? else {
            self.first_seen().remove(key);
            return Ok(Outcome::Done);
        };
        if !self.wants(e.body()) {
            self.first_seen().remove(key);
            return Ok(Outcome::Done);
        }
        let guard = leader_guard(cx)?;
        match e.body().state {
            TenantState::Creating => {
                let since = *self.first_seen().entry(*key).or_insert_with(Instant::now);
                if since.elapsed() > self.service.bootstrap_timeout() {
                    self.service
                        .fail(*key, "past catalog.bootstrap_timeout_minutes")
                        .await?;
                    self.first_seen().remove(key);
                    return Ok(Outcome::Done);
                }
                match self.service.bootstrap(*key, &guard).await {
                    Ok(_) => {
                        self.first_seen().remove(key);
                        Ok(Outcome::Done)
                    }
                    Err(err) if err.code() == Some(SprigCode::PlacementUnavailable) => {
                        tracing::warn!(tenant = %key, error = %err, "tenant bootstrap waits for a cluster");
                        Ok(Outcome::Blocked {
                            reason: "no cluster can take the catalog",
                        })
                    }
                    Err(err) => Err(err),
                }
            }
            TenantState::Deleting => match self.service.cleanup(*key, &guard).await {
                Ok(Cleanup::Done) => Ok(Outcome::Done),
                Ok(Cleanup::WaitingForJobs(n)) => {
                    tracing::info!(tenant = %key, jobs = n, "tenant cleanup waits for its mover jobs to end");
                    Ok(Outcome::RequeueAfter(CLEANUP_JOBS_RECHECK))
                }
                Ok(Cleanup::WaitingForDatabases(_)) => {
                    Ok(Outcome::RequeueAfter(CLEANUP_DATABASES_RECHECK))
                }
                Err(err) if err.code() == Some(SprigCode::TenantNotReady) => {
                    tracing::warn!(tenant = %key, error = %err, "tenant cleanup waits");
                    Ok(Outcome::Blocked {
                        reason: "the deleted tenant still has databases",
                    })
                }
                Err(err) => Err(err),
            },
            _ => Ok(Outcome::Done),
        }
    }
}

mod cleanup;

#[cfg(test)]
mod tests;
