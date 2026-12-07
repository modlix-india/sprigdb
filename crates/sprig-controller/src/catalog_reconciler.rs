//! The catalog reconciler.
//!
//! Every `catalog.reconcile_interval_seconds` the home DC leader resolves
//! each tenant's stuck DDL jobs, purges old tombstones and counts clamped
//! setting values, recording each action as a decision. Every tenant is the engine's
//! ([`EngineOnlyExecutor`]); the comparisons of databases and objects with
//! a MariaDB cluster's schemas (missing, orphan, dropped and outside
//! schemas and objects) went with the MariaDB backend (SE1978):
//!
//! | Finding (`finding` label) | Action |
//! |---|---|
//! | DDL job older than `catalog.stuck_state_minutes` (`stuck_job`) | Finish if the physical state matches, else roll back; drops roll forward ([`DdlEngine::resolve`]) |
//! | DDL job of a gateway process that has ended, at least a minute old (`stuck_job`) | The same, at once ([`CatalogReconciler::with_owners`]) |
//! | Tombstones past `catalog.tombstone_retention_hours` (`tombstones_purged`) | Purge |
//! | Setting values clamped or ignored (`clamped_values`) | Count in `sprig_settings_clamped_values` |
//!
//! Rules that keep repairs from fighting live DDL:
//! - a job younger than the stuck age is left alone, unless its owner is a
//!   gateway process whose `gateway-processes/<token>` key has gone and
//!   the job is at least a minute old
//!   ([`OWNER_MIN_AGE`](sprig_catalog::ddl::OWNER_MIN_AGE)); a job
//!   the executor reports busy is left alone whatever its age
//!   ([`DdlExecutor::busy`]);
//! - while a tenant has a young gateway job, its jobs (only) are looked
//!   at again every [`JOB_RECHECK`] between full passes, so a crashed
//!   gateway's job goes about a minute after the crash, not at the next
//!   full pass (`catalog.reconcile_interval_seconds`, 300) or after the
//!   stuck age (15 minutes);
//!
//! **Purging by age.** Tables have no `changed_at`, so the loop keeps
//! marks: on every pass it notes the
//! committed catalog version with the time its version row was last
//! written (`set_at`, never earlier than that version's commit). It purges
//! up to the newest mark older than the retention. A new leader starts
//! with one mark from the version row itself, so a tenant idle for longer
//! than the retention is purged on the first pass, and a busy one a
//! retention after the leader started: late, never early.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use sprig_catalog::cache::{Loaded, TenantCatalog};
use sprig_catalog::ddl::{
    DdlBackend, DdlEngine, DdlExecutor, DdlIntent, DdlTx, IntentOp, LOWER_CASE_TABLE_NAMES,
    OwnerCheck, RECONCILE_INTERVAL_SECONDS, Resolution, STUCK_STATE_MINUTES,
    TOMBSTONE_RETENTION_HOURS, is_gateway_owner, shard_schemas,
};
use sprig_catalog::store::{DbState, ObjectKind, PurgeReport, Snapshot};
use sprig_common::Result;
use sprig_common::ids::{ClusterId, DbId, DcId, TenantId};
use sprig_common::names::SchemaName;
use sprig_common::time::Clock;
use sprig_settings::{LiveSettings, MemSettings, Registry, SettingCtx, TenantScope, Value};

use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler};
use crate::tree::{Directory, StoredEntry, TenantState};

/// Between full passes, how often the jobs of a tenant with a young
/// gateway-owned DDL job are looked at again.
pub const JOB_RECHECK: Duration = Duration::from_secs(30);

/// Where the reconciler reaches a tenant's cluster.
#[async_trait::async_trait]
pub trait ExecutorSource: Send + Sync + 'static {
    /// An executor on `tenant`'s cluster (the catalog's).
    ///
    /// # Errors
    /// 39072 if the tenant has no catalog here; the cluster's errors.
    async fn executor(&self, tenant: TenantId) -> Result<Arc<dyn DdlExecutor>>;

    /// An executor that also reaches every shard of a multi-shard DDL job
    /// each on its recorded cluster. The default is
    /// [`executor`](Self::executor) (every shard on the catalog's cluster).
    ///
    /// # Errors
    /// As [`executor`](Self::executor); a shard's cluster unreachable.
    async fn shard_executor(
        &self,
        tenant: TenantId,
        _shards: &[(SchemaName, Option<ClusterId>)],
    ) -> Result<Arc<dyn DdlExecutor>> {
        self.executor(tenant).await
    }
}

/// The executor of a tenant placed with no MariaDB cluster
/// (`engine-only`): every database and table of it is the engine's, which
/// applies a DDL statement's physical change only once its catalog change
/// is published. So a stuck job's physical side never happened: a
/// creation or alteration is rolled back, a drop rolls forward, and a
/// rename (whose sides can't be told apart) is left. Nothing is ever
/// busy, no MariaDB schema or object exists, and running a statement
/// (a drop's, a deleted tenant's `DROP DATABASE`) does nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct EngineOnlyExecutor;

#[async_trait::async_trait]
impl DdlExecutor for EngineOnlyExecutor {
    async fn execute(&self, _stmt: &sprig_catalog::ddl::PhysicalDdl) -> Result<()> {
        Ok(())
    }

    async fn schema(&self, _schema: &SchemaName) -> Result<Option<sprig_catalog::ddl::SchemaInfo>> {
        Ok(None)
    }

    async fn show_create(
        &self,
        _schema: &SchemaName,
        _kind: ObjectKind,
        _name: &str,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    async fn objects(
        &self,
        _schema: &SchemaName,
    ) -> Result<Vec<sprig_catalog::ddl::PhysicalObject>> {
        Ok(Vec::new())
    }

    async fn tenant_schemas(&self, _tenant: TenantId) -> Result<Vec<SchemaName>> {
        Ok(Vec::new())
    }

    async fn busy(&self, _schema: &SchemaName) -> Result<bool> {
        Ok(false)
    }
}

/// One executor for every tenant (tests, single-cluster tools).
#[derive(Clone)]
pub struct FixedExecutor(pub Arc<dyn DdlExecutor>);

impl std::fmt::Debug for FixedExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixedExecutor").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl ExecutorSource for FixedExecutor {
    async fn executor(&self, _tenant: TenantId) -> Result<Arc<dyn DdlExecutor>> {
        Ok(Arc::clone(&self.0))
    }
}

/// What the reconciler found, the metric label `finding`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Finding {
    /// A DDL job past the stuck age.
    StuckJob,
    /// Tombstones purged.
    TombstonesPurged,
    /// The tenant's count of clamped or ignored setting values changed.
    ClampedValues,
    /// A database of a tenant being deleted, dropped so the deletion can
    /// finish.
    DeletedTenantDatabase,
}

impl Finding {
    /// The metric label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Finding::StuckJob => "stuck_job",
            Finding::TombstonesPurged => "tombstones_purged",
            Finding::ClampedValues => "clamped_values",
            Finding::DeletedTenantDatabase => "deleted_tenant_database",
        }
    }
}

/// One finding and what was done about it (the decision log takes these
/// once it exists).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileDecision {
    /// The tenant.
    pub tenant: TenantId,
    /// What was found.
    pub finding: Finding,
    /// What it was about: a job, a schema, a database or object name.
    pub subject: String,
    /// What was done: `finished`, `rolled_back`, `rolled_forward`,
    /// `left`, `dropped`, `purged`, `counted`.
    pub action: &'static str,
    /// Details for people.
    pub detail: String,
}

/// Where decisions go.
#[async_trait::async_trait]
pub trait DecisionLog: Send + Sync + 'static {
    /// Records `d`.
    async fn record(&self, d: &ReconcileDecision);
}

/// Logs decisions as `decision` events until the decision log exists.
#[derive(Debug, Clone, Copy, Default)]
pub struct LogDecisions;

#[async_trait::async_trait]
impl DecisionLog for LogDecisions {
    async fn record(&self, d: &ReconcileDecision) {
        let level_warn = d.action == "left";
        if level_warn {
            tracing::warn!(event = "decision", tenant = %d.tenant, finding = d.finding.label(),
                subject = %d.subject, action = d.action, detail = %d.detail, "catalog reconciler");
        } else {
            tracing::info!(event = "decision", tenant = %d.tenant, finding = d.finding.label(),
                subject = %d.subject, action = d.action, detail = %d.detail, "catalog reconciler");
        }
    }
}

/// The loop's timing and limits, resolved per pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileConfig {
    /// `catalog.reconcile_interval_seconds`.
    pub interval: Duration,
    /// `catalog.stuck_state_minutes`.
    pub stuck: Duration,
    /// `catalog.tombstone_retention_hours`.
    pub tombstone_retention: Duration,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(RECONCILE_INTERVAL_SECONDS.default),
            stuck: Duration::from_secs(STUCK_STATE_MINUTES.default * 60),
            tombstone_retention: Duration::from_secs(TOMBSTONE_RETENTION_HOURS.default * 3600),
        }
    }
}

impl ReconcileConfig {
    /// The keys' values for this DC.
    #[must_use]
    pub fn resolve(live: &LiveSettings, dc: &DcId) -> Self {
        let ctx = SettingCtx::process(dc);
        Self {
            interval: Duration::from_secs(live.get(&RECONCILE_INTERVAL_SECONDS, &ctx)),
            stuck: Duration::from_secs(live.get(&STUCK_STATE_MINUTES, &ctx).saturating_mul(60)),
            tombstone_retention: Duration::from_secs(
                live.get(&TOMBSTONE_RETENTION_HOURS, &ctx)
                    .saturating_mul(3600),
            ),
        }
    }
}

/// What one pass over a tenant did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PassReport {
    /// Stuck jobs and how each was resolved.
    pub resolved: Vec<(String, Resolution)>,
    /// Jobs left alone: too young, or their schema busy.
    pub jobs_waiting: usize,
    /// Of those, jobs younger than the stuck age whose owner is a gateway
    /// process: looked at again after [`JOB_RECHECK`].
    pub gateway_jobs_waiting: usize,
    /// What a purge removed, if one ran.
    pub purged: Option<(u64, PurgeReport)>,
    /// Clamped or ignored setting values, by scope label.
    pub clamped: BTreeMap<&'static str, usize>,
    /// Steps that failed (the pass carried on).
    pub errors: Vec<String>,
    /// Databases of a tenant being deleted, dropped.
    pub deleted_databases: Vec<String>,
}

#[derive(Debug, Default)]
struct TenantMemory {
    /// (when the version row was written, the version): purge marks.
    marks: Vec<(SystemTime, u64)>,
    purged_to: u64,
    last_pass: Option<std::time::Instant>,
    clamped: BTreeMap<&'static str, usize>,
    /// A young gateway job was waiting at the last look.
    jobs_recheck: bool,
}

/// The `catalog_reconciler` loop.
pub struct CatalogReconciler<B: DdlBackend>
where
    B::Tx: DdlTx,
{
    engine: DdlEngine<B>,
    directory: Directory,
    executors: Arc<dyn ExecutorSource>,
    decisions: Arc<dyn DecisionLog>,
    dc: DcId,
    live: Option<LiveSettings>,
    fixed: Option<ReconcileConfig>,
    clock: Arc<dyn Clock>,
    memory: Mutex<HashMap<TenantId, TenantMemory>>,
    /// Whose jobs are abandoned; `None`: only the stuck age.
    owners: Option<Arc<dyn OwnerCheck>>,
}

impl<B: DdlBackend> std::fmt::Debug for CatalogReconciler<B>
where
    B::Tx: DdlTx,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogReconciler")
            .field("dc", &self.dc)
            .finish_non_exhaustive()
    }
}

fn scope_label(s: TenantScope) -> &'static str {
    match s {
        TenantScope::Tenant => "tenant",
        TenantScope::Database(_) => "database",
        TenantScope::Object(_) => "object",
        TenantScope::Ancestor(_) => "ancestor",
    }
}

fn short(text: &str) -> String {
    let t: String = text.chars().take(120).collect();
    if t.len() < text.len() {
        format!("{t}...")
    } else {
        t
    }
}

impl<B: DdlBackend> CatalogReconciler<B>
where
    B::Tx: DdlTx,
{
    /// The loop for tenants homed in `dc`. `live` gives the `catalog.*`
    /// keys and the etcd scopes the clamped count resolves against.
    pub fn new(
        engine: DdlEngine<B>,
        directory: Directory,
        executors: Arc<dyn ExecutorSource>,
        decisions: Arc<dyn DecisionLog>,
        dc: DcId,
        live: Option<LiveSettings>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            engine,
            directory,
            executors,
            decisions,
            dc,
            live,
            fixed: None,
            clock,
            memory: Mutex::new(HashMap::new()),
            owners: None,
        }
    }

    /// Resolves a job whose owner `owners` finds gone at once, without
    /// waiting for the stuck age: a gateway that crashed or
    /// restarted mid-DDL (its `gateway-processes/<token>` key gone, the
    /// job at least [`OWNER_MIN_AGE`](sprig_catalog::ddl::OWNER_MIN_AGE)
    /// old). Before, such a job held its
    /// table for `catalog.stuck_state_minutes` unless another DDL on the
    /// same target came and resolved it.
    #[must_use]
    pub fn with_owners(mut self, owners: Arc<dyn OwnerCheck>) -> Self {
        self.owners = Some(owners);
        self
    }

    /// The same loop with fixed timing (tests).
    #[must_use]
    pub fn with_config(mut self, cfg: ReconcileConfig) -> Self {
        self.fixed = Some(cfg);
        self
    }

    fn config(&self) -> ReconcileConfig {
        match (&self.fixed, &self.live) {
            (Some(c), _) => *c,
            (None, Some(l)) => ReconcileConfig::resolve(l, &self.dc),
            (None, None) => ReconcileConfig::default(),
        }
    }

    fn memory(&self) -> MutexGuard<'_, HashMap<TenantId, TenantMemory>> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn decide(
        &self,
        tenant: TenantId,
        finding: Finding,
        subject: String,
        action: &'static str,
        detail: String,
    ) {
        metrics::counter!("sprig_catalog_reconcile_findings_total", "finding" => finding.label())
            .increment(1);
        self.decisions
            .record(&ReconcileDecision {
                tenant,
                finding,
                subject,
                action,
                detail,
            })
            .await;
    }

    /// One full pass over `tenant` (the loop runs it every interval).
    ///
    /// # Errors
    /// Only when the catalog or the cluster can't be read at all; a step
    /// that fails is reported in [`PassReport::errors`] and the pass
    /// carries on.
    #[allow(clippy::too_many_lines)] // the module docs' table, in order
    pub async fn pass(&self, tenant: TenantId) -> Result<PassReport> {
        let cfg = self.config();
        let now = self.clock.wall();
        let backend = self.engine.versioner().backend();
        let exec = self.executors.executor(tenant).await?;
        let mut report = PassReport::default();
        let mut snap = backend.full_snapshot(tenant).await?;

        // 1. Stuck jobs.
        let mut resolved_any = false;
        for intent in DdlIntent::all(&snap.settings) {
            let age = now.duration_since(intent.started()).unwrap_or_default();
            // A multi-shard job reaches every shard's cluster.
            let (exec, schemas) = match &intent.shards {
                Some(set) => {
                    let routes = set.routes();
                    match self.executors.shard_executor(tenant, &routes).await {
                        Ok(e) => (e, routes.into_iter().map(|(s, _)| s).collect()),
                        Err(e) => {
                            report.errors.push(format!("job {}: {e}", intent.job));
                            continue;
                        }
                    }
                }
                None => (Arc::clone(&exec), intent_schemas(tenant, &intent, &snap)),
            };
            let mut busy = false;
            for s in &schemas {
                busy |= exec.busy(s).await.unwrap_or(true);
            }
            let young = age < cfg.stuck;
            // A gateway process that ended left the job.
            let abandoned = young && !busy && self.owner_gone(&intent, age).await;
            if busy || (young && !abandoned) {
                report.jobs_waiting += 1;
                if young && intent.owner.as_deref().is_some_and(is_gateway_owner) {
                    report.gateway_jobs_waiting += 1;
                }
                continue;
            }
            let subject = format!("job {}", intent.job);
            match self.engine.resolve(tenant, &intent, &snap, &*exec).await {
                Ok(r) => {
                    resolved_any = true;
                    let detail = match &r {
                        Resolution::Left { reason } => format!("{reason}: {}", short(&intent.ddl)),
                        _ if abandoned => format!(
                            "{} after {} s; its gateway process has ended",
                            short(&intent.ddl),
                            age.as_secs()
                        ),
                        _ => format!("{} after {} s", short(&intent.ddl), age.as_secs()),
                    };
                    self.decide(
                        tenant,
                        Finding::StuckJob,
                        subject.clone(),
                        r.label(),
                        detail,
                    )
                    .await;
                    report.resolved.push((intent.job.to_string(), r));
                }
                Err(e) => report.errors.push(format!("{subject}: {e}")),
            }
        }
        if resolved_any {
            snap = backend.full_snapshot(tenant).await?;
        }
        let lctn = self.lower_case_table_names(tenant, &snap);

        // A tenant being deleted: nobody can log in to drop its databases
        // any more, and cleanup waits for them, so they go here, through
        // the DDL path, once no job holds them; the rest of the pass
        // doesn't apply.
        if self
            .directory
            .get(tenant)
            .await?
            .is_some_and(|e| e.body().state == TenantState::Deleting)
        {
            // Only a live job holds a database here: an object
            // left `creating` or naming a job that no longer exists (an
            // inherited instance whose creation a crash or the deletion
            // cut short) would otherwise hold its database, and the
            // tenant's deletion, for ever.
            let held = intent_databases(&snap);
            for db in snap
                .databases
                .iter()
                .filter(|d| d.state != DbState::Dropped && !held.contains(&d.db_id))
            {
                let sql = format!(
                    "DROP DATABASE IF EXISTS {}",
                    sprig_common::names::quote(&db.name)
                );
                let req = sprig_catalog::ddl::DdlRequest {
                    tenant,
                    statement: sprig_catalog::ddl::DdlStatement::DropDatabase {
                        name: db.name.clone(),
                        if_exists: true,
                    },
                    sql: &sql,
                    logical_sql: &sql,
                    current_db: None,
                    user: None,
                    lower_case_table_names: lctn,
                    wait: None,
                };
                match self.engine.execute(&req, &*exec).await {
                    Ok(_) => {
                        self.decide(
                            tenant,
                            Finding::DeletedTenantDatabase,
                            db.name.clone(),
                            "dropped",
                            format!("database {} of a tenant being deleted", db.name),
                        )
                        .await;
                        report.deleted_databases.push(db.name.clone());
                    }
                    Err(e) => report.errors.push(format!("database {}: {e}", db.name)),
                }
            }
            return Ok(report);
        }

        // 2. Purge tombstones past the retention.
        match backend.version_mark(tenant).await {
            Ok((v, at)) => {
                let up_to = {
                    let mut mem = self.memory();
                    let m = mem.entry(tenant).or_default();
                    match m.marks.last_mut() {
                        // The same version seen written earlier: keep the
                        // earlier time (still no earlier than its commit).
                        Some((t, last)) if *last == v => *t = (*t).min(at),
                        _ => m.marks.push((at, v)),
                    }
                    let cutoff = now
                        .checked_sub(cfg.tombstone_retention)
                        .unwrap_or(SystemTime::UNIX_EPOCH);
                    let up_to = m
                        .marks
                        .iter()
                        .filter(|(t, _)| *t <= cutoff)
                        .map(|(_, v)| *v)
                        .max();
                    // Keep the newest old mark and every younger one.
                    if let Some(u) = up_to {
                        m.marks.retain(|(_, v)| *v >= u);
                    }
                    up_to.filter(|u| *u > m.purged_to)
                };
                if let Some(u) = up_to {
                    match backend.purge(tenant, u).await {
                        Ok(r) => {
                            self.memory().entry(tenant).or_default().purged_to = u;
                            let n = r.databases + r.objects + r.settings + r.schema_versions;
                            if n > 0 {
                                self.decide(tenant, Finding::TombstonesPurged, format!("up to version {u}"), "purged",
                                    format!("{} database(s), {} object(s), {} setting row(s), {} schema version(s)",
                                        r.databases, r.objects, r.settings, r.schema_versions)).await;
                            }
                            report.purged = Some((u, r));
                        }
                        Err(e) => report.errors.push(format!("purge: {e}")),
                    }
                }
            }
            Err(e) => report.errors.push(format!("version mark: {e}")),
        }

        // 3. Clamped and ignored setting values.
        match self.clamped(tenant, snap) {
            Ok(counts) => {
                let changed = {
                    let mut mem = self.memory();
                    let m = mem.entry(tenant).or_default();
                    let changed = m.clamped != counts;
                    m.clamped.clone_from(&counts);
                    changed
                };
                self.publish_clamped();
                if changed {
                    let total: usize = counts.values().sum();
                    self.decide(
                        tenant,
                        Finding::ClampedValues,
                        "settings".to_owned(),
                        "counted",
                        format!("{total} value(s) clamped or ignored: {counts:?}"),
                    )
                    .await;
                }
                report.clamped = counts;
            }
            Err(e) => report.errors.push(format!("clamped values: {e}")),
        }

        {
            let mut mem = self.memory();
            let m = mem.entry(tenant).or_default();
            m.last_pass = Some(self.clock.now());
            m.jobs_recheck = report.gateway_jobs_waiting > 0;
        }
        for e in &report.errors {
            tracing::warn!(%tenant, error = %e, "catalog reconciler step failed");
        }
        Ok(report)
    }

    /// Whether `intent`'s owner has certainly gone.
    async fn owner_gone(&self, intent: &DdlIntent, age: Duration) -> bool {
        match (&self.owners, intent.owner.as_deref()) {
            (Some(o), Some(owner)) => o.gone(owner, age).await,
            _ => false,
        }
    }

    /// Between full passes: `tenant`'s DDL jobs only, each
    /// resolved once its gateway process has ended (or the stuck age has
    /// passed) and none of its schemas is busy. A multi-shard job waits
    /// for the full pass.
    ///
    /// # Errors
    /// The catalog or the cluster unreadable.
    pub async fn recheck_jobs(&self, tenant: TenantId) -> Result<PassReport> {
        let cfg = self.config();
        let now = self.clock.wall();
        let mut report = PassReport::default();
        let snap = self
            .engine
            .versioner()
            .backend()
            .full_snapshot(tenant)
            .await?;
        let intents = DdlIntent::all(&snap.settings);
        if !intents.is_empty() {
            let exec = self.executors.executor(tenant).await?;
            for intent in intents {
                let age = now.duration_since(intent.started()).unwrap_or_default();
                let gateway_young =
                    age < cfg.stuck && intent.owner.as_deref().is_some_and(is_gateway_owner);
                let mut busy = intent.shards.is_some();
                if !busy {
                    for s in intent_schemas(tenant, &intent, &snap) {
                        busy |= exec.busy(&s).await.unwrap_or(true);
                    }
                }
                if busy || (age < cfg.stuck && !self.owner_gone(&intent, age).await) {
                    report.jobs_waiting += 1;
                    if gateway_young {
                        report.gateway_jobs_waiting += 1;
                    }
                    continue;
                }
                let subject = format!("job {}", intent.job);
                match self.engine.resolve(tenant, &intent, &snap, &*exec).await {
                    Ok(r) => {
                        let detail = match &r {
                            Resolution::Left { reason } => {
                                format!("{reason}: {}", short(&intent.ddl))
                            }
                            _ if gateway_young => format!(
                                "{} after {} s; its gateway process has ended",
                                short(&intent.ddl),
                                age.as_secs()
                            ),
                            _ => format!("{} after {} s", short(&intent.ddl), age.as_secs()),
                        };
                        self.decide(tenant, Finding::StuckJob, subject, r.label(), detail)
                            .await;
                        report.resolved.push((intent.job.to_string(), r));
                    }
                    Err(e) => report.errors.push(format!("{subject}: {e}")),
                }
            }
        }
        self.memory().entry(tenant).or_default().jobs_recheck = report.gateway_jobs_waiting > 0;
        Ok(report)
    }

    fn registry(&self) -> Result<&'static Registry> {
        match &self.live {
            Some(l) => Ok(l.registry()),
            None => Registry::global(),
        }
    }

    fn lower_case_table_names(&self, tenant: TenantId, snap: &Snapshot) -> bool {
        let Ok(reg) = self.registry() else {
            return false;
        };
        let cat = TenantCatalog::build(reg, tenant, Loaded::core(snap.clone()));
        let empty = MemSettings::new(reg);
        let held = self.live.as_ref().map(LiveSettings::snapshot);
        let etcd = held.as_deref().unwrap_or(&empty);
        cat.settings
            .resolve(etcd, LOWER_CASE_TABLE_NAMES.key, &cat.setting_ctx(&self.dc))
            .is_ok_and(|r| r.value == Value::Int(1))
    }

    fn clamped(&self, tenant: TenantId, snap: Snapshot) -> Result<BTreeMap<&'static str, usize>> {
        let reg = self.registry()?;
        let cat = TenantCatalog::build(reg, tenant, Loaded::core(snap));
        let empty = MemSettings::new(reg);
        let held = self.live.as_ref().map(LiveSettings::snapshot);
        let etcd = held.as_deref().unwrap_or(&empty);
        let mut counts = BTreeMap::new();
        for c in cat.clamped(etcd, &self.dc) {
            *counts.entry(scope_label(c.scope)).or_insert(0) += 1;
        }
        Ok(counts)
    }

    /// Sets `sprig_settings_clamped_values{scope}` to the sum over the
    /// tenants this leader reconciled.
    fn publish_clamped(&self) {
        let mut sums: BTreeMap<&'static str, usize> = ["tenant", "database", "object"]
            .into_iter()
            .map(|s| (s, 0))
            .collect();
        for m in self.memory().values() {
            for (k, v) in &m.clamped {
                *sums.entry(k).or_insert(0) += v;
            }
        }
        for (scope, n) in sums {
            #[allow(clippy::cast_precision_loss)] // counts far below 2^52
            metrics::gauge!("sprig_settings_clamped_values", "scope" => scope).set(n as f64);
        }
    }
}

/// Databases with a job in flight: their own, or one of their objects'.
/// The databases a DDL job of `snap` works in.
fn intent_databases(snap: &Snapshot) -> BTreeSet<DbId> {
    let mut held = BTreeSet::new();
    for i in DdlIntent::all(&snap.settings) {
        if let Some(db) = i.database() {
            held.insert(db);
        }
        if let IntentOp::Rename { moves } = &i.op {
            held.extend(moves.iter().map(|m| m.db));
        }
    }
    held
}

/// The schemas a job works in.
fn intent_schemas(tenant: TenantId, intent: &DdlIntent, snap: &Snapshot) -> Vec<SchemaName> {
    let mut dbs: BTreeSet<DbId> = BTreeSet::new();
    if let Some(db) = intent.database() {
        dbs.insert(db);
    }
    for id in intent.objects() {
        if let Some(o) = snap.objects.iter().find(|o| o.object_id == id) {
            dbs.insert(o.db_id);
        }
    }
    if let IntentOp::Rename { moves } = &intent.op {
        dbs.extend(moves.iter().map(|m| m.db));
    }
    snap.databases
        .iter()
        .filter(|d| dbs.contains(&d.db_id))
        .flat_map(|d| shard_schemas(tenant, d))
        .collect()
}

/// Whether the loop reconciles a tenant in `state`.
const fn reconcilable(state: TenantState) -> bool {
    // A tenant being deleted too: a stuck job or a database left behind
    // would otherwise keep it `deleting` for ever.
    matches!(state, TenantState::Active | TenantState::Deleting)
}

#[async_trait::async_trait]
impl<B: DdlBackend> Reconciler for CatalogReconciler<B>
where
    B::Tx: DdlTx,
{
    type Key = TenantId;

    fn name(&self) -> &'static str {
        "catalog_reconciler"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn keys_for(&self, _ev: &MetaEvent) -> Vec<TenantId> {
        // Periodic only: every resync lists the tenants, and each pass
        // asks to come back after the interval.
        Vec::new()
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<TenantId>> {
        let entries = self.directory.list().await?;
        Ok(entries
            .iter()
            .map(StoredEntry::body)
            .filter(|e| e.home_dc == self.dc && reconcilable(e.state))
            .map(|e| e.tenant_id)
            .collect())
    }

    async fn reconcile(&self, _cx: &LoopCx, key: &TenantId) -> Result<Outcome> {
        let cfg = self.config();
        let Some(entry) = self.directory.get(*key).await? else {
            self.memory().remove(key);
            self.publish_clamped();
            return Ok(Outcome::Done);
        };
        let e = entry.body();
        if e.home_dc != self.dc || !reconcilable(e.state) {
            return Ok(Outcome::Done);
        }
        let since = self
            .memory()
            .get(key)
            .and_then(|m| m.last_pass)
            .map(|t| self.clock.now().saturating_duration_since(t));
        if let Some(s) = since
            && s < cfg.interval
        {
            let left = cfg.interval.saturating_sub(s);
            let recheck = self.memory().get(key).is_some_and(|m| m.jobs_recheck);
            if !recheck || self.owners.is_none() {
                return Ok(Outcome::RequeueAfter(left));
            }
            // A young gateway job was waiting; its process may
            // have ended since.
            let report = self.recheck_jobs(*key).await?;
            for e in &report.errors {
                tracing::warn!(tenant = %key, error = %e, "catalog reconciler job recheck failed; retried");
            }
            return Ok(Outcome::RequeueAfter(if report.gateway_jobs_waiting > 0 {
                left.min(JOB_RECHECK)
            } else {
                left
            }));
        }
        let report = self.pass(*key).await?;
        for e in &report.errors {
            tracing::warn!(tenant = %key, error = %e, "catalog reconciler step failed; retried next pass");
        }
        Ok(Outcome::RequeueAfter(
            if report.gateway_jobs_waiting > 0 && self.owners.is_some() {
                cfg.interval.min(JOB_RECHECK)
            } else {
                cfg.interval
            },
        ))
    }
}

/// The loop over a reconciler shared with tenant cleanup.
#[async_trait::async_trait]
impl<B: DdlBackend> Reconciler for Arc<CatalogReconciler<B>>
where
    B::Tx: DdlTx,
{
    type Key = TenantId;

    fn name(&self) -> &'static str {
        <CatalogReconciler<B> as Reconciler>::name(self)
    }

    fn tier(&self) -> LoopTier {
        <CatalogReconciler<B> as Reconciler>::tier(self)
    }

    fn watches(&self) -> Vec<crate::runtime::WatchSpec> {
        <CatalogReconciler<B> as Reconciler>::watches(self)
    }

    fn keys_for(&self, ev: &MetaEvent) -> Vec<TenantId> {
        <CatalogReconciler<B> as Reconciler>::keys_for(self, ev)
    }

    async fn all_keys(&self, cx: &LoopCx) -> Result<Vec<TenantId>> {
        <CatalogReconciler<B> as Reconciler>::all_keys(self, cx).await
    }

    async fn reconcile(&self, cx: &LoopCx, key: &TenantId) -> Result<Outcome> {
        <CatalogReconciler<B> as Reconciler>::reconcile(self, cx, key).await
    }

    fn workers(&self) -> usize {
        <CatalogReconciler<B> as Reconciler>::workers(self)
    }
}

/// Tenant cleanup drops a deleted tenant's databases with the same pass:
/// for a `deleting` tenant [`CatalogReconciler::pass`] resolves stuck jobs
/// and drops every listed database, nothing else.
#[async_trait::async_trait]
impl<B: DdlBackend> crate::tenants::DeletedDatabases for CatalogReconciler<B>
where
    B::Tx: DdlTx,
{
    async fn drop_databases(&self, tenant: TenantId) -> Result<Vec<String>> {
        Ok(self.pass(tenant).await?.errors)
    }
}

#[cfg(test)]
mod tests;
