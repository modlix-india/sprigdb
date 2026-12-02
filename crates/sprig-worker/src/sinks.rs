//! Sink tasks on the job runtime: `sink_task`,
//! one job per task of a sink, long-running, submitted by the controller's
//! `sinks` loop from the DC's sink index. The job body is
//! [`sprig_sinks::job::run_sink_task`]; this module gives it the engine's
//! catalog records, the global tier (platform connections), the master key
//! file (sink credentials) and the platform secret directory. Tenants have
//! no MariaDB catalog or shards (SE445).

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use mysql_async::Pool;
use serde_json::{Value, json};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_controller::dispatch::JobClass;
use sprig_meta::MetaStore;
use sprig_sinks::job::{SinkEnv, run_sink_task_of};
use sprig_sinks::meta::JOB_KIND;
use sprig_sinks::model::{SinkId, TaskNo};
use sprig_sinks::runtime::{Cancel, TaskEnd};
use sprig_sinks::secrets::SinkKeyring;

use crate::runtime::{JobCtx, JobHandler};

/// What sink tasks share.
#[derive(Clone)]
pub struct SinksEnv {
    dc: Arc<dyn MetaStore>,
    global: Arc<dyn MetaStore>,
    keyring: Option<Arc<dyn SinkKeyring>>,
    /// `SPRIG_SINK_SECRET_DIR`, which overrides `sink.platform_secret_dir`.
    secret_dir: Option<PathBuf>,
    worker: String,
    /// The worker's live settings (global `sink.*`).
    settings: crate::settings::WorkerSettings,
    /// The DC's gateways (queue sources, the script `db` handle).
    peer: Option<Arc<dyn sprig_sinks::peer::SinkPeer>>,
    /// Tenant catalogs for sink owners' checks.
    rls: Option<Arc<RlsCatalogs>>,
}

/// Tenant catalogs with the identity and authorization modules (users,
/// grants, row-level security), cached two seconds per tenant: what a change
/// sink's owner may see, checked before each batch.
pub(crate) struct RlsCatalogs {
    source: sprig_catalog::cache::RecordsSource,
    cache: std::sync::Mutex<
        std::collections::HashMap<
            TenantId,
            (std::time::Instant, Arc<sprig_catalog::TenantCatalog>),
        >,
    >,
}

/// The engine node's catalog records (the auth modules' rows), set once
/// when the worker starts ([`set_catalog_records`]).
static CATALOG_RECORDS: std::sync::OnceLock<Arc<dyn sprig_catalog::RecordStore>> =
    std::sync::OnceLock::new();

/// Sets where this worker reads catalog records: the engine node's peer
/// service, found in `dc`'s gateway registrations (or named by
/// `SPRIGDB_CATALOG_NODE`), over `tls`.
pub(crate) fn set_catalog_records(
    dc: Arc<dyn MetaStore>,
    tls: Option<sprig_catalog::records::remote::PeerPems>,
) {
    let _ = CATALOG_RECORDS.set(Arc::new(
        sprig_catalog::records::remote::RemoteRecords::new(Some(dc), tls),
    ));
}

pub(crate) fn catalog_records() -> Arc<dyn sprig_catalog::RecordStore> {
    Arc::clone(CATALOG_RECORDS.get_or_init(|| {
        Arc::new(sprig_catalog::records::remote::RemoteRecords::new(
            None, None,
        ))
    }))
}

impl RlsCatalogs {
    pub(crate) fn new() -> Option<Self> {
        // Policies from MongoDB filters get this build's SQL when loaded.
        sprig_auth::authz::rls::set_mongo_compiler(sprig_doc::policy::stored_sql);
        let ext: Vec<Arc<dyn sprig_catalog::CatalogExtension>> = vec![
            Arc::new(sprig_auth::AuthExtension),
            Arc::new(sprig_auth::authz::AuthzExtension),
            Arc::new(sprig_auth::authz::rls::RlsExtension),
        ];
        // The catalog is engine records only: no MariaDB catalog (SE911).
        sprig_catalog::cache::RecordsSource::new(catalog_records(), ext)
            .ok()
            .map(|source| Self {
                source,
                cache: std::sync::Mutex::new(std::collections::HashMap::new()),
            })
    }

    async fn catalog(&self, tenant: TenantId) -> Result<Arc<sprig_catalog::TenantCatalog>> {
        use sprig_catalog::cache::CatalogSource;
        if let Some((at, c)) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&tenant)
            && at.elapsed() < std::time::Duration::from_secs(2)
        {
            return Ok(Arc::clone(c));
        }
        let loaded = self
            .source
            .load(tenant, None, sprig_catalog::cache::Node::Writer)
            .await?;
        let reg = sprig_settings::Registry::global()?;
        let c = Arc::new(sprig_catalog::TenantCatalog::build(reg, tenant, loaded));
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(tenant, (std::time::Instant::now(), Arc::clone(&c)));
        Ok(c)
    }

    /// Whether policies on any of `objects` bind user `owner`.
    pub(crate) async fn binds(
        &self,
        tenant: TenantId,
        owner: u32,
        objects: &[u64],
    ) -> Result<bool> {
        use sprig_auth::authz::{AuthzState, CompiledPrivileges};
        let cat = self.catalog(tenant).await?;
        let Some(state) = sprig_auth::authz::rls::RlsState::of(&cat) else {
            return Ok(false);
        };
        if !objects.iter().any(|o| {
            state
                .security(sprig_common::ids::ObjectId(*o))
                .is_some_and(|s| s.enabled)
        }) {
            return Ok(false);
        }
        let Some(authz) = AuthzState::of(&cat) else {
            return Ok(false);
        };
        let u = sprig_common::ids::UserId(owner);
        let c = CompiledPrivileges::compile(authz, u, &authz.granted_roles(u));
        let r = sprig_auth::authz::rls::compile(&cat, &c, u);
        Ok(objects
            .iter()
            .any(|o| r.tables.contains_key(&sprig_common::ids::ObjectId(*o))))
    }

    /// Why (error 39229) sink owner `owner` can no longer
    /// read `sources`, from the tenant's catalog (at most 2 s old).
    pub(crate) async fn owner_lost(
        &self,
        tenant: TenantId,
        owner: u32,
        sources: &[sprig_sinks::job::OwnerRead],
        settings: Option<(sprig_settings::Snapshot, sprig_common::ids::DcId)>,
    ) -> Result<Option<String>> {
        use sprig_auth::authz::owner::{ReadSource, lost_read};
        let cat = self.catalog(tenant).await?;
        let lctn = settings.is_some_and(|(snap, dc)| {
            cat.settings
                .resolve(
                    &snap,
                    sprig_catalog::ddl::LOWER_CASE_TABLE_NAMES.key,
                    &cat.settings.ctx(&dc),
                )
                .ok()
                .and_then(|r| r.value.as_f64())
                == Some(1.0)
        });
        let reads: Vec<ReadSource> = sources
            .iter()
            .map(|s| match s {
                sprig_sinks::job::OwnerRead::Named { db, name } => ReadSource::Named {
                    db: *db,
                    name: name.clone(),
                },
                sprig_sinks::job::OwnerRead::Object(id) => ReadSource::Object(*id),
                sprig_sinks::job::OwnerRead::InDatabase { db, name } => ReadSource::InDatabase {
                    db: db.clone(),
                    name: name.clone(),
                },
                sprig_sinks::job::OwnerRead::FanIn => ReadSource::FanIn,
            })
            .collect();
        Ok(lost_read(
            &cat,
            sprig_common::ids::UserId(owner),
            &reads,
            lctn,
        ))
    }
}

impl std::fmt::Debug for SinksEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinksEnv")
            .field("worker", &self.worker)
            .finish_non_exhaustive()
    }
}

impl SinksEnv {
    /// The DC and global tiers, the worker's live settings, and the key
    /// file (`[gateway] workload_key_file`, the master secrets that workload
    /// credentials and sink secrets derive their keys from). `SPRIG_SINK_SECRET_DIR` overrides
    /// `sink.platform_secret_dir`.
    #[must_use]
    pub fn new(
        dc: Arc<dyn MetaStore>,
        settings: crate::settings::WorkerSettings,
        global: Arc<dyn MetaStore>,
        key_file: Option<&std::path::Path>,
        worker: &str,
    ) -> Self {
        let keyring = key_file.and_then(
            |p| match sprig_workload::keyring::MasterKeyring::from_file(p) {
                Ok(k) => Some(Arc::new(k) as Arc<dyn SinkKeyring>),
                Err(e) => {
                    tracing::warn!(error = %e, "sink credential keys not loaded");
                    None
                }
            },
        );
        Self {
            dc,
            global,
            keyring,
            secret_dir: std::env::var_os("SPRIG_SINK_SECRET_DIR").map(PathBuf::from),
            worker: worker.to_owned(),
            settings,
            peer: None,
            rls: RlsCatalogs::new().map(Arc::new),
        }
    }

    /// Statements as sinks' owners go through `gateways`.
    #[must_use]
    pub fn with_peer(mut self, gateways: Arc<dyn sprig_sinks::peer::SinkPeer>) -> Self {
        self.peer = Some(gateways);
        self
    }
}

/// 39070 for a tenant's MariaDB catalog or shard: there is none.
fn no_mariadb(tenant: TenantId) -> SprigError {
    SprigError::new(
        SprigCode::CatalogUnavailable,
        format!("catalog unavailable: tenant {tenant}'s catalog is engine records only"),
    )
}

#[async_trait]
impl SinkEnv for SinksEnv {
    // No tenant has a MariaDB catalog or shards (SE445): the answer an
    // engine tenant's never-connecting pool gave, at once (SE924).
    async fn catalog(&self, tenant: TenantId) -> Result<(Pool, String)> {
        Err(no_mariadb(tenant))
    }

    fn records(&self) -> Arc<dyn sprig_catalog::RecordStore> {
        catalog_records()
    }

    fn peer(&self) -> Option<Arc<dyn sprig_sinks::peer::SinkPeer>> {
        self.peer.clone()
    }

    async fn shard_pool(&self, tenant: TenantId) -> Result<Pool> {
        Err(no_mariadb(tenant))
    }

    fn dc(&self) -> Arc<dyn MetaStore> {
        Arc::clone(&self.dc)
    }

    fn global(&self) -> Option<Arc<dyn MetaStore>> {
        Some(Arc::clone(&self.global))
    }

    fn keyring(&self) -> Option<Arc<dyn SinkKeyring>> {
        self.keyring.clone()
    }

    async fn residency_of(
        &self,
        tenant: TenantId,
    ) -> Result<Box<dyn sprig_sinks::policy::Residency>> {
        residency_of(&*self.global, tenant).await
    }

    fn secret_dir(&self) -> PathBuf {
        self.secret_dir.clone().unwrap_or_else(|| {
            PathBuf::from(
                self.settings
                    .get(&sprig_sinks::settings::PLATFORM_SECRET_DIR)
                    .as_ref(),
            )
        })
    }

    fn worker_id(&self) -> String {
        self.worker.clone()
    }

    async fn row_policies_bind(
        &self,
        tenant: TenantId,
        owner: u32,
        objects: &[u64],
    ) -> Result<bool> {
        match &self.rls {
            Some(r) => r.binds(tenant, owner, objects).await,
            // Without the catalogs the owner can't be checked, so a
            // change sink doesn't run (fail closed, not open).
            None => Err(sprig_common::SprigError::new(
                sprig_common::SprigCode::RlsUnsupported,
                "ER_SPRIG_RLS_UNSUPPORTED: the worker can't load row-level security catalogs to \
                 check the sink's owner",
            )),
        }
    }

    fn settings(&self) -> Option<(sprig_settings::Snapshot, sprig_common::ids::DcId)> {
        Some((self.settings.snapshot(), self.settings.dc().clone()))
    }

    async fn owner_lost(
        &self,
        tenant: TenantId,
        owner: u32,
        sources: &[sprig_sinks::job::OwnerRead],
    ) -> Result<Option<String>> {
        match &self.rls {
            Some(r) => r.owner_lost(tenant, owner, sources, self.settings()).await,
            None => Ok(None),
        }
    }
}

/// `sink_task` (see the module docs).
#[derive(Debug, Clone)]
pub struct SinkTask(pub SinksEnv);

#[async_trait]
impl JobHandler for SinkTask {
    fn kind(&self) -> &'static str {
        JOB_KIND
    }

    fn class(&self) -> JobClass {
        JobClass::Consumer
    }

    async fn run(&self, cx: &JobCtx) -> std::result::Result<Value, String> {
        let tenant = TenantId(cx.spec["tenant"].as_u64().ok_or("spec.tenant is missing")?);
        let sink = SinkId(cx.spec["sink"].as_u64().ok_or("spec.sink is missing")?);
        let task = TaskNo(
            u32::try_from(cx.spec["task"].as_u64().ok_or("spec.task is missing")?)
                .map_err(|_| "spec.task is out of range")?,
        );
        // A fan-in task's group count (the index's `tasks`
        // when it was submitted); 1 for jobs from before grouping.
        let of = cx.spec["of"]
            .as_u64()
            .map_or(1, |n| u32::try_from(n).unwrap_or(u32::MAX));
        let env: Arc<dyn SinkEnv> = Arc::new(self.0.clone());
        let cancel = Cancel::new();
        let c2 = cancel.clone();
        let token = cx.cancel.clone();
        let watch = tokio::spawn(async move {
            token.cancelled().await;
            c2.cancel();
        });
        let r = run_sink_task_of(env, tenant, sink, task, of, cancel).await;
        watch.abort();
        match r {
            Ok(TaskEnd::Stopped) => Ok(json!({"end": "stopped", "sink": sink.0, "task": task.0})),
            Ok(e) => Ok(json!({"end": format!("{e:?}"), "sink": sink.0, "task": task.0})),
            Err(e) => Err(e.to_string()),
        }
    }
}

// The residency of sink destinations moved to `sprig-sinks`,
// where gateways use it at `CREATE CONNECTION` too.
pub use sprig_sinks::residency::{PolicyResidency, residency_of};
