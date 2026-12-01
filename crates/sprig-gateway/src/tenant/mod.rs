//! Tenants in the gateway: catalog logins, the catalog cache, name
//! virtualization, DDL through the catalog and settings in SQL.
//!
//! [`TenantServices`] is the process-wide half, built once in
//! [`crate::run`] when `[gateway] login_mode` is `catalog`:
//!
//! - the [`TenantCache`] of catalog snapshots, loading from the engine's
//!   catalog records through a [`RecordsSource`] with the
//!   [`AuthExtension`] registered, invalidated by
//!   the global tier's directory watch, and telling [`Settings`] about
//!   every load (so resolved-setting watches follow tenant, database and
//!   object rows);
//! - the catalog's [`DdlEngine`] and
//!   [`TenantSettingsWriter`], both versioned through the
//!   tenant's directory entry;
//! - the [`locator::GatewayLocator`]: shard maps to clusters, and
//!   `sprig_ctl` pools for catalog work and database DDL;
//! - what the statement plan needs per statement: the
//!   `information_schema` column registry, the gateway's sessions, and
//!   the backend version for executable-comment neutralization.
//!
//! [`session::TenantSession`] is the per-session half, held by the
//! executor's session (see [`crate::exec`]).

pub mod aliases;
pub mod authz;
pub mod autoindex;
pub mod backends;
pub mod catalog_records;
pub mod ddl;
pub mod ddl_owners;
pub mod locator;
pub mod names;
pub mod password;
pub mod pins_sql;
// Recommendations in SQL.
pub mod rec_sql;
// Row-level security.
pub mod rls;
// Row-level security for streamed rows.
pub mod rls_streams;
pub mod session;
pub mod settings_sql;
// Sinks whose owner lost access (39229).
pub mod sink_owners;
pub mod stored_names;
#[cfg(test)]
pub(crate) mod testcache;

use std::sync::Arc;

use sprig_auth::AuthExtension;
use sprig_auth::revoke::AuthChanges;
use sprig_catalog::ddl::DdlEngine;
use sprig_catalog::records::{RecBackend, RecordStore};
use sprig_catalog::{
    AllowAll, AuthCatalog, CacheConfig, CatalogExtension, DirectoryAllocator, DirectoryWatch,
    LogDecisions, MariaBackend, MariaCatalog, RecordsSource, TenantCache, TenantSettingsWriter,
    Versioner,
};
use sprig_cluster::registry::ClusterRegistry;
use sprig_common::Result;
use sprig_common::ids::{DcId, TenantId};
use sprig_common::time::Clock;
use sprig_meta::MetaStore;
use sprig_settings::{LiveSettings, Registration, Registry, Settings};
use sprig_sql::names::ColumnRegistry;

use crate::backend::Backends;
use crate::session::SessionTable;

use self::locator::GatewayLocator;

/// The MariaDB version executable comments are judged against: any
/// version-gated `/*M!...*/` or `/*!...*/` comment the persona skips is
/// neutralized as if the backend would run it. Over-neutralizing is
/// harmless (MariaDB would skip such a comment anyway); under-neutralizing
/// would let MariaDB run text the gateway never checked, so the gateway
/// assumes the newest possible server rather than the probed one.
pub const BACKEND_VERSION: u32 = 999_999;

/// 39301: a tenant-scoped setting is needed and the tenant's catalog can't
/// be loaded here. A cache miss is never read as "the tenant set nothing"
/// (SE760): without the catalog a tenant-scoped key would resolve from
/// this gateway's own scopes, over the tenant's value.
#[must_use]
pub fn settings_unavailable(e: &dyn std::fmt::Display) -> sprig_common::SprigError {
    sprig_common::SprigError::new(
        sprig_common::SprigCode::AuthUnavailable,
        format!("the tenant's settings are unavailable on this gateway; retry ({e})"),
    )
}

/// [`TenantServices::settings_catalog`] over `cache`.
///
/// # Errors
/// 39301 when `tenant` isn't cached and can't be loaded.
pub async fn settings_catalog_in(
    cache: &TenantCache,
    tenant: TenantId,
) -> Result<Arc<sprig_catalog::TenantCatalog>> {
    if let Some(cat) = cache.cached(tenant) {
        return Ok(cat);
    }
    cache
        .get(tenant, sprig_catalog::Freshness::Latest)
        .await
        .map_err(|e| settings_unavailable(&e))
}

/// The process-wide half of tenant sessions (see the module docs).
pub struct TenantServices {
    /// Catalog snapshots.
    pub cache: TenantCache,
    /// Six-scope resolution with watches.
    pub settings: Settings,
    /// This gateway's DC.
    pub dc: DcId,
    /// Versioned catalog changes (settings, DDL, the other modules).
    pub catalog: MariaCatalog,
    /// Versioned auth changes (users, passwords, privileges, row
    /// security): engine catalog records of this node.
    pub auth: AuthCatalog,
    /// This node's catalog records (unversioned auth writes).
    pub records: Arc<dyn RecordStore>,
    /// The catalog records' writers: a transaction runs on this node when
    /// it leads the tenant's unit, else on the unit's leader (what the auth
    /// versioner writes through). Use it for any write a replica that
    /// doesn't lead the tenant may take.
    pub writers: Arc<dyn RecordStore>,
    /// The DDL write path.
    pub ddl: DdlEngine<MariaBackend>,
    /// Setting writes at tenant, database and object scope.
    pub writer: TenantSettingsWriter<MariaBackend>,
    /// Catalogs, clusters and `sprig_ctl` pools.
    pub locator: Arc<GatewayLocator>,
    /// The gateway's sessions (`SHOW PROCESSLIST`).
    pub sessions: Arc<SessionTable>,
    /// `information_schema` column lists.
    pub columns: ColumnRegistry,
    /// The global tier: the tenant directory.
    pub global: Arc<dyn MetaStore>,
    /// Wall-clock time.
    pub clock: Arc<dyn Clock>,
    /// The auth change feed (revocation), over the cache's load
    /// feed; the privilege cache can follow it too.
    pub auth_changes: Arc<AuthChanges>,
    /// Per-user backend accounts and their reconcile state.
    pub authz: authz::AuthzServices,
    /// The queue engine, set when the AMQP front end starts
    /// (`sprig.mq_*` calls in SQL use it).
    pub mq: std::sync::OnceLock<Arc<sprig_queues::QueueEngine>>,
    /// The gateways of other DCs (the peer service), set when the
    /// gateway starts: `FOR EACH TENANT` changes reaching members homed
    /// there.
    pub peers: std::sync::OnceLock<Arc<crate::peer::Peers>>,
    _follow: Registration,
}

impl std::fmt::Debug for TenantServices {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantServices")
            .field("dc", &self.dc)
            .field("cache", &self.cache)
            .finish_non_exhaustive()
    }
}

/// The tenant settings writer's guards: `auth.authorizer` names an engine
/// every live gateway knows, and `txn.commit_resolve_timeout_ms` stays
/// below `txn.resolver_min_age_seconds`.
fn settings_guard(live: &LiveSettings, dc: &DcId) -> Arc<dyn sprig_settings::ValueGuard> {
    Arc::new(sprig_settings::AllGuards(vec![
        Arc::new(sprig_auth::authz::engine_guard::EngineGuard::new(
            Arc::clone(&live.stores().global),
            Arc::clone(&live.stores().dc),
        )),
        Arc::new(sprig_txn::settings::ResolveWindowGuard::new(
            live.clone(),
            dc.clone(),
        )),
    ]))
}

impl TenantServices {
    /// `tenant`'s catalog for a read of its tenant-scoped settings: the
    /// snapshot cached here, else one loaded at the directory's latest
    /// versions (SE760).
    ///
    /// # Errors
    /// 39301 when it isn't cached and can't be loaded.
    pub async fn settings_catalog(
        &self,
        tenant: TenantId,
    ) -> Result<Arc<sprig_catalog::TenantCatalog>> {
        settings_catalog_in(&self.cache, tenant).await
    }

    /// Builds the services over `live`'s stores (the global tier for the
    /// directory, this DC's tier for shard maps and cluster records),
    /// asking `backends` for writers.
    ///
    /// # Errors
    /// `Internal` if the catalog modules' migrations are malformed (a
    /// bug); the stores' key errors.
    #[allow(clippy::too_many_lines)] // one wiring step after another
    pub fn start(
        live: &LiveSettings,
        backends: Arc<Backends>,
        sessions: Arc<SessionTable>,
        clock: Arc<dyn Clock>,
    ) -> Result<Arc<Self>> {
        let registry: &'static Registry = live.registry();
        // Tenants' `backup.*` settings for the node's backup service.
        crate::backup::set_settings(live);
        // `reads.*` and `sprig.read_from` for reads from copies.
        crate::reader::set_settings(live);
        // `apply_index.*` for the node's apply-time index builds.
        crate::engine::applyidx::set_settings(live);
        // `memory.*` for the node's memory governor.
        crate::engine::memgov::follow(live);
        let stores = live.stores();
        let dc = stores.dc_id().clone();
        let global = Arc::clone(&stores.global);
        // Tenants homed in other DCs, the DC registry for
        // client hints, and traffic reports to the home DCs.
        let routing = crate::dc::DcRouting::new(dc.clone());
        let locator = Arc::new(
            GatewayLocator::new(
                Arc::clone(&stores.dc),
                ClusterRegistry::new(Arc::clone(&global), Arc::clone(&stores.dc))?,
                backends,
            )
            .with_homes(Arc::clone(&global), Arc::clone(&routing)),
        );
        crate::dc::install_registry(crate::dc::DcRegistry::start(&global)?);
        drop(crate::dc::DcRouting::spawn_reporter(
            &routing,
            Arc::clone(&stores.dc),
            Some(live.clone()),
        ));
        // Policies from MongoDB filters get this build's SQL when loaded.
        sprig_auth::authz::rls::set_mongo_compiler(sprig_doc::policy::stored_sql);
        let extensions: Vec<Arc<dyn CatalogExtension>> = vec![
            Arc::new(AuthExtension),
            Arc::new(sprig_auth::authz::AuthzExtension),
            // Row-level security policies.
            Arc::new(sprig_auth::authz::rls::RlsExtension),
            // Types and record hierarchies.
            Arc::new(sprig_types::TypesExtension),
            // Exchanges, queues and bindings.
            Arc::new(sprig_queues::catalog::MqExtension),
            // Sinks and connections.
            Arc::new(sprig_sinks::store::SinksExtension),
            // Graphs, labels and relationship types.
            Arc::new(sprig_graph::catalog::GraphExtension),
            // Spaces, inheritable objects and shares.
            Arc::new(sprig_inherit::InheritExtension),
            // Inherited messaging objects.
            Arc::new(sprig_inherit::msg::MsgExtension),
            // Engine-backed databases and their tables' definitions.
            Arc::new(crate::engine::catalog::EngineExtension),
            // Collections, their indexes and field columns.
            Arc::new(crate::mongo::catalog::DocExtension),
            // Search indexes and analyzers.
            Arc::new(crate::search::catalog::SearchExtension),
        ];
        // The auth modules read this node's engine records.
        let records: Arc<dyn RecordStore> = Arc::new(catalog_records::EngineRecords::default());
        // Migrations run here keep each tenant's catalog format in its
        // records too, where cache loads read it (EC-90).
        sprig_catalog::migrate::mirror_formats(Arc::clone(&records));
        // The catalog is engine records only: no MariaDB catalog (SE911).
        let source = LocatedSource {
            inner: RecordsSource::new(Arc::clone(&records), extensions)?,
            locator: Arc::clone(&locator),
        };
        let feed = DirectoryWatch::start(Arc::clone(&global))?;
        let settings = Settings::new(live.clone());
        let cache = TenantCache::start(
            registry,
            Arc::new(source),
            Arc::new(feed),
            Some(Arc::new(settings.clone())),
            CacheConfig::default(),
        );
        let follow = cache.follow_settings(live);
        let auth_changes = AuthChanges::start(cache.loads());
        close_revoked_sessions(
            auth_changes.subscribe(),
            Arc::clone(&sessions),
            settings.clone(),
            dc.clone(),
            Arc::clone(&global),
        );
        // Auth changes, catalog changes and every other record write that
        // may start on a node not leading the tenant's unit run on its
        // leader, wherever it is.
        let writers: Arc<dyn RecordStore> = Arc::new(catalog_records::LeaderRecords::new(
            Arc::clone(&records),
            Arc::clone(&stores.dc),
        ));
        let catalog = Versioner::new(
            MariaBackend::records_only(Arc::clone(&writers)).with_clock(Arc::clone(&clock)),
            Arc::new(DirectoryAllocator::new(Arc::clone(&global))),
        );
        // One replica of several: the two-version rule across nodes.
        let catalog = if crate::node_engine::replicated_from_env() {
            catalog.with_barrier(Arc::new(crate::ddl_barrier::NodeBarrier::new(Arc::clone(
                &stores.dc,
            ))))
        } else {
            catalog
        };
        let auth = Versioner::new(
            RecBackend::new(Arc::clone(&writers)).with_clock(Arc::clone(&clock)),
            Arc::new(DirectoryAllocator::new(Arc::clone(&global))),
        );
        // No destructive change of a shared object, checked
        // under the catalog lock.
        let ddl = DdlEngine::new(catalog.clone(), Arc::clone(&clock))
            .with_check(sprig_inherit::guard::SharedCheck::shared());
        let ddl = ddl_owners::owned(ddl, &dc, &stores.dc, &locator);
        // SPRIG SET auth.authorizer only names an engine every
        // live gateway knows.
        let writer = TenantSettingsWriter::new(
            catalog.clone(),
            registry,
            Arc::new(live.clone()),
            Arc::new(AllowAll),
            Arc::new(LogDecisions),
            Arc::clone(&clock),
        )
        .with_guard(settings_guard(live, &dc));
        let svc = Arc::new(Self {
            cache,
            settings,
            dc,
            catalog,
            auth,
            records,
            writers,
            ddl,
            writer,
            locator,
            sessions,
            columns: ColumnRegistry::mariadb_11_8(),
            global,
            clock,
            auth_changes,
            authz: authz::AuthzServices::default(),
            mq: std::sync::OnceLock::new(),
            peers: std::sync::OnceLock::new(),
            _follow: follow,
        });
        // Rows of cross-tenant outboxes a lost commit hook
        // left behind.
        crate::inherited::outbox::start_sweeper(&svc);
        crate::inherited::broadcast::start_fan_out(&svc);
        crate::exec::start_inherited_broadcasts(&svc);
        crate::stream_peer::init(&svc);
        crate::stream_outbox::start();
        crate::inherited::lifecycle::start_sweeper(&svc);
        // Members' failed inherited sink deploys, on a timer.
        crate::inherited::sinks::retry::start(&svc);
        // Members' inherited sinks no definition reaches any more.
        crate::inherited::orphan_sinks::start(&svc);
        // A deleted tenant's pooled backend connections close as soon as
        // its directory entry goes.
        close_deleted_tenants(&svc);
        close_dropped_users(&svc);
        Ok(svc)
    }
}

/// Follows the directory (`tenants/<id>`): when a tenant's entry is
/// deleted (its cleanup finished), every pooled backend connection of its
/// accounts on this gateway closes, and the gateway forgets what it
/// reconciled for it (otherwise each served user would keep an idle
/// connection per cluster until `backend.idle_timeout_seconds`).
fn close_deleted_tenants(svc: &Arc<TenantServices>) {
    use futures::StreamExt;
    use sprig_common::ids::TenantId;
    use sprig_meta::WatchEvent;
    let weak = Arc::downgrade(svc);
    let store = Arc::clone(&svc.global);
    let Ok(prefix) = store.tier().key("tenants/") else {
        return;
    };
    tokio::spawn(async move {
        loop {
            match store.watch(&prefix, 0).await {
                Ok(mut w) => {
                    while let Some(ev) = w.next().await {
                        let id_of = |key: &sprig_meta::Key| {
                            key.as_str()
                                .strip_prefix(prefix.as_str())
                                .and_then(|r| r.parse::<u64>().ok())
                                .map(TenantId)
                        };
                        let key = match ev {
                            Ok(WatchEvent::Delete { key, .. }) => key,
                            // A tenant marked `deleting` gets no backend
                            // account made again here.
                            Ok(WatchEvent::Put(kv)) => {
                                let deleting =
                                    sprig_meta::Record::<crate::inherited::DirEntry>::decode(
                                        &kv.value,
                                    )
                                    .is_ok_and(|r| {
                                        matches!(r.body.state.as_str(), "deleting" | "deleted")
                                    });
                                if deleting
                                    && let (Some(t), Some(svc)) = (id_of(&kv.key), weak.upgrade())
                                {
                                    svc.authz.deleting(t);
                                }
                                continue;
                            }
                            Ok(_) => continue,
                            Err(_) => break,
                        };
                        let Some(t) = id_of(&key) else {
                            continue;
                        };
                        let Some(svc) = weak.upgrade() else {
                            return;
                        };
                        svc.authz.deleting(t);
                        svc.locator.retire_tenant(t);
                        svc.authz.forget(t);
                        // Its cleanup finished: this node's copies of its
                        // units go (and their keys and index files). On a
                        // cluster placing units per tenant the descriptor's
                        // removal already did it; this is then a no-op.
                        let id = t.0;
                        drop(tokio::task::spawn_blocking(move || {
                            crate::node_engine::drop_tenant_units(id)
                        }));
                        tracing::info!(tenant = %t, "tenant deleted: its backend connections closed");
                    }
                }
                Err(e) => {
                    tracing::debug!(error = %e, "directory watch for deleted tenants failed; retrying");
                }
            }
            if weak.strong_count() == 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    });
}

/// Follows the auth change feed: a dropped user's pooled backend
/// connections close on every gateway that loads the change. The
/// reconciling gateway also retires them when it drops the
/// account; the others never see a grant change for it.
fn close_dropped_users(svc: &Arc<TenantServices>) {
    use sprig_auth::revoke::RevokeReason;
    use tokio::sync::broadcast::error::RecvError;
    let mut changes = svc.auth_changes.subscribe();
    let weak = Arc::downgrade(svc);
    tokio::spawn(async move {
        loop {
            let change = match changes.recv().await {
                Ok(c) => c,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return,
            };
            let Some(svc) = weak.upgrade() else {
                return;
            };
            for r in &change.revoked {
                if r.reason == RevokeReason::Dropped {
                    svc.locator
                        .retire_account(&sprig_auth::authz::backend::account(
                            change.tenant,
                            r.user_id,
                        ));
                }
            }
        }
    });
}

/// Whether `tenant`'s directory entry, or an ancestor's on its path, is
/// suspended, read through (linearizable): the flag a suspension sets
/// before its auth change. `false` when the entry can't be read.
async fn suspended_now(global: &Arc<dyn sprig_meta::MetaStore>, tenant: TenantId) -> bool {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Entry {
        #[serde(default)]
        suspended: bool,
        #[serde(default)]
        path: String,
    }
    impl sprig_meta::Versioned for Entry {
        const V: u32 = 1;
    }
    async fn read(global: &Arc<dyn sprig_meta::MetaStore>, id: u64) -> Option<Entry> {
        let key = global.tier().key(&format!("tenants/{id}")).ok()?;
        let kv = global
            .get(&key, sprig_meta::Consistency::Linearizable)
            .await
            .ok()??;
        sprig_meta::Record::<Entry>::decode(&kv.value)
            .ok()
            .map(|r| r.body)
    }
    let Some(e) = read(global, tenant.0).await else {
        return false;
    };
    if e.suspended {
        return true;
    }
    for anc in e
        .path
        .split('/')
        .filter_map(|p| p.parse::<u64>().ok())
        .filter(|&a| a != tenant.0)
    {
        if read(global, anc).await.is_some_and(|a| a.suspended) {
            return true;
        }
    }
    false
}

/// Follows the auth change feed: sessions of users who were dropped or
/// locked, or lost the password method, close at their next safe point with
/// 39306, where the tenant's `auth.close_sessions_on_revoke` is on. So do
/// every session of a tenant that is suspended, or under a suspended
/// tenant, when its auth version moves: a suspension commits an empty auth
/// change in the tenant and each tenant below it.
fn close_revoked_sessions(
    mut changes: tokio::sync::broadcast::Receiver<Arc<sprig_auth::revoke::AuthChange>>,
    sessions: Arc<SessionTable>,
    settings: Settings,
    dc: DcId,
    global: Arc<dyn sprig_meta::MetaStore>,
) {
    use sprig_auth::settings::CLOSE_SESSIONS_ON_REVOKE;
    use tokio::sync::broadcast::error::RecvError;
    tokio::spawn(async move {
        loop {
            let change = match changes.recv().await {
                Ok(c) => c,
                Err(RecvError::Lagged(n)) => {
                    tracing::warn!(missed = n, "revocation feed lagged");
                    continue;
                }
                Err(RecvError::Closed) => return,
            };
            let revokes = change.revoked.iter().any(|r| r.reason.closes_sessions());
            let suspended = suspended_now(&global, change.tenant).await;
            if !revokes && !suspended {
                continue;
            }
            let ancestry: Vec<_> = change.catalog.ancestry.iter().map(|a| a.id).collect();
            let ctx = sprig_settings::SettingCtx::process(&dc).for_tenant(change.tenant, &ancestry);
            if !settings.get(
                &CLOSE_SESSIONS_ON_REVOKE,
                &ctx,
                Some(&change.catalog.settings),
            ) {
                continue;
            }
            if suspended {
                let n = sessions.close_tenant(change.tenant);
                tracing::info!(tenant = %change.tenant, sessions = n, auth_version = change.auth_version, "closing sessions of a suspended tenant");
                continue;
            }
            for r in change.revoked.iter().filter(|r| r.reason.closes_sessions()) {
                let n = sessions.close_user(change.tenant, r.user_id);
                if n > 0 {
                    tracing::info!(tenant = %change.tenant, user = %r.user_id, reason = r.reason.as_str(), sessions = n, auth_version = change.auth_version, "closing sessions of a revoked user");
                }
            }
        }
    });
}

/// The cache's source: the engine's catalog records ([`RecordsSource`]),
/// after the locator's read of the tenant's catalog map
/// ([`GatewayLocator::cluster`]). That read notes the tenant's home DC for
/// routing and the cluster logins name ([`GatewayLocator::cached_cluster`]),
/// and gives 39072 for a tenant with no catalog in this DC, as the MariaDB
/// source's endpoint lookup did before every load (SE911).
struct LocatedSource {
    inner: RecordsSource,
    locator: Arc<GatewayLocator>,
}

#[async_trait::async_trait]
impl sprig_catalog::CatalogSource for LocatedSource {
    async fn load(
        &self,
        tenant: TenantId,
        prev: Option<&sprig_catalog::TenantCatalog>,
        node: sprig_catalog::Node,
    ) -> Result<sprig_catalog::cache::Loaded> {
        self.locator.cluster(tenant).await?;
        self.inner.load(tenant, prev, node).await
    }

    async fn committed(
        &self,
        tenant: TenantId,
        node: sprig_catalog::Node,
    ) -> Result<Option<(u64, u64)>> {
        self.inner.committed(tenant, node).await
    }
}
