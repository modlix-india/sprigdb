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
//! - the [`locator::GatewayLocator`]: shard maps, tenants' home DCs and
//!   routing;
//! - what the statement plan needs per statement: the
//!   `information_schema` column registry, the gateway's sessions, and
//!   the backend version for executable-comment neutralization.
//!
//! [`session::TenantSession`] is the per-session half, held by the
//! executor's session (see [`crate::exec`]).

pub mod aliases;
pub mod authz;
pub mod autoindex;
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
use sprig_common::Result;
use sprig_common::ids::{DcId, TenantId};
use sprig_common::time::Clock;
use sprig_meta::MetaStore;
use sprig_settings::{LiveSettings, Registration, Registry, Settings};
use sprig_sql::names::ColumnRegistry;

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
    /// Catalog snapshots read on the tenant unit's leader (through
    /// [`Self::writers`]), for a node that holds no copy of the tenant's
    /// unit and so can't load it from its own records (39110): the backup
    /// policy of a shard led there (SE2393), each read checked against the
    /// directory entry read just before it, since nothing here (no
    /// replication of the tenant's records, no pin) reloads these
    /// snapshots; and another tenant's catalog a statement reads, such as
    /// an ancestor's ([`Self::catalog_anywhere`], SE2425). It shares the
    /// directory feed with [`Self::cache`].
    pub remote_cache: TenantCache,
    /// The directory feed both caches follow; a policy read through
    /// [`Self::remote_cache`] is reused only while this feed shows the
    /// tenant's catalog version unmoved (SE2393).
    pub feed: Arc<dyn sprig_catalog::DirectoryFeed>,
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
    /// Shard maps, homes and routing.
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
    /// The `auth` and `authz` modules' format migrations.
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

/// The tenant settings writer's guard: `auth.authorizer` names an engine
/// every live gateway knows.
fn settings_guard(live: &LiveSettings) -> Arc<dyn sprig_settings::ValueGuard> {
    Arc::new(sprig_auth::authz::engine_guard::EngineGuard::new(
        Arc::clone(&live.stores().global),
        Arc::clone(&live.stores().dc),
    ))
}

/// Whether this node holds a copy of `tenant`'s own unit (a voter or a
/// read copy), where its catalog loads from its own records; also when it
/// can't tell (no engine, or the unit isn't replicated).
pub(crate) fn holds_tenant_unit(tenant: u64) -> bool {
    let unit = sprig_engine::Engine::unit_of_tenant(tenant);
    crate::node_engine::engine()
        .ok()
        .is_none_or(|e| !e.is_replicated_unit(unit) || e.units().iter().any(|(u, _)| *u == unit))
}

/// [`TenantServices::catalog_anywhere`] over `local` and `remote`, with
/// `holds` telling whether this node holds a copy of the tenant's unit.
///
/// # Errors
/// The cache's, `remote`'s for a tenant whose unit isn't held here.
pub async fn catalog_anywhere_in(
    local: &TenantCache,
    remote: &TenantCache,
    tenant: TenantId,
    fresh: sprig_catalog::Freshness,
    holds: impl FnOnce(TenantId) -> bool,
) -> Result<Arc<sprig_catalog::TenantCatalog>> {
    if holds(tenant) {
        local.get(tenant, fresh).await
    } else {
        remote.get(tenant, fresh).await
    }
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

    /// Another tenant's catalog (an ancestor's, a member's): this node's
    /// cache, or, on a node holding no copy of that tenant's unit, the
    /// snapshot read on the unit's leader ([`Self::remote_cache`]). With own
    /// placement a child's unit, or a restored copy's, can sit on nodes
    /// holding none of its ancestors' units; their catalogs then load from
    /// no node's own records there (39110, SE2425).
    ///
    /// # Errors
    /// The cache's.
    pub async fn catalog_anywhere(
        &self,
        tenant: TenantId,
        fresh: sprig_catalog::Freshness,
    ) -> Result<Arc<sprig_catalog::TenantCatalog>> {
        catalog_anywhere_in(&self.cache, &self.remote_cache, tenant, fresh, |t| {
            holds_tenant_unit(t.0)
        })
        .await
    }

    /// The snapshot [`Self::catalog_anywhere`] would serve without loading,
    /// if it has one.
    #[must_use]
    pub fn cached_anywhere(&self, tenant: TenantId) -> Option<Arc<sprig_catalog::TenantCatalog>> {
        if holds_tenant_unit(tenant.0) {
            self.cache.cached(tenant)
        } else {
            self.remote_cache.cached(tenant)
        }
    }

    /// Builds the services over `live`'s stores (the global tier for the
    /// directory, this DC's tier for shard maps).
    ///
    /// # Errors
    /// `Internal` if the catalog modules' migrations are malformed (a
    /// bug); the stores' key errors.
    #[allow(clippy::too_many_lines)] // one wiring step after another
    pub fn start(
        live: &LiveSettings,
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
            GatewayLocator::new(Arc::clone(&stores.dc), dc.clone())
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
            inner: RecordsSource::new(Arc::clone(&records), extensions.clone())?,
            locator: Arc::clone(&locator),
        };
        let feed = Arc::new(DirectoryWatch::start(Arc::clone(&global))?);
        let settings = Settings::new(live.clone());
        let cache = TenantCache::start(
            registry,
            Arc::new(source),
            Arc::clone(&feed) as Arc<dyn sprig_catalog::DirectoryFeed>,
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
        // The same catalogs read on the tenant unit's leader, for a node
        // holding no copy of it (SE2393).
        let remote_cache = TenantCache::start(
            registry,
            Arc::new(LocatedSource {
                inner: RecordsSource::new(Arc::clone(&writers), extensions)?,
                locator: Arc::clone(&locator),
            }),
            Arc::clone(&feed) as Arc<dyn sprig_catalog::DirectoryFeed>,
            None,
            CacheConfig::default(),
        );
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
        let ddl = ddl_owners::owned(ddl, &dc, &stores.dc);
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
        .with_guard(settings_guard(live));
        let svc = Arc::new(Self {
            cache,
            remote_cache,
            feed,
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
        crate::exec::start_inherited_broadcasts(&svc);
        crate::stream_peer::init(&svc);
        crate::backfill_peer::init(&svc);
        crate::engine::pushdown::init(&svc);
        crate::stream_outbox::start();
        crate::inherited::lifecycle::start_sweeper(&svc);
        // Members' failed inherited sink deploys, on a timer.
        crate::inherited::sinks::retry::start(&svc);
        // Members' inherited sinks no definition reaches any more.
        crate::inherited::orphan_sinks::start(&svc);
        // A deleted tenant's units here go as soon as its directory entry
        // does.
        close_deleted_tenants(&svc);
        Ok(svc)
    }
}

/// Follows the directory (`tenants/<id>`): when a tenant's entry is
/// deleted (its cleanup finished), this node's copies of its units go.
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
        // A one-node engine: tenants dropped whose shred a crash cut short
        // (SE2229; a replicated node runs this after its start sweeps).
        if crate::node_engine::raft_peers().is_empty() {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            crate::keys::shred_orphans(std::sync::Arc::clone(&store)).await;
        }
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
                            Ok(_) => continue,
                            Err(_) => break,
                        };
                        let Some(t) = id_of(&key) else {
                            continue;
                        };
                        if weak.strong_count() == 0 {
                            return;
                        }
                        // Its cleanup finished: this node's copies of its
                        // units go (and their keys and index files). On a
                        // cluster placing units per tenant the descriptor's
                        // removal already did it; this is then a no-op.
                        let id = t.0;
                        drop(tokio::task::spawn_blocking(move || {
                            crate::node_engine::drop_tenant_units(id)
                        }));
                        tracing::info!(tenant = %t, "tenant deleted: its units here dropped");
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

#[cfg(test)]
mod anywhere_tests {
    use sprig_catalog::Freshness;
    use sprig_common::ids::TenantId;

    use super::catalog_anywhere_in;
    use super::testcache::TestCache;

    /// SE2425: another tenant's catalog (an ancestor's) is read on its
    /// unit's leader when this node holds no copy of its unit, where this
    /// node's own load fails; where it holds one, this node's load is the
    /// only read, its failure included.
    #[tokio::test]
    async fn another_tenants_catalog_is_read_on_its_leader_only_where_no_copy_is_held() {
        let t = TenantId(42);
        let local = TestCache::start(t).await;
        let remote = TestCache::start(t).await;
        local.mem.set_failing(true);
        let far = catalog_anywhere_in(&local.cache, &remote.cache, t, Freshness::Latest, |_| false)
            .await
            .expect("read on the leader");
        assert_eq!(far.tenant, t);
        assert!(
            catalog_anywhere_in(&local.cache, &remote.cache, t, Freshness::Latest, |_| true)
                .await
                .is_err(),
            "a node holding a copy reads its own records only"
        );
        local.mem.set_failing(false);
        let near = catalog_anywhere_in(&local.cache, &remote.cache, t, Freshness::Latest, |_| true)
            .await
            .expect("read here");
        assert_eq!(near.tenant, t);
        let (r, w) = remote.mem.loads();
        assert_eq!(r + w, 1, "the leader was asked once, for the far read only");
    }
}
