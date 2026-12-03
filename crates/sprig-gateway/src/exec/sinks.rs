//! Sinks and connections in a tenant session.
//!
//! Before the name layer's plan, each statement of a tenant text goes to
//! [`sprig_sinks::sql::handle`]: `CREATE | ALTER | DROP CONNECTION`,
//! `CREATE | ALTER | DROP SINK`, `SHOW SINKS | CONNECTIONS | PLATFORM
//! CONNECTIONS`, `SHOW CREATE ...`, `SHOW SINK STATUS` and `GRANT | REVOKE
//! USAGE ON [PLATFORM] CONNECTION`. Catalog rows change in one versioned
//! catalog change; a sink's DC index entry starts its tasks in workers.
//!
//! Credentials are sealed here with the tenant's sink key (the master key
//! file of `[gateway] workload_key_file`, purpose `sink`) and never stored
//! or logged in plain text: these statements are answered before the
//! workload capture point, and logs show the redacted text.

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use sprig_auth::authz::{Action, Target};
use sprig_catalog::ddl::{database_key, object_key};
use sprig_catalog::store::ObjectKind;
use sprig_catalog::version::VersionKind;
use sprig_catalog::{CatalogLocator, TenantCatalog};
use sprig_common::ids::{DbId, TenantId, UserId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::packets::OkPacket;
use sprig_sinks::meta::{PlatformConnection, SinkIndex};
use sprig_sinks::model::{SinkId, TaskRow};
use sprig_sinks::policy::Residency;
use sprig_sinks::secrets::SinkKeyring;
use sprig_sinks::sql::{Change, Handled, Host};
use sprig_sinks::store::SinksState;

use super::PassSession;
use super::tenant::Step;
use crate::pipeline::{ExecCtx, ResultSink, RowFormat};

static KEYRING: OnceLock<Option<Arc<sprig_workload::keyring::MasterKeyring>>> = OnceLock::new();

/// Loads the sink credential keyring from the master key file (once per
/// process). Without it, credentials can't be set (39216).
pub fn install_keyring(path: Option<&std::path::Path>) {
    let k = path.and_then(
        |p| match sprig_workload::keyring::MasterKeyring::from_file(p) {
            Ok(k) => Some(Arc::new(k)),
            Err(e) => {
                tracing::warn!(error = %e, "sink credential keys not loaded");
                None
            }
        },
    );
    let _ = KEYRING.set(k);
}

/// The sink credential keyring, if this gateway loaded one.
pub(crate) fn keyring() -> Option<Arc<dyn SinkKeyring>> {
    KEYRING
        .get()
        .and_then(Clone::clone)
        .map(|k| k as Arc<dyn SinkKeyring>)
}

/// The residency of `cat`'s tenant for sink destinations (its and its
/// ancestors' policies; unpinned without any).
///
/// # Errors
/// The global tier's; 39506 for a policy that doesn't parse.
pub(crate) async fn residency_of(
    svc: &crate::tenant::TenantServices,
    cat: &TenantCatalog,
) -> Result<sprig_sinks::residency::Shared> {
    let r = sprig_sinks::residency::residency_of(svc.global.as_ref(), cat.tenant).await?;
    Ok(sprig_sinks::residency::Shared(Arc::from(r)))
}

/// A resolved `sink.*` setting of tenant `cat` at database `db`, as text
/// (also for inherited sinks deployed in a member).
pub(crate) fn setting_of(
    svc: &crate::tenant::TenantServices,
    cat: &TenantCatalog,
    key: &str,
    db: u32,
) -> Option<String> {
    use sprig_sinks::settings as s;
    let ctx = cat.setting_ctx(&svc.dc).with_db(DbId(db));
    let text = |k: &'static sprig_settings::Setting<std::borrow::Cow<'static, str>>| {
        svc.settings.get(k, &ctx, Some(&cat.settings)).into_owned()
    };
    Some(match key {
        "destination_allowlist" => text(&s::DESTINATION_ALLOWLIST),
        "allowed_kinds" => text(&s::ALLOWED_KINDS),
        "platform_identity" => text(&s::PLATFORM_IDENTITY),
        "internal_destinations" => text(&s::INTERNAL_DESTINATIONS),
        "enabled" => {
            if svc.settings.get(&s::ENABLED, &ctx, Some(&cat.settings)) {
                "on".into()
            } else {
                "off".into()
            }
        }
        other => {
            let k = s::u64_key(other)?;
            svc.settings.get(k, &ctx, Some(&cat.settings)).to_string()
        }
    })
}

/// The environment `TEST CONNECTION` and `TEST SINK` run in on a gateway:
/// a sink task's, over the tenant services (catalog records, the DC and
/// global tiers, the sink key file, the tenant's residency and live
/// settings).
struct GwSinkEnv {
    svc: Arc<crate::tenant::TenantServices>,
}

/// 39070 for a tenant's MariaDB catalog or shard pool: no tenant has one
/// (SE445). The answer an engine tenant's never-connecting pool gave, at
/// once, as the worker's sinks give it (SE924).
fn no_mariadb(tenant: TenantId) -> SprigError {
    SprigError::new(
        SprigCode::CatalogUnavailable,
        format!("catalog unavailable: tenant {tenant}'s catalog is engine records only"),
    )
}

#[async_trait]
impl sprig_sinks::job::SinkEnv for GwSinkEnv {
    async fn catalog(&self, tenant: TenantId) -> Result<(mysql_async::Pool, String)> {
        Err(no_mariadb(tenant))
    }

    fn records(&self) -> Arc<dyn sprig_catalog::records::RecordStore> {
        // A sink's task writes its states wherever it runs: on the unit's
        // leader.
        Arc::clone(&self.svc.writers)
    }

    async fn shard_pool(&self, tenant: TenantId) -> Result<mysql_async::Pool> {
        Err(no_mariadb(tenant))
    }

    fn dc(&self) -> Arc<dyn sprig_meta::MetaStore> {
        self.svc.locator.dc_store()
    }

    fn global(&self) -> Option<Arc<dyn sprig_meta::MetaStore>> {
        Some(Arc::clone(&self.svc.global))
    }

    fn keyring(&self) -> Option<Arc<dyn SinkKeyring>> {
        keyring()
    }

    async fn residency_of(&self, tenant: TenantId) -> Result<Box<dyn Residency>> {
        sprig_sinks::residency::residency_of(self.svc.global.as_ref(), tenant).await
    }

    fn worker_id(&self) -> String {
        "gateway".to_owned()
    }

    fn settings(&self) -> Option<(sprig_settings::Snapshot, sprig_common::ids::DcId)> {
        Some((self.svc.settings.live().snapshot(), self.svc.dc.clone()))
    }
}

struct GwHost<'s> {
    sess: &'s mut PassSession,
    cat: Arc<TenantCatalog>,
    migrated: bool,
    /// The tenant's residency, from its and its ancestors' directory
    /// entries (checked at `CREATE` and `ALTER CONNECTION`).
    residency: sprig_sinks::residency::Shared,
}

impl GwHost<'_> {
    fn ts(&self) -> Option<&crate::tenant::session::TenantSession> {
        self.sess.tenant.as_deref()
    }

    fn lctn(&self) -> bool {
        self.ts()
            .is_some_and(crate::tenant::session::TenantSession::lower_case_table_names)
    }

    fn allows(&self, a: Action) -> bool {
        let Some(ts) = self.ts() else {
            return false;
        };
        let g = crate::tenant::authz::privileges(ts, &self.cat);
        g.allows(a, Target::Tenant)
    }

    /// The tenant's sink records (tasks, live states).
    fn sinks_store(&self) -> Result<sprig_sinks::store::SinksStore> {
        let ts = self.ts().ok_or_else(|| SprigError::internal("no tenant"))?;
        Ok(sprig_sinks::store::SinksStore::new(
            Arc::clone(&ts.services().records),
            self.cat.tenant,
        ))
    }
}

#[async_trait]
impl Host for GwHost<'_> {
    fn tenant(&self) -> TenantId {
        self.cat.tenant
    }

    fn user_id(&self) -> Option<u32> {
        self.ts().and_then(|t| t.principal.user_id).map(|u| u.0)
    }

    fn current_db(&self) -> Option<String> {
        self.sess.current_logical()
    }

    fn db_id(&self, name: &str) -> Option<u32> {
        self.cat
            .database(&database_key(name, self.lctn()))
            .map(|d| d.db_id.0)
    }

    fn db_name(&self, id: u32) -> Option<String> {
        self.cat.databases.get(DbId(id)).map(|d| d.name.clone())
    }

    fn state(&self) -> Arc<SinksState> {
        Arc::new(
            self.cat
                .ext
                .get::<SinksState>(sprig_sinks::store::MODULE)
                .cloned()
                .unwrap_or_default(),
        )
    }

    fn sink_admin(&self) -> bool {
        self.allows(Action::SinkAdmin)
    }

    fn tenant_admin(&self) -> bool {
        self.allows(Action::TenantAdmin)
    }

    fn can_select(&self, db_name: &str, name: &str) -> bool {
        let Some(ts) = self.ts() else {
            return false;
        };
        let g = crate::tenant::authz::privileges(ts, &self.cat);
        if g.unrestricted() {
            return true;
        }
        let lctn = self.lctn();
        let db_key = database_key(db_name, lctn);
        let name_key = object_key(ObjectKind::Table, name, lctn);
        g.allows(
            Action::Select,
            Target::Named {
                db_key: &db_key,
                name_key: &name_key,
            },
        ) || g.allows(Action::Select, Target::Database { db_key: &db_key })
    }

    fn can_delete(&self, db_name: &str, name: &str) -> bool {
        let Some(ts) = self.ts() else {
            return false;
        };
        let g = crate::tenant::authz::privileges(ts, &self.cat);
        if g.unrestricted() {
            return true;
        }
        let lctn = self.lctn();
        let db_key = database_key(db_name, lctn);
        let name_key = object_key(ObjectKind::Table, name, lctn);
        g.allows(
            Action::Delete,
            Target::Named {
                db_key: &db_key,
                name_key: &name_key,
            },
        ) || g.allows(Action::Delete, Target::Database { db_key: &db_key })
    }

    fn can_insert(&self, db_name: &str, name: &str) -> bool {
        let Some(ts) = self.ts() else {
            return false;
        };
        let g = crate::tenant::authz::privileges(ts, &self.cat);
        if g.unrestricted() {
            return true;
        }
        let lctn = self.lctn();
        let db_key = database_key(db_name, lctn);
        let name_key = object_key(ObjectKind::Table, name, lctn);
        g.allows(
            Action::Insert,
            Target::Named {
                db_key: &db_key,
                name_key: &name_key,
            },
        ) || g.allows(Action::Insert, Target::Database { db_key: &db_key })
    }

    // An engine stream (`FROM STREAM s`, `DEAD LETTER TO STREAM d`):
    // the node's stream log names it `<db>.<name>`.
    fn stream(&self, db: u32, name: &str) -> Option<(u64, u32)> {
        let db_name = self.cat.databases.get(DbId(db))?.name.clone();
        let t = crate::kafka::engine::streams()?
            .topic(self.cat.tenant.0, &format!("{db_name}.{name}"))
            .ok()
            .flatten()?;
        Some((t.stream_id, u32::try_from(t.partitions.max(1)).unwrap_or(1)))
    }

    // A durable queue of the database's vhost, from the
    // snapshot's `mq` module.
    fn queue(&self, db: u32, name: &str) -> Option<u64> {
        let st = self
            .cat
            .ext
            .get::<sprig_queues::catalog::MqState>(sprig_queues::catalog::MODULE)?;
        st.dbs
            .get(&db)?
            .queues
            .get(name)
            .filter(|q| q.durable && q.temp_on.is_none())
            .map(|q| q.id)
    }

    // An engine table (`CHANGES OF t`): names compare as the tenant's
    // `lower_case_table_names` says.
    fn table(&self, db: u32, name: &str) -> Option<u64> {
        let e = crate::engine::catalog::of(&self.cat)?;
        e.table(sprig_common::ids::DbId(db), name, self.lctn())?
            .as_ref()
            .as_ref()
            .ok()
            .map(|d| d.object.0)
    }

    fn setting(&self, key: &str, db: u32) -> Option<String> {
        use sprig_sinks::settings as s;
        let ts = self.ts()?;
        let svc = ts.services();
        let ctx = self.cat.setting_ctx(&svc.dc).with_db(DbId(db));
        let text = |k: &'static sprig_settings::Setting<std::borrow::Cow<'static, str>>| {
            svc.settings
                .get(k, &ctx, Some(&self.cat.settings))
                .into_owned()
        };
        Some(match key {
            "destination_allowlist" => text(&s::DESTINATION_ALLOWLIST),
            "allowed_kinds" => text(&s::ALLOWED_KINDS),
            "platform_identity" => text(&s::PLATFORM_IDENTITY),
            "internal_destinations" => text(&s::INTERNAL_DESTINATIONS),
            "enabled" => {
                if svc
                    .settings
                    .get(&s::ENABLED, &ctx, Some(&self.cat.settings))
                {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            other => {
                let k = s::u64_key(other)?;
                svc.settings
                    .get(k, &ctx, Some(&self.cat.settings))
                    .to_string()
            }
        })
    }

    fn residency(&self) -> Box<dyn Residency> {
        Box::new(self.residency.clone())
    }

    fn keyring(&self) -> Option<Arc<dyn SinkKeyring>> {
        keyring()
    }

    fn sink_env(&self) -> Option<Arc<dyn sprig_sinks::job::SinkEnv>> {
        let svc = Arc::clone(self.ts()?.services());
        Some(Arc::new(GwSinkEnv { svc }))
    }

    async fn sample_queue(
        &mut self,
        db: &str,
        queue: &str,
        n: usize,
    ) -> Result<Vec<sprig_sinks::model::SinkRecord>> {
        use sprig_queues::sql as mq;
        let ts = self.ts().ok_or_else(|| SprigError::internal("no tenant"))?;
        let engine = ts.services().mq.get().cloned().ok_or_else(|| {
            SprigError::new(
                SprigCode::SinkOptionInvalid,
                "the queue engine isn't running on this gateway",
            )
        })?;
        let p = &ts.principal;
        let principal = Arc::new(sprig_proto_amqp::auth::Principal {
            tenant_id: ts.tenant.0,
            tenant: p.tenant_name.clone().unwrap_or_default(),
            user: p.user.clone(),
            user_id: p.user_id.map(|u| u64::from(u.0)),
            handle: Some(Arc::new(p.clone())),
        });
        // Browsing takes nothing, so the session key is never a holder.
        let v = engine
            .sql_vhost(principal, db, 0)
            .await
            .map_err(|e| super::queues::sql_error(&e))?;
        let ds = v
            .browse(queue, n)
            .await
            .map_err(|e| super::queues::sql_error(&e))?;
        Ok(ds
            .iter()
            .map(|d| {
                sprig_sinks::source::browsed_record(
                    d.id.queue,
                    d.id.seq,
                    Some(mq::body_bytes(d).to_vec()),
                    &mq::properties_json(d),
                    d.message.routing_key.clone(),
                    Some(d.message.exchange.clone()),
                    d.delivery_count,
                )
            })
            .collect())
    }

    fn user_by_name(&self, name: &str) -> Option<u32> {
        let auth = sprig_auth::TenantAuth::of(&self.cat)?;
        auth.accounts(name).first().map(|u| u.row.user_id.0)
    }

    fn user_name(&self, id: u32) -> Option<String> {
        let auth = sprig_auth::TenantAuth::of(&self.cat)?;
        auth.user(UserId(id)).map(|u| u.row.name.clone())
    }

    async fn next_id(&mut self) -> Result<u64> {
        let ts = self.ts().ok_or_else(|| SprigError::internal("no tenant"))?;
        Ok(ts
            .services()
            .catalog
            .backend()
            .next_object_id(self.cat.tenant)
            .await?
            .0)
    }

    async fn commit(&mut self, change: Change) -> Result<()> {
        let tenant = self.cat.tenant;
        let (svc, user) = {
            let ts = self.ts().ok_or_else(|| SprigError::internal("no tenant"))?;
            (
                Arc::clone(ts.services()),
                ts.principal.user_id.map_or(0, |u| u.0),
            )
        };
        if !self.migrated {
            let ep = svc.locator.writer(tenant).await?;
            // A catalog of engine records only needs no MariaDB run; no
            // tenant has a MariaDB catalog (SE445).
            if !sprig_catalog::migrate::records_catalog(ep.store.schema()).await? {
                return Err(SprigError::new(
                    SprigCode::CatalogUnavailable,
                    "catalog unavailable: the tenant's catalog isn't engine records",
                ));
            }
            self.migrated = true;
        }
        let mut c = svc.catalog.change(tenant, VersionKind::Catalog).await?;
        let keys = keyring();
        let applied = sprig_sinks::sql::apply(c.tx(), &change, keys.as_deref(), tenant, user).await;
        if let Err(e) = applied {
            let _ = c.rollback().await;
            return Err(e);
        }
        let v = c.commit().await?;
        // On the unit's leader, also when the leadership moved after the
        // catalog change committed.
        sprig_sinks::sql::after_commit(
            &sprig_sinks::store::SinksStore::new(Arc::clone(&svc.writers), tenant),
            &change,
        )
        .await?;
        tracing::info!(tenant = %tenant, user, change = change_name(&change), "sink catalog change");
        if let Some(ts) = self.sess.tenant.as_deref_mut() {
            ts.changed(Some(v));
            self.cat = ts.refresh().await?;
        }
        Ok(())
    }

    async fn tasks(&mut self, sink: SinkId) -> Result<Vec<TaskRow>> {
        self.sinks_store()?.tasks(sink).await
    }

    async fn live_states(
        &mut self,
    ) -> Result<std::collections::HashMap<u64, (sprig_sinks::model::SinkState, Option<String>)>>
    {
        self.sinks_store()?.states().await
    }

    async fn index(&mut self, sink: SinkId, ix: Option<SinkIndex>) -> Result<()> {
        let dc = self
            .ts()
            .ok_or_else(|| SprigError::internal("no tenant"))?
            .services()
            .locator
            .dc_store();
        match ix {
            Some(ix) => sprig_sinks::meta::index_put(&dc, &ix).await,
            None => sprig_sinks::meta::index_delete(&dc, self.cat.tenant.0, sink.0).await,
        }
    }

    async fn platform(&mut self, name: &str) -> Result<Option<(PlatformConnection, bool)>> {
        let global = Arc::clone(
            &self
                .ts()
                .ok_or_else(|| SprigError::internal("no tenant"))?
                .services()
                .global,
        );
        let Some(p) = sprig_sinks::meta::platform_get(&global, name).await? else {
            return Ok(None);
        };
        let ancestors: Vec<u64> = self.cat.ancestry.iter().map(|a| a.id.0).collect();
        let granted =
            sprig_sinks::meta::platform_granted(&global, name, self.cat.tenant.0, &ancestors)
                .await?;
        Ok(Some((p, granted)))
    }

    async fn function_source(&mut self, db: u32, name: &str) -> Result<Option<(String, String)>> {
        let ts = self.ts().ok_or_else(|| SprigError::internal("no tenant"))?;
        let mut c = ts.services().records.begin(self.cat.tenant).await?;
        Ok(sprig_sinks::transform::source_of(&mut *c, db, name)
            .await?
            .map(|(runtime, _, source, _)| (runtime, source)))
    }

    async fn function_version(
        &mut self,
        db: u32,
        name: &str,
        version: Option<u64>,
    ) -> Result<Option<(String, u64, String, serde_json::Value)>> {
        let ts = self.ts().ok_or_else(|| SprigError::internal("no tenant"))?;
        let mut c = ts.services().records.begin(self.cat.tenant).await?;
        sprig_sinks::transform::source_at(&mut *c, db, name, version).await
    }

    async fn platform_granted(&mut self) -> Result<Vec<PlatformConnection>> {
        let global = Arc::clone(
            &self
                .ts()
                .ok_or_else(|| SprigError::internal("no tenant"))?
                .services()
                .global,
        );
        let ancestors: Vec<u64> = self.cat.ancestry.iter().map(|a| a.id.0).collect();
        let me = self.cat.tenant.0;
        Ok(sprig_sinks::meta::platform_list(&global)
            .await?
            .into_iter()
            .filter(|(_, g)| {
                g.iter()
                    .any(|g| g.tenant == me || (g.subtree && ancestors.contains(&g.tenant)))
            })
            .map(|(c, _)| c)
            .collect())
    }

    fn fan_in(&self) -> bool {
        // Checked against the latest grants in `fan_in_queue`: the
        // session's snapshot may predate a GRANT or REVOKE it just ran.
        true
    }

    // `FROM QUEUE q FAN IN`.
    async fn fan_in_queue(
        &mut self,
        db: &str,
        name: &str,
        under: Option<&str>,
    ) -> Result<Option<sprig_sinks::sql::FanInDef>> {
        let svc = Arc::clone(
            self.ts()
                .ok_or_else(|| SprigError::internal("no tenant"))?
                .services(),
        );
        let me = self.cat.tenant;
        let fresh = crate::inherited::catalog(&svc, me).await?;
        let user = self.ts().and_then(|t| t.principal.user_id);
        let g = crate::tenant::authz::grants_of(&svc, &fresh, user);
        if !g.unrestricted() && !g.allows(Action::FanIn, Target::Tenant) {
            return Err(SprigError::new(
                SprigCode::SinkPrivilege,
                "Access denied; you need (at least one of) the SPRIG_FAN_IN privilege(s) for a \
                 fan-in sink",
            ));
        }
        let chain = crate::inherited::chain(&svc, &self.cat).await?;
        let Some(d) = crate::inherited::fanin_mq::queue_definition(&chain, db, name) else {
            return Ok(None);
        };
        let under = match under {
            None => None,
            Some(u) => {
                let id = crate::inherited::tenant_by_name(&svc, u)
                    .await?
                    .ok_or_else(|| crate::inherited::target_err(format!("no tenant '{u}'")))?;
                let e = crate::inherited::dir_entry(&svc, id)
                    .await?
                    .unwrap_or_default();
                if id != me && !e.path_ids().contains(&me.0) {
                    return Err(crate::inherited::target_err(format!(
                        "tenant '{u}' isn't below this one"
                    )));
                }
                Some(id.0)
            }
        };
        let k = d.key();
        Ok(Some(sprig_sinks::sql::FanInDef {
            def_tenant: k.tenant.0,
            def_object: k.object,
            partitions: 0,
            under,
        }))
    }

    // `FROM STREAM s FAN IN`: a stream definition this tenant declares or
    // inherits; partitions from its template.
    async fn fan_in_stream(
        &mut self,
        db: &str,
        name: &str,
        under: Option<&str>,
    ) -> Result<Option<sprig_sinks::sql::FanInDef>> {
        let svc = Arc::clone(
            self.ts()
                .ok_or_else(|| SprigError::internal("no tenant"))?
                .services(),
        );
        let me = self.cat.tenant;
        let fresh = crate::inherited::catalog(&svc, me).await?;
        let user = self.ts().and_then(|t| t.principal.user_id);
        let g = crate::tenant::authz::grants_of(&svc, &fresh, user);
        if !g.unrestricted() && !g.allows(Action::FanIn, Target::Tenant) {
            return Err(SprigError::new(
                SprigCode::SinkPrivilege,
                "Access denied; you need (at least one of) the SPRIG_FAN_IN privilege(s) for a \
                 fan-in sink",
            ));
        }
        let chain = crate::inherited::chain(&svc, &self.cat).await?;
        let Some(d) = crate::inherited::fanin_sink::stream_definition(&chain, db, name) else {
            return Ok(None);
        };
        let under = match under {
            None => None,
            Some(u) => {
                let id = crate::inherited::tenant_by_name(&svc, u)
                    .await?
                    .ok_or_else(|| crate::inherited::target_err(format!("no tenant '{u}'")))?;
                let e = crate::inherited::dir_entry(&svc, id)
                    .await?
                    .unwrap_or_default();
                if id != me && !e.path_ids().contains(&me.0) {
                    return Err(crate::inherited::target_err(format!(
                        "tenant '{u}' isn't below this one"
                    )));
                }
                Some(id.0)
            }
        };
        let k = d.key();
        Ok(Some(sprig_sinks::sql::FanInDef {
            def_tenant: k.tenant.0,
            def_object: k.object,
            partitions: crate::inherited::fanin_sink::template_partitions(&d),
            under,
        }))
    }
}

fn change_name(c: &Change) -> &'static str {
    match c {
        Change::InsertConnection(..) => "create connection",
        Change::UpdateConnection(_) => "alter connection",
        Change::Credentials(..) => "set credentials",
        Change::DropConnection(_) => "drop connection",
        Change::InsertSink(_) => "create sink",
        Change::UpdateSink(_) => "alter sink",
        Change::ResetSink(_) => "reset sink",
        Change::State(..) => "sink state",
        Change::DropSink(_) => "drop sink",
        Change::Usage(..) => "connection usage",
    }
}

impl PassSession {
    /// The sinks step of [`PassSession::tenant_text`]: `None` when the
    /// statement isn't a sink statement.
    pub(super) async fn tenant_sinks(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        if ts.types.internal || ts.principal.must_change_password {
            return Ok(None);
        }
        if !sprig_sinks::grammar::maybe_sink(text) {
            return Ok(None);
        }
        let Ok(sql) = std::str::from_utf8(text) else {
            return Ok(None);
        };
        // Cheap: only statements that parse as sink statements go on
        // (and ALTER INHERITED CONNECTION | SINK).
        if let Ok(None) = sprig_sinks::grammar::parse(sql)
            && let Ok(None) = sprig_sinks::grammar::parse_inherited(sql)
        {
            return Ok(None);
        }
        let cat = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => match self.tenant.as_deref_mut() {
                Some(ts) => ts.refresh().await?,
                None => return Ok(None),
            },
        };
        let migrated = cat
            .ext
            .get::<SinksState>(sprig_sinks::store::MODULE)
            .is_some_and(|s| s.migrated);
        let Some(svc) = self.tenant.as_deref().map(|t| Arc::clone(t.services())) else {
            return Ok(None);
        };
        let logged = sprig_sinks::grammar::redact(sql).map_or_else(|| sql.to_owned(), |(r, _)| r);
        tracing::debug!(statement = %logged.chars().take(300).collect::<String>(), "sink statement");
        // FOR EACH TENANT connections and sinks, and the
        // overrides of inherited ones.
        // Boxing this call (clippy's large_futures, 16,416 bytes) makes the
        // compiler's Send check of the session's future overflow its
        // recursion limit through sprig-sinks' TEST SINK types.
        #[allow(clippy::large_futures)]
        let handled = match self.inherit_sinks(sql, &cat).await {
            Ok(Some(h)) => Ok(h),
            Err(e) => Err(e),
            Ok(None) => match residency_of(&svc, &cat).await {
                Ok(residency) => {
                    let mut host = GwHost {
                        sess: self,
                        cat,
                        migrated,
                        residency,
                    };
                    sprig_sinks::sql::handle(sql, &mut host).await
                }
                Err(e) => Err(e),
            },
        };
        let s = self.status();
        let status = if more {
            s | StatusFlags::MORE_RESULTS_EXISTS
        } else {
            s
        };
        let step = Step {
            errored: false,
            status: Some(status),
        };
        match handled {
            Ok(Handled::NotSink) => Ok(None),
            Err(e) => Ok(Some(self.fail(out, &e).await?)),
            Ok(Handled::Ok { affected }) => {
                let mut ok = OkPacket::new(status);
                ok.affected_rows = affected;
                out.ok(ok).await?;
                Ok(Some(step))
            }
            Ok(Handled::Rows { columns, rows }) => {
                let cols: Vec<sprig_proto_mysql::ColumnDef> = columns
                    .iter()
                    .map(|c| crate::pipeline::text_column(c, cx.proto.collation))
                    .collect();
                let rows = sprig_types::Rows {
                    columns: cols,
                    rows: rows
                        .into_iter()
                        .map(|r| r.into_iter().map(|v| v.map(String::into_bytes)).collect())
                        .collect(),
                };
                super::types::send_rows(out, &rows, format, status).await?;
                Ok(Some(step))
            }
        }
    }
}
