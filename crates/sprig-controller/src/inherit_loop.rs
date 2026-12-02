//! Messaging modules for tenants created below a `FOR EACH TENANT`
//! declarer ([`WithMessagingModules`]). The `inherit` loop that gave each
//! tree a MariaDB copy worker went with the MariaDB backend (P3 slice 4);
//! engine databases keep their copies in the gateway.

use std::collections::HashSet;

use sprig_catalog::pool_wait::Bounded as _;
use sprig_common::Result;

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_common::ids::TenantId;

    /// The ancestors' definitions come from their catalog records (no
    /// MariaDB): active streams, exchanges, queues and bindings count;
    /// dropped ones, other kinds and the tenant's own don't.
    #[tokio::test]
    async fn ancestor_kinds_come_from_the_ancestors_records() {
        use sprig_catalog::RecordStore as _;
        use sprig_catalog::records::mem::MemRecords;
        use sprig_inherit::msg::model::{DefKind, DefState, Definition, Scope};
        use sprig_inherit::msg::store::MsgStore;
        let def = |id: u64, kind: DefKind, state: DefState| Definition {
            declarer: TenantId(0),
            object_id: id,
            kind,
            db_name: "security".into(),
            name: format!("d{id}"),
            scope: Scope::default(),
            definition: serde_json::json!({}),
            grants: None,
            def_version: 1,
            state,
            drop_after_ms: None,
            created_by: 1,
            created_at_ms: 1,
            changed_version: 1,
        };
        let (root, parent, child) = (
            TenantId(57_306_000_001),
            TenantId(57_306_000_002),
            TenantId(57_306_000_003),
        );
        let m = MemRecords::new();
        for (t, defs) in [
            (
                root,
                vec![
                    def(1, DefKind::Queue, DefState::Active),
                    def(2, DefKind::Binding, DefState::Dropping),
                ],
            ),
            (
                parent,
                vec![
                    def(3, DefKind::Stream, DefState::Active),
                    def(4, DefKind::Trigger, DefState::Active),
                ],
            ),
            (child, vec![def(5, DefKind::Exchange, DefState::Active)]),
        ] {
            let mut tx = m.begin(t).await.unwrap();
            for d in &defs {
                MsgStore::put_def(&mut *tx, d, 1).await.unwrap();
            }
            tx.commit().await.unwrap();
        }
        let path = format!("/{root}/{parent}/{child}/");
        let mut got: Vec<String> = ancestor_kinds(&m, child, &path).await.into_iter().collect();
        got.sort();
        assert_eq!(got, vec!["queue".to_owned(), "stream".to_owned()]);
        // A root has no ancestors; a tenant under a declarer of only
        // other kinds gets nothing either.
        assert!(
            ancestor_kinds(&m, root, &format!("/{root}/"))
                .await
                .is_empty()
        );
        let mut tx = m.begin(parent).await.unwrap();
        MsgStore::delete_def(&mut *tx, 3).await.unwrap();
        tx.commit().await.unwrap();
        let path = format!("/{parent}/{child}/");
        assert!(ancestor_kinds(&m, child, &path).await.is_empty());
    }
}

/// Bootstrap hooks that give a tenant created under an
/// ancestor declaring `FOR EACH TENANT` streams, exchanges, queues or
/// bindings the catalog modules its instances will need, with the rest of
/// its catalog: `inherit_msg`, `mq` for the AMQP kinds, `streams` for
/// streams. A member's first publish made these tables (about 15
/// `CREATE TABLE`s) on its path before; at 10,000 tenants that was most
/// of a first queue publish. The instances themselves stay lazy: only empty catalog tables are made here, and only below a
/// declarer. Reading an ancestor's definitions or migrating fails
/// nothing: the first publish migrates as before.
///
/// The ancestors' definitions are their catalog records (the
/// `inherit_msg` module has kept them there since its tables went); a
/// tenant whose catalog is records only has no module tables to make.
#[derive(Clone)]
pub struct WithMessagingModules<H> {
    inner: H,
    records: std::sync::Arc<dyn sprig_catalog::RecordStore>,
}

impl<H> WithMessagingModules<H> {
    /// `inner`'s hooks, plus the modules above; the ancestors'
    /// definitions are read from `records`.
    pub fn new(inner: H, records: std::sync::Arc<dyn sprig_catalog::RecordStore>) -> Self {
        Self { inner, records }
    }
}

/// The kinds of active messaging definitions (`stream`, `exchange`,
/// `queue`, `binding`) the ancestors of `tenant` declare, from their
/// catalog records; `path` is its directory path (`/1/42/77/`, root first,
/// itself included). Any scope counts: a member out of a definition's
/// scope gets empty tables. An ancestor whose records can't be read adds
/// nothing (logged): the first publish migrates as before.
pub(crate) async fn ancestor_kinds(
    records: &dyn sprig_catalog::RecordStore,
    tenant: sprig_common::ids::TenantId,
    path: &str,
) -> HashSet<String> {
    use sprig_inherit::msg::model::{DefKind, DefState};
    let mut kinds = HashSet::new();
    let ancestors = path
        .split('/')
        .filter_map(|s| s.parse::<u64>().ok())
        .filter(|id| *id != tenant.0)
        .map(sprig_common::ids::TenantId);
    for a in ancestors {
        let state = async {
            let mut tx = records.begin(a).await?;
            let st = sprig_inherit::msg::store::MsgStore::load(&mut *tx, a).await;
            let _ = tx.rollback().await;
            st
        }
        .await;
        match state {
            Ok(st) => kinds.extend(
                st.defs
                    .values()
                    .filter(|d| d.state == DefState::Active)
                    .filter(|d| {
                        matches!(
                            d.kind,
                            DefKind::Stream | DefKind::Exchange | DefKind::Queue | DefKind::Binding
                        )
                    })
                    .map(|d| d.kind.as_str().to_owned()),
            ),
            Err(e) => {
                tracing::warn!(%tenant, ancestor = %a, error = %e, "an ancestor's messaging definitions not read at creation; the first publish makes the modules");
            }
        }
    }
    kinds
}

#[async_trait::async_trait]
impl<H: crate::tenants::BootstrapHooks> crate::tenants::BootstrapHooks for WithMessagingModules<H> {
    fn modules(&self) -> Vec<sprig_catalog::Module> {
        self.inner.modules()
    }

    async fn catalog_ready(
        &self,
        tenant: &crate::tree::DirectoryEntry,
        catalog: &sprig_catalog::CatalogEndpoint,
    ) -> Result<()> {
        self.inner.catalog_ready(tenant, catalog).await?;
        let kinds = ancestor_kinds(self.records.as_ref(), tenant.tenant_id, &tenant.path).await;
        tracing::debug!(tenant = %tenant.tenant_id, ?kinds, "ancestors' messaging definitions at creation");
        if kinds.is_empty() {
            return Ok(());
        }
        let mut modules = vec![sprig_inherit::msg::store::MSG_MODULE];
        if ["exchange", "queue", "binding"]
            .iter()
            .any(|k| kinds.contains(*k))
        {
            modules.push(sprig_queues::catalog::MQ_MODULE);
        }
        let opts = sprig_catalog::migrate::MigrateOpts {
            applied_by: "controller:inherit".to_owned(),
            ..sprig_catalog::migrate::MigrateOpts::existing()
        };
        let run = async {
            let migrator = sprig_catalog::Migrator::new(&modules)?;
            // A tenant whose catalog is engine records only: the messaging
            // modules have no MariaDB tables, so nothing to make there.
            if migrator.skips(catalog.store.schema()).await? {
                return Ok(());
            }
            let mut c = catalog.pool.get_conn_bounded().await.map_err(|e| {
                sprig_common::SprigError::new(
                    sprig_common::SprigCode::CatalogUnavailable,
                    format!("catalog: {e}"),
                )
            })?;
            migrator
                .run(&mut c, catalog.store.schema(), &opts)
                .await
                .map(|_| ())
        };
        if let Err(e) = run.await {
            tracing::warn!(tenant = %tenant.tenant_id, error = %e, "messaging catalog modules not made at creation; the first publish makes them");
        }
        Ok(())
    }

    async fn dropping(
        &self,
        tenant: &crate::tree::DirectoryEntry,
        catalog: Option<&sprig_catalog::CatalogEndpoint>,
    ) -> Result<()> {
        self.inner.dropping(tenant, catalog).await
    }
}
