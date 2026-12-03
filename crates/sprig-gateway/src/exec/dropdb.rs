//! What goes with a dropped database besides its schemas: its sinks and
//! connections and its logic modules, so none stays `running` or `active`
//! in the catalog and no job keeps running for it; a member's
//! inherited instances in it, created again at their next use. Its streams
//! went first (in [`super::streams`]).
//!
//! [`DbDrop::before`] notes the database's id and sinks before the
//! statement runs; [`DbDrop::after`] runs once `DROP DATABASE` has
//! published its catalog version. A failure there is logged and the
//! client still gets the drop's OK: the database is gone either way, and
//! the jobs also end on their own checks (a trigger whose module or
//! database is gone). Its key-value namespaces' keys on the engine are
//! purged too (`engine::kvcat::database_dropped`). Its MongoDB collections
//! go from the document store just before the drop runs
//! ([`DbDrop::drop_collections_first`]): the store keys them by the
//! database's name, so a database created again under it starts empty.

use std::sync::Arc;

use sprig_catalog::ddl::database_key;
use sprig_catalog::version::VersionKind;
use sprig_common::Result;
use sprig_common::ids::{DbId, TenantId};
use sprig_sinks::store::SinksState;

use crate::tenant::TenantServices;
use crate::tenant::session::TenantSession;

/// A `DROP DATABASE` about to run (see the module docs).
pub(super) struct DbDrop {
    tenant: TenantId,
    db: DbId,
    name: String,
    /// The name as the database was created: the document store's key.
    stored: String,
    lctn: bool,
    sinks: Option<SinksState>,
}

/// What [`DbDrop::after`] did besides the drop itself.
pub(super) struct AfterDrop {
    /// The catalog version the sink changes published, if any.
    pub(super) version: Option<u64>,
    /// What couldn't be cleaned up, for the client's warnings.
    pub(super) warnings: Vec<String>,
}

impl DbDrop {
    /// The database `name` of the session's tenant, if it exists.
    pub(super) fn before(ts: &TenantSession, name: &str, lctn: bool) -> Option<Self> {
        let cat = ts.catalog()?;
        let row = cat.database(&database_key(name, lctn))?;
        Some(Self {
            tenant: cat.tenant,
            db: row.db_id,
            name: name.to_owned(),
            stored: row.name.clone(),
            lctn,
            sinks: cat
                .ext
                .get::<SinksState>(sprig_sinks::store::MODULE)
                .filter(|s| s.migrated)
                .cloned(),
        })
    }

    /// Drops the database's sinks, connections and logic modules after
    /// the drop published `version`. Returns the catalog version the sink
    /// changes published, if any.
    pub(super) async fn after(self, svc: &Arc<TenantServices>, version: u64) -> AfterDrop {
        let warnings = Vec::new();
        let sinks = match self.drop_sinks(svc).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(tenant = %self.tenant, db = %self.name, error = %e,
                    "DROP DATABASE: the database's sinks were not all dropped");
                None
            }
        };
        if let Err(e) = self.drop_logic(svc, version).await {
            tracing::warn!(tenant = %self.tenant, db = %self.name, error = %e,
                "DROP DATABASE: the database's logic modules were not all dropped");
        }
        // A member's inherited instances in the database.
        if let Err(e) = Box::pin(crate::inherited::lifecycle::database_dropped(
            svc,
            self.tenant,
            &self.name,
            self.lctn,
        ))
        .await
        {
            tracing::warn!(tenant = %self.tenant, db = %self.name, error = %e,
                "DROP DATABASE: the database's inherited instances were not all dropped");
        }
        // Its key-value namespaces' keys and directory entries (P8 slice
        // 2b): unreachable once the database id is gone, purged here.
        if let Err(e) = Box::pin(crate::engine::kvcat::database_dropped(
            svc,
            self.tenant,
            self.db,
        ))
        .await
        {
            tracing::warn!(tenant = %self.tenant, db = %self.name, error = %e,
                "DROP DATABASE: the database's key-value namespaces were not all purged; the next DROP DATABASE of the tenant finishes them");
        }
        AfterDrop {
            version: sinks,
            warnings,
        }
    }

    /// Before the drop runs: drops the database's MongoDB collections in the
    /// node's document store (with their indexes, as MongoDB's
    /// `dropDatabase` does: one change-log event), then brings the catalog's
    /// collection objects to the store (SE1256). The store keys them by the
    /// database's name, so a database created again under it would find
    /// them; and first, because the collection catalog's sync creates a
    /// database the catalog lacks while the store still has collections of
    /// it. The session runs on the node that leads the tenant's unit, where
    /// the store writes. A failure is logged and the drop goes on.
    pub(super) async fn drop_collections_first(&self, svc: &Arc<TenantServices>) {
        if let Err(e) = self.drop_collections(svc).await {
            tracing::warn!(tenant = %self.tenant, db = %self.name, error = %e,
                "DROP DATABASE: the database's MongoDB collections were not all dropped");
        }
    }

    async fn drop_collections(&self, svc: &Arc<TenantServices>) -> Result<()> {
        let Some(store) = crate::mongo::engine::store() else {
            return Ok(());
        };
        store
            .command(
                self.tenant.0,
                "",
                &self.stored,
                "dropDatabase",
                &bson::doc! {"dropDatabase": 1},
            )
            .await
            .map_err(|e| {
                sprig_common::SprigError::internal(format!(
                    "the document store's dropDatabase: {e}"
                ))
            })?;
        crate::mongo::collcat::touch(svc, &store, self.tenant.0);
        Ok(())
    }

    async fn drop_sinks(&self, svc: &TenantServices) -> Result<Option<u64>> {
        let Some(st) = &self.sinks else {
            return Ok(None);
        };
        let (sinks, connections) = sprig_sinks::dropdb::database_plan(st, self.db.0);
        if sinks.is_empty() && connections.is_empty() {
            return Ok(None);
        }
        // Tasks end when their index entry and catalog row are gone, as
        // after `DROP SINK`.
        let dc = svc.locator.dc_store();
        for s in &sinks {
            sprig_sinks::meta::index_delete(&dc, self.tenant.0, s.id.0).await?;
        }
        let names: Vec<String> = sinks
            .iter()
            .map(|s| s.name.clone())
            .chain(connections.iter().map(|c| format!("connection {}", c.name)))
            .collect();
        let changes = sprig_sinks::dropdb::database_changes(sinks, connections);
        let mut c = svc
            .catalog
            .change(self.tenant, VersionKind::Catalog)
            .await?;
        let mut applied = Ok(());
        for ch in &changes {
            applied = sprig_sinks::sql::apply(c.tx(), ch, None, self.tenant, 0).await;
            if applied.is_err() {
                break;
            }
        }
        if let Err(e) = applied {
            let _ = c.rollback().await;
            return Err(e);
        }
        let v = c.commit().await?;
        // On the unit's leader, also when the leadership moved after the
        // catalog change committed.
        let store = sprig_sinks::store::SinksStore::new(Arc::clone(&svc.writers), self.tenant);
        for ch in &changes {
            sprig_sinks::sql::after_commit(&store, ch).await?;
        }
        tracing::info!(tenant = %self.tenant, db = %self.name, dropped = ?names,
            "DROP DATABASE: the database's sinks and connections dropped");
        Ok(Some(v))
    }

    async fn drop_logic(&self, svc: &TenantServices, version: u64) -> Result<()> {
        let mut c = svc.writers.begin(self.tenant).await?;
        sprig_logic::dropdb::database_dropped(
            &mut *c,
            "",
            &svc.locator.dc_store(),
            self.tenant,
            self.db.0,
            version,
        )
        .await?;
        c.commit().await
    }
}
