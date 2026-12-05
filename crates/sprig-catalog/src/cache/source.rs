//! Where the cache loads snapshots from: [`CatalogSource`], and
//! [`RecordsSource`] over the engine's catalog records.
//!
//! A load reads, in one consistent read-only transaction, the catalog
//! format (39073 if a module is newer than this binary reads), the rows
//! changed after the previous snapshot's version (every row for a first
//! load, or when the catalog was purged past it) and each versioned
//! module's state ([`CatalogExtension::load`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigError};

use super::ext::{CatalogExtension, SnapshotTx, module_of};
use super::snapshot::{Loaded, TenantCatalog};
use crate::migrate::{FORMAT_KEY, FormatState, Migrator, check_readable};
use crate::records::{RecordStore, RecordTx};
use crate::sql::timed;
use crate::store::rec::CoreRecords;
use crate::version::VersionKind;

/// Which node of the catalog's cluster a load reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Node {
    /// A healthy local replica, else the writer (the locator decides).
    Replica,
    /// The writer: when a replica lags past `catalog.version_wait_ms`, and
    /// after name misses.
    Writer,
}

impl Node {
    /// The metric label (`source` of `sprig_catalog_loads_total`).
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Node::Replica => "replica",
            Node::Writer => "writer",
        }
    }
}

/// Reads catalog snapshots for the cache.
#[async_trait::async_trait]
pub trait CatalogSource: Send + Sync + 'static {
    /// Reads the rows changed after `prev.version` (every row without
    /// `prev`) and the versioned modules' states in one consistent
    /// snapshot from `node`.
    ///
    /// # Errors
    /// 39070 if the catalog is unreachable; 39072 if the tenant has no
    /// catalog; 39073 if the catalog's format is too new.
    async fn load(
        &self,
        tenant: TenantId,
        prev: Option<&TenantCatalog>,
        node: Node,
    ) -> Result<Loaded>;

    /// The committed catalog and auth versions on `node`, read without a
    /// snapshot: one small query, so a loader waiting for a version polls
    /// this instead of loading in full again and again. `None` when the
    /// source can't tell cheaply (the loader then just loads).
    ///
    /// # Errors
    /// As [`load`](Self::load); the loader falls back to a full load.
    async fn committed(&self, _tenant: TenantId, _node: Node) -> Result<Option<(u64, u64)>> {
        Ok(None)
    }
}

/// Loads from the engine's catalog records alone: the core rows, the
/// versions, the catalog format and every versioned module's rows, in one
/// engine read view (SE911, SE1720); the server processes' caches load
/// this way.
pub struct RecordsSource {
    records: Arc<dyn RecordStore>,
    extensions: Vec<Arc<dyn CatalogExtension>>,
    supports: BTreeMap<String, u32>,
    timeout: Duration,
}

impl std::fmt::Debug for RecordsSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordsSource")
            .field(
                "extensions",
                &self
                    .extensions
                    .iter()
                    .map(|e| e.module())
                    .collect::<Vec<_>>(),
            )
            .field("supports", &self.supports)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl RecordsSource {
    /// Default deadline of one load.
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

    /// A source over `records`, loading the core rows and every versioned
    /// module of `extensions`.
    ///
    /// # Errors
    /// `Internal` if a module's migrations are malformed or a name repeats.
    pub fn new(
        records: Arc<dyn RecordStore>,
        extensions: Vec<Arc<dyn CatalogExtension>>,
    ) -> Result<Self> {
        let modules: Vec<_> = extensions.iter().map(|e| module_of(&**e)).collect();
        let supports = Migrator::new(&modules)?.supports();
        Ok(Self {
            records,
            extensions,
            supports,
            timeout: Self::DEFAULT_TIMEOUT,
        })
    }

    /// The same source with another deadline per load.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    async fn load_once(&self, tenant: TenantId, prev: Option<&TenantCatalog>) -> Result<Loaded> {
        timed(self.timeout, "cache load", async {
            let mut rec = self.records.begin(tenant).await?;
            let loaded = self.load_in(&mut *rec, tenant, prev).await;
            let _ = rec.rollback().await;
            loaded
        })
        .await
    }

    async fn load_in(
        &self,
        rec: &mut (dyn RecordTx + 'static),
        tenant: TenantId,
        prev: Option<&TenantCatalog>,
    ) -> Result<Loaded> {
        // The engine's read view opens at this first read.
        CoreRecords::versions(&mut *rec).await?;
        // A catalog kept in records has its format there (bootstrap and
        // every migration run write it, EC-90); without it the tenant's
        // catalog can't be read, as before, when the load then needed a
        // MariaDB catalog the tenant doesn't have.
        let raw = CoreRecords::internal(&mut *rec, FORMAT_KEY)
            .await?
            .ok_or_else(|| {
                crate::records::unavailable(format!(
                    "tenant {tenant}'s catalog format isn't in its catalog records"
                ))
            })?;
        let format: FormatState = serde_json::from_value(raw)
            .map_err(|e| SprigError::internal(format!("bad {FORMAT_KEY}: {e}")))?;
        check_readable(&format, &self.supports)?;
        let since = prev.map(|p| p.version);
        let snapshot = CoreRecords::snapshot(&mut *rec, since).await?;
        let full = snapshot.since.is_none();
        let mut ext = Vec::new();
        let mut stx = SnapshotTx::new(tenant, snapshot.versions, rec);
        for e in &self.extensions {
            let Some(kind) = e.versioned() else {
                continue;
            };
            let prev_state = prev.filter(|_| !full).and_then(|p| p.ext.raw(e.module()));
            let since = match (prev_state, prev) {
                (Some(_), Some(p)) => Some(match kind {
                    VersionKind::Catalog => p.version,
                    VersionKind::Auth => p.auth_version,
                }),
                _ => None,
            };
            ext.push((e.module(), e.load(&mut stx, since, prev_state).await?));
        }
        Ok(Loaded { snapshot, ext })
    }
}

#[async_trait::async_trait]
impl CatalogSource for RecordsSource {
    async fn load(
        &self,
        tenant: TenantId,
        prev: Option<&TenantCatalog>,
        _node: Node,
    ) -> Result<Loaded> {
        self.load_once(tenant, prev).await
    }

    async fn committed(&self, tenant: TenantId, _node: Node) -> Result<Option<(u64, u64)>> {
        timed(self.timeout, "catalog versions", async {
            let mut rtx = self.records.begin(tenant).await?;
            let v = CoreRecords::versions(&mut *rtx).await;
            let _ = rtx.rollback().await;
            let v = v?;
            Ok(Some((v.catalog, v.auth)))
        })
        .await
    }
}
