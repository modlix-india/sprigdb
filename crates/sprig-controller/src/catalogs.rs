//! How the controller reaches tenant catalogs: they are engine records
//! only (SE911), read and changed through
//! [`sprig_catalog::MariaBackend::records_only`] and the catalog records
//! store.
//!
//! [`EngineCatalogs`] is the [`CatalogLocator`] the callers that still take
//! one (the contract pass, the approvals' webhooks) are given: it finds no
//! MariaDB catalog. [`catalog_cluster`] reads the marker a tenant's catalog
//! shard map in this DC's tier carries ([`crate::tenants::ENGINE_ONLY_CLUSTER`]
//! for every tenant placed since the DC had no MariaDB cluster).
//!
//! The MariaDB cluster pools (`RegistryPools`, `StaticPools`), the shard
//! map locator that found a tenant's MariaDB catalog schema
//! (`ShardMapLocator`) and the writer choice over a cluster's published
//! writer went in P3 slice 6.
//!
//! [`acquire`] and [`bounded`] keep their limits for the callers that still
//! open a MariaDB connection: every wait ends after [`ACQUIRE_TIMEOUT`]
//! with 39070, counted in `sprig_controller_catalog_acquire_timeouts_total`.

use std::time::Duration;

use mysql_async::{Conn, Pool};
use sprig_catalog::placement::ShardMap;
use sprig_catalog::{CatalogEndpoint, CatalogLocator};
use sprig_common::ids::{ClusterId, TenantId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::{Consistency, MetaStore, Record};

/// The longest a controller task waits for a catalog connection.
pub const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(20);

fn starved(what: &str, after: Duration) -> SprigError {
    metrics::counter!("sprig_controller_catalog_acquire_timeouts_total").increment(1);
    SprigError::new(
        SprigCode::CatalogUnavailable,
        format!(
            "{what}: no catalog connection within {} s (the cluster's connections are all in use)",
            after.as_secs()
        ),
    )
}

/// A connection from `pool`, waiting at most [`ACQUIRE_TIMEOUT`].
///
/// # Errors
/// 39070 when none frees up in time or the connection fails.
pub async fn acquire(pool: &Pool, what: &str) -> Result<Conn> {
    match tokio::time::timeout(ACQUIRE_TIMEOUT, pool.get_conn()).await {
        Ok(Ok(c)) => Ok(c),
        Ok(Err(e)) => Err(SprigError::new(
            SprigCode::CatalogUnavailable,
            format!("{what}: catalog unreachable"),
        )
        .with_source(e)),
        Err(_) => Err(starved(what, ACQUIRE_TIMEOUT)),
    }
}

/// `f` (one short catalog call that takes its own connection, such as a
/// snapshot), cut off after [`ACQUIRE_TIMEOUT`] plus `work`.
///
/// # Errors
/// `f`'s; 39070 when it runs out of time.
pub async fn bounded<T>(
    what: &str,
    work: Duration,
    f: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let limit = ACQUIRE_TIMEOUT + work;
    tokio::time::timeout(limit, f)
        .await
        .unwrap_or_else(|_| Err(starved(what, limit)))
}

/// The [`CatalogLocator`] of a deployment whose catalogs are engine
/// records only: no tenant has a MariaDB catalog to find.
#[derive(Debug, Clone, Copy, Default)]
pub struct EngineCatalogs;

#[async_trait::async_trait]
impl CatalogLocator for EngineCatalogs {
    async fn writer(&self, tenant: TenantId) -> Result<CatalogEndpoint> {
        Err(SprigError::new(
            SprigCode::CatalogUnavailable,
            format!("catalog unavailable: tenant {tenant}'s catalog is engine records only"),
        ))
    }
}

/// The cluster `tenant`'s catalog shard map in `dc`'s tier names, if it
/// has one there ([`crate::tenants::ENGINE_ONLY_CLUSTER`] for every tenant
/// placed without a MariaDB cluster).
///
/// # Errors
/// The store's errors; `Internal` for a bad record.
pub async fn catalog_cluster(dc: &dyn MetaStore, tenant: TenantId) -> Result<Option<ClusterId>> {
    let key = ShardMap::catalog_key(dc.tier(), tenant)?;
    let Some(kv) = dc.get(&key, Consistency::Linearizable).await? else {
        return Ok(None);
    };
    Ok(Record::<ShardMap>::decode(&kv.value)?
        .body
        .catalog_cluster()
        .cloned())
}

/// Fails with 39070 (retryable) while a mover's cutover holds `tenant`'s
/// catalog.
///
/// # Errors
/// 39070 while held; the store's errors.
pub async fn not_held(locator: &dyn CatalogLocator, tenant: TenantId) -> Result<()> {
    let Some(job) = locator.held_by(tenant).await? else {
        return Ok(());
    };
    tracing::info!(tenant = %tenant, job = %job,
        "catalog migrations wait: a mover cutover holds the catalog");
    Err(SprigError::new(
        SprigCode::CatalogUnavailable,
        format!(
            "tenant {tenant}'s catalog is held by mover job {job} for a cutover; catalog \
             migrations wait until it ends"
        ),
    ))
}

#[cfg(test)]
mod tests;
