//! How the controller reaches tenant catalogs: they are engine records
//! only (SE911, SE1720), read and changed through
//! [`sprig_catalog::MariaBackend::records_only`] and the catalog records
//! store. [`catalog_cluster`] reads the marker a tenant's catalog shard
//! map in this DC's tier carries ([`crate::tenants::ENGINE_ONLY_CLUSTER`]
//! for every tenant placed since the DC had no MariaDB cluster).
//!
//! The MariaDB cluster pools (`RegistryPools`, `StaticPools`) and the shard
//! map locator that found a tenant's MariaDB catalog schema
//! (`ShardMapLocator`) went in P3 slice 6; the engine-only catalog locator
//! and the catalog connection limits in slice 20.

use sprig_catalog::placement::ShardMap;
use sprig_common::Result;
use sprig_common::ids::{ClusterId, TenantId};
use sprig_meta::{Consistency, MetaStore, Record};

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

#[cfg(test)]
mod tests;
