//! A tenant catalog cache over an in-memory catalog and directory, for
//! tests of the paths that read tenant-scoped settings (SE760): the cache
//! slot can be emptied ([`TenantCache::evict`]) and the catalog made
//! unreadable ([`MemSource::set_failing`]).

use std::sync::Arc;

use sprig_catalog::cache::mem::MemSource;
use sprig_catalog::{CacheConfig, DirectoryWatch, TenantCache};
use sprig_common::ids::TenantId;
use sprig_meta::{MemStore, MetaStore, Op, Tier, Txn};

/// A cache holding nothing yet, whose catalog source knows `tenant`.
pub(crate) struct TestCache {
    /// The cache.
    pub cache: TenantCache,
    /// Its catalog.
    pub mem: Arc<MemSource>,
}

impl TestCache {
    /// Starts it (inside a Tokio runtime).
    pub(crate) async fn start(tenant: TenantId) -> Self {
        let global = Arc::new(MemStore::new(Tier::Global));
        let mem = Arc::new(MemSource::new());
        mem.bootstrap(tenant);
        let key = global.tier().key(&format!("tenants/{tenant}")).unwrap();
        let body = serde_json::json!({"v": 1, "tenant_id": tenant.0, "name": "t",
            "state": "active", "catalog_version": 0, "auth_version": 0});
        global
            .txn(Txn {
                then: vec![Op::Put {
                    key,
                    value: serde_json::to_vec(&body).unwrap(),
                    lease: None,
                }],
                ..Txn::default()
            })
            .await
            .unwrap();
        let feed = DirectoryWatch::start(global).unwrap();
        feed.ready().await;
        let cache = TenantCache::start(
            sprig_settings::Registry::global().unwrap(),
            Arc::clone(&mem) as Arc<dyn sprig_catalog::cache::CatalogSource>,
            Arc::new(feed),
            None,
            CacheConfig::default(),
        );
        Self { cache, mem }
    }
}

#[cfg(test)]
mod tests {
    use sprig_common::SprigCode;

    use super::*;

    const T: TenantId = TenantId(41);

    /// SE760's shared path: a tenant whose slot is empty is loaded, and
    /// one that can't be loaded is refused with 39301 (never "the tenant
    /// set nothing").
    #[tokio::test]
    async fn an_emptied_slot_loads_or_refuses_with_39301() {
        let c = TestCache::start(T).await;
        assert!(c.cache.cached(T).is_none());
        let cat = crate::tenant::settings_catalog_in(&c.cache, T)
            .await
            .unwrap();
        assert_eq!(cat.tenant, T);
        assert!(c.cache.cached(T).is_some());
        let _ = c.cache.evict(T);
        c.mem.set_failing(true);
        let e = crate::tenant::settings_catalog_in(&c.cache, T)
            .await
            .unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
        c.mem.set_failing(false);
        assert!(
            crate::tenant::settings_catalog_in(&c.cache, T)
                .await
                .is_ok()
        );
    }
}
