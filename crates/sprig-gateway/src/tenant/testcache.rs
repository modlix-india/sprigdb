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
    /// The directory watch the cache follows.
    pub feed: Arc<dyn sprig_catalog::DirectoryFeed>,
    /// The global tier holding the directory.
    global: Arc<MemStore>,
    /// The directory entry's catalog version, as last written here.
    dir: std::sync::atomic::AtomicU64,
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
        let watch = DirectoryWatch::start(Arc::clone(&global) as Arc<dyn MetaStore>).unwrap();
        watch.ready().await;
        let feed: Arc<dyn sprig_catalog::DirectoryFeed> = Arc::new(watch);
        let cache = TenantCache::start(
            sprig_settings::Registry::global().unwrap(),
            Arc::clone(&mem) as Arc<dyn sprig_catalog::cache::CatalogSource>,
            Arc::clone(&feed),
            None,
            CacheConfig::default(),
        );
        Self {
            cache,
            mem,
            feed,
            global,
            dir: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Writes `tenant`'s directory entry at catalog version `v` (as a
    /// change allocates it, before it commits) and waits until the watch
    /// has delivered it.
    pub(crate) async fn set_directory(&self, tenant: TenantId, v: u64) {
        let key = self
            .global
            .tier()
            .key(&format!("tenants/{tenant}"))
            .unwrap();
        let body = serde_json::json!({"v": 1, "tenant_id": tenant.0, "name": "t",
            "state": "active", "catalog_version": v, "auth_version": 0});
        self.global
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
        self.dir.store(v, std::sync::atomic::Ordering::SeqCst);
        let start = std::time::Instant::now();
        while self
            .feed
            .cached(tenant)
            .is_some_and(|d| d.catalog_version < v)
        {
            assert!(
                start.elapsed() < std::time::Duration::from_secs(5),
                "directory event"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Commits a change of `tenant` setting `key` to `value` at tenant
    /// scope, at the version after both the catalog's and the directory's,
    /// and moves the directory to it. Returns the version.
    pub(crate) async fn commit_setting(
        &self,
        tenant: TenantId,
        key: &str,
        value: serde_json::Value,
    ) -> u64 {
        use sprig_catalog::{SettingRow, SettingScope, VersionBackend, VersionKind};
        let (mut tx, v) = self
            .mem
            .begin_locked(tenant, VersionKind::Catalog)
            .await
            .unwrap();
        let next = v.max(self.dir.load(std::sync::atomic::Ordering::SeqCst)) + 1;
        self.set_directory(tenant, next).await;
        tx.put_setting(SettingRow {
            scope: SettingScope::Tenant,
            key: key.to_owned(),
            value: Some(value),
            bounds: None,
            set_by: "user:1".to_owned(),
            set_at: std::time::SystemTime::now(),
            version: next,
        });
        self.mem
            .commit(tx, VersionKind::Catalog, next)
            .await
            .unwrap();
        next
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
