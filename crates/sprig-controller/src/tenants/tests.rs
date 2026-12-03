//! Tenant bootstrap and deletion, without a server: the catalog is engine
//! records (the process's in-memory record store here), the directory and
//! the DC tier are `MemStore`s, or with `SPRIG_TEST_ETCD` private tiers of
//! that etcd (deleted afterwards). Tenants are named `test-<tag>-*`.
//!
//! Covers placement (always `engine-only`; a `--cluster` hint refused),
//! re-runs, a child, the loop's keys, and deletion. (The live cases over a MariaDB catalog schema went
//! with it in P3 slice 6.)

#![allow(clippy::unwrap_used, clippy::too_many_lines)]

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use sprig_catalog::{DirectoryAllocator, MariaBackend, Versioner};
use sprig_common::time::SystemClock;
use sprig_meta::conformance::{ETCD_ENV, delete_prefix, unique_tier};
use sprig_meta::{EtcdConfig, EtcdStore, MemStore, Tier};

use super::*;
use crate::tree_settings::TreeSync;

fn tag() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    format!(
        "{:x}{:x}",
        (nanos ^ std::process::id()) & 0xff_ffff,
        N.fetch_add(1, Ordering::Relaxed)
    )
}

fn dc_of(store: &dyn MetaStore) -> DcId {
    match store.tier() {
        Tier::Dc(d) => d.clone(),
        Tier::Global => unreachable!("a DC tier"),
    }
}

async fn stores() -> (Arc<dyn MetaStore>, Arc<dyn MetaStore>) {
    match std::env::var(ETCD_ENV) {
        Ok(url) if !url.trim().is_empty() => {
            let cfg = EtcdConfig::new(vec![url]);
            (
                Arc::new(EtcdStore::connect(unique_tier(), &cfg).await.unwrap()),
                // The global tier has one fixed root (`/sprig/g/`) on any
                // etcd; a shared etcd's global tier mustn't be written or
                // wiped by a test, so it stays in memory.
                Arc::new(MemStore::new(Tier::Global)),
            )
        }
        _ => (
            Arc::new(MemStore::new(unique_tier())),
            Arc::new(MemStore::new(Tier::Global)),
        ),
    }
}

struct Env {
    dc_store: Arc<dyn MetaStore>,
    global: Arc<dyn MetaStore>,
    service: Arc<TenantService<MariaBackend>>,
    tag: String,
}

impl Env {
    async fn new() -> Self {
        let (dc_store, global) = stores().await;
        let v = Versioner::new(
            MariaBackend::records_only(crate::catalog_records()),
            Arc::new(DirectoryAllocator::new(Arc::clone(&global))),
        );
        let tree = Arc::new(TreeSync::new(
            v,
            Directory::new(Arc::clone(&global)),
            Arc::new(SystemClock),
        ));
        let service = Arc::new(
            TenantService::new(
                Arc::clone(&dc_store),
                tree,
                Arc::new(NoHooks),
                Arc::new(SystemClock),
                None,
            )
            .unwrap(),
        );
        Self {
            dc_store,
            global,
            service,
            tag: tag(),
        }
    }

    fn name(&self, n: &str) -> String {
        format!("test-{}-{n}", self.tag)
    }

    async fn create(
        &self,
        n: &str,
        parent: Option<&str>,
        cluster: Option<&ClusterId>,
    ) -> Result<CreateTenantResponse> {
        self.service
            .create(
                &CreateTenantRequest {
                    name: self.name(n),
                    parent: parent.map(|p| self.name(p)),
                    cluster: cluster.cloned(),
                },
                &[],
            )
            .await
    }

    async fn id(&self, n: &str) -> TenantId {
        self.service
            .directory()
            .require(&self.name(n))
            .await
            .unwrap()
            .body()
            .tenant_id
    }

    async fn cleanup(&self) {
        delete_prefix(&*self.dc_store, &self.dc_store.tier().root()).await;
        delete_prefix(&*self.global, &self.global.tier().root()).await;
    }
}

/// Runs `body`, then cleans up, also when it fails.
async fn with_env<F, Fut>(body: F)
where
    F: FnOnce(Arc<Env>) -> Fut,
    Fut: Future<Output = ()>,
{
    let env = Arc::new(Env::new().await);
    let r = AssertUnwindSafe(body(Arc::clone(&env)))
        .catch_unwind()
        .await;
    env.cleanup().await;
    if let Err(p) = r {
        std::panic::resume_unwind(p);
    }
}

fn cid(s: &str) -> ClusterId {
    ClusterId::new(s).unwrap()
}

fn code(e: &SprigError) -> u16 {
    e.protocol().mysql_errno
}

/// Every tenant is placed `engine-only`, recorded in its catalog shard map
/// once; a `--cluster` hint names no cluster and is refused before anything
/// is written; a re-run keeps the placement.
#[tokio::test]
async fn tenants_are_placed_on_the_engine_only() {
    with_env(|env| async move {
        let e = env
            .create("x", None, Some(&cid("lt-c9")))
            .await
            .unwrap_err();
        assert_eq!(code(&e), 39120);
        assert!(
            env.service
                .directory()
                .by_name(&env.name("x"))
                .await
                .unwrap()
                .is_none()
        );
        let r = env.create("a", None, None).await.unwrap();
        assert!(r.created);
        assert_eq!(r.tenant.state, "active");
        let id = env.id("a").await;
        let engine = cid(ENGINE_ONLY_CLUSTER);
        assert_eq!(
            catalog_cluster(&*env.dc_store, id).await.unwrap(),
            Some(engine.clone())
        );
        let again = env.create("a", None, None).await.unwrap();
        assert!(!again.created);
        assert_eq!(
            catalog_cluster(&*env.dc_store, id).await.unwrap(),
            Some(engine.clone())
        );
        // A child.
        let k = env.create("k", Some("a"), None).await.unwrap();
        assert_eq!(k.tenant.state, "active");
        let kid = env.id("k").await;
        assert_eq!(
            catalog_cluster(&*env.dc_store, kid).await.unwrap(),
            Some(engine)
        );
        // Deleting the parent waits for its child; the child goes.
        assert!(env.service.delete(&env.name("a"), &[]).await.is_err());
        let v = env.service.delete(&env.name("k"), &[]).await.unwrap();
        assert_eq!(v.state, "deleting");
        assert_eq!(env.service.cleanup(kid, &[]).await.unwrap(), Cleanup::Done);
        assert!(env.service.directory().get(kid).await.unwrap().is_none());
        assert!(
            catalog_cluster(&*env.dc_store, kid)
                .await
                .unwrap()
                .is_none()
        );
        // The loop's keys: creating and deleting tenants homed here.
        let v = env.service.delete(&env.name("a"), &[]).await.unwrap();
        assert_eq!(v.state, "deleting");
        let lp = TenantLifecycle::new(Arc::clone(&env.service));
        let (cx, _stop) = crate::runtime::tests::cx_for(
            &crate::runtime::Stores {
                dc: Arc::clone(&env.dc_store),
                global: Arc::clone(&env.global),
            },
            &(Arc::new(SystemClock) as Arc<dyn Clock>),
            None,
            crate::settings::ControlSettings::default(),
        );
        let keys = lp.all_keys(&cx).await.unwrap();
        assert!(keys.is_empty() || keys == vec![id], "{keys:?}");
        assert_eq!(dc_of(&*env.dc_store), *env.service.dc());
    })
    .await;
}
