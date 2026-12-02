//! Tenant bootstrap and deletion, without a server: the catalog is engine
//! records (the process's in-memory record store here), the directory and
//! the DC tier are `MemStore`s, or with `SPRIG_TEST_ETCD` private tiers of
//! that etcd (deleted afterwards). Tenants are named `test-<tag>-*`.
//!
//! Covers placement (always `engine-only`; a `--cluster` hint refused),
//! re-runs, a child, the loop's keys, and deletion with its wait for a
//! move's retaining job. (The live cases over a MariaDB catalog schema went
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

/// A move's retaining job of tenant `tenant`, as the mover writes it.
fn retaining_job(id: &str, tenant: TenantId) -> sprig_mover::JobRecord {
    let v = serde_json::json!({
        "job_id": id, "kind": "move_shard", "tenant_id": tenant.0,
        "spec": {"kind": "move_shard", "tenant": tenant.0,
            "sources": [{"cluster": "lt-c1", "shard": 0, "schemas": []}],
            "targets": [{"cluster": "lt-c2", "shard": 0, "schemas": []}],
            "routing": {"kind": "whole"}, "cutover": {"kind": "auto"},
            "verify": {"kind": "full"}, "requested_by": "test"},
        "state": "retaining", "retain_until_ms": u64::MAX / 2,
        "created_ms": 1, "updated_ms": 1, "v": 1
    });
    serde_json::from_value(v).unwrap()
}

/// Regression: a tenant whose move job still retains a copy waits for the
/// job, and the tenant loop looks again within seconds
/// ([`CLEANUP_JOBS_RECHECK`]), not after the 30 s of a blocked key. Once
/// the job is done, cleanup finishes.
#[tokio::test]
async fn a_deletion_waiting_for_its_move_is_looked_at_again_within_seconds() {
    use sprig_meta::elect::LeaderRecord;
    use sprig_meta::elect::{Election, Elector};
    use sprig_meta::session::SessionOpts;

    with_env(|env| async move {
        env.create("m", None, None).await.unwrap();
        let id = env.id("m").await;
        let jobs = sprig_mover::JobStore::new(Arc::clone(&env.dc_store), Arc::new(SystemClock));
        let rec = retaining_job("01a1c0ba-c97a-73f2-9f66-ea0d92ef9001", id);
        let r = env
            .dc_store
            .txn(Txn {
                when: Vec::new(),
                then: vec![Op::Put {
                    key: env
                        .dc_store
                        .tier()
                        .key(&format!("mover/jobs/{}", rec.job_id.0))
                        .unwrap(),
                    value: Record::new(rec.clone()).encode().unwrap(),
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await
            .unwrap();
        assert!(r.succeeded);
        // Delete: the job's retention ends now, and cleanup waits for it.
        let v = env.service.delete(&env.name("m"), &[]).await.unwrap();
        assert_eq!(v.state, "deleting");
        let (after, rev) = jobs.get(&rec.job_id).await.unwrap();
        assert!(after.purge_tenant);
        assert!(after.retain_until_ms.unwrap() <= jobs.now_ms());
        assert_eq!(
            env.service.cleanup(id, &[]).await.unwrap(),
            Cleanup::WaitingForJobs(1)
        );
        // The loop looks again soon, not as a blocked key.
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let key = env.dc_store.tier().key("leader").unwrap();
        let leadership = Election::new(
            Arc::clone(&env.dc_store),
            Arc::clone(&clock),
            SessionOpts::new(Duration::from_secs(5)),
        )
        .campaign(
            &key,
            &LeaderRecord {
                holder: "ctl".to_owned(),
                dc: None,
                build: "test".to_owned(),
            },
        )
        .await
        .unwrap();
        let (cx, _stop) = crate::runtime::tests::cx_for(
            &crate::runtime::Stores {
                dc: Arc::clone(&env.dc_store),
                global: Arc::clone(&env.global),
            },
            &clock,
            Some(leadership),
            crate::settings::ControlSettings::default(),
        );
        let lp = TenantLifecycle::new(Arc::clone(&env.service));
        let out = lp.reconcile(&cx, &id).await.unwrap();
        assert_eq!(out, Outcome::RequeueAfter(CLEANUP_JOBS_RECHECK));
        assert!(CLEANUP_JOBS_RECHECK <= Duration::from_secs(5));
        // The worker finishes the job: cleanup finishes.
        let mut done = after.clone();
        done.state = sprig_mover::JobState::Done;
        assert!(jobs.put_if(&done, rev).await.unwrap().is_some());
        assert_eq!(env.service.cleanup(id, &[]).await.unwrap(), Cleanup::Done);
        assert!(env.service.directory().get(id).await.unwrap().is_none());
    })
    .await;
}
