//! The catalog reconciler over the in-memory catalog, the in-memory
//! executor and a `MemStore` directory: stuck jobs (young, busy, stuck),
//! missing schemas and objects, outside objects, orphans, schemas of
//! dropped databases, purging by age, clamped values, and the loop's
//! keys and timing.

#![allow(clippy::unwrap_used, clippy::too_many_lines)]

use std::time::{Duration, SystemTime};

use sprig_catalog::DirectoryAllocator;
use sprig_catalog::cache::mem::MemSource;
use sprig_catalog::ddl::mem::MemExecutor;
use sprig_catalog::ddl::{
    DdlEngine, DdlFailpoint, DdlOpts, DdlRequest, DdlStatement, DdlStep, ObjectName, PhysicalObject,
};
use sprig_catalog::store::{SettingRow, SettingScope};
use sprig_catalog::{VersionKind, Versioner};
use sprig_common::SprigError;
use sprig_common::ids::{GroupId, ShardId};
use sprig_common::time::SystemClock;
use sprig_meta::{MemStore, MetaStore, Tier};
use std::sync::Arc;

use super::*;
use crate::tree::NewTenant;

fn dc() -> DcId {
    DcId::new("mum1").unwrap()
}

struct Env {
    dir: Directory,
    v: Versioner<MemSource>,
    exec: Arc<MemExecutor>,
    tenant: TenantId,
}

impl Env {
    async fn new() -> Self {
        let store = MemStore::new(Tier::Dc(dc()));
        let global: Arc<dyn MetaStore> = Arc::new(store.with_tier(Tier::Global));
        let dir = Directory::new(Arc::clone(&global));
        let v = Versioner::new(MemSource::new(), Arc::new(DirectoryAllocator::new(global)));
        let e = dir
            .create(
                &NewTenant {
                    name: "acme".to_owned(),
                    parent: None,
                    home_dc: dc(),
                    placement_hint: None,
                },
                64,
                SystemTime::now(),
            )
            .await
            .unwrap();
        let tenant = e.body().tenant_id;
        v.backend().bootstrap(tenant);
        dir.update(tenant, |e| {
            e.state = TenantState::Active;
            Ok(true)
        })
        .await
        .unwrap();
        Self {
            dir,
            v,
            exec: Arc::new(MemExecutor::new()),
            tenant,
        }
    }

    fn engine(&self) -> DdlEngine<MemSource> {
        DdlEngine::new(self.v.clone(), Arc::new(SystemClock)).with_opts(DdlOpts {
            ddl_wait: Duration::from_millis(100),
            poll: Duration::from_millis(10),
            ..DdlOpts::default()
        })
    }

    fn reconciler(&self, cfg: ReconcileConfig) -> CatalogReconciler<MemSource> {
        CatalogReconciler::new(
            self.engine(),
            self.dir.clone(),
            Arc::new(FixedExecutor(Arc::clone(&self.exec) as Arc<dyn DdlExecutor>)),
            Arc::new(LogDecisions),
            dc(),
            None,
            Arc::new(SystemClock),
        )
        .with_config(cfg)
    }

    fn req<'a>(&self, statement: DdlStatement, sql: &'a str) -> DdlRequest<'a> {
        DdlRequest {
            tenant: self.tenant,
            statement,
            sql,
            logical_sql: sql,
            current_db: Some("billing"),
            user: None,
            lower_case_table_names: false,
            wait: None,
        }
    }

    async fn run(&self, statement: DdlStatement, sql: &str) {
        self.engine()
            .execute(&self.req(statement, sql), &*self.exec)
            .await
            .unwrap();
    }

    async fn crash(&self, step: DdlStep, statement: DdlStatement, sql: &str) {
        let f: DdlFailpoint = Arc::new(move |_, s| {
            if s == step {
                Err(SprigError::internal("injected crash"))
            } else {
                Ok(())
            }
        });
        assert!(
            self.engine()
                .with_failpoint(f)
                .execute(&self.req(statement, sql), &*self.exec)
                .await
                .is_err()
        );
    }

    fn schema(&self, db: u32) -> SchemaName {
        SchemaName::shard(self.tenant, DbId(db), GroupId(db), ShardId(db))
    }

    fn snapshot(&self) -> Snapshot {
        self.v.backend().tables(self.tenant).unwrap().snapshot(None)
    }

    fn live(&self, name: &str) -> Option<sprig_catalog::store::ObjectRow> {
        self.snapshot()
            .objects
            .into_iter()
            .find(|o| o.name == name && o.state != ObjectState::Dropped)
    }
}

fn create_db(name: &str) -> DdlStatement {
    DdlStatement::CreateDatabase {
        name: name.to_owned(),
        if_not_exists: false,
        charset: None,
        collation: None,
    }
}

fn create_table(name: &str) -> DdlStatement {
    DdlStatement::CreateObject {
        kind: ObjectKind::Table,
        name: ObjectName::bare(name),
        if_not_exists: false,
        or_replace: false,
        parent: None,
    }
}

fn alter(name: &str) -> DdlStatement {
    DdlStatement::AlterObject {
        kind: ObjectKind::Table,
        name: ObjectName::bare(name),
        if_exists: false,
        rename_to: None,
    }
}

fn now_cfg() -> ReconcileConfig {
    ReconcileConfig {
        interval: Duration::from_secs(300),
        stuck: Duration::ZERO,
        orphan_retention: Duration::ZERO,
        tombstone_retention: Duration::from_secs(24 * 3600),
    }
}

async fn billing() -> Env {
    let env = Env::new().await;
    env.run(create_db("billing"), "CREATE DATABASE billing")
        .await;
    env.run(create_table("orders"), "CREATE TABLE orders (id INT)")
        .await;
    env
}

#[tokio::test]
async fn stuck_jobs_are_finished_or_rolled_back_once_old_enough() {
    let env = billing().await;
    env.crash(
        DdlStep::Applied,
        create_table("items"),
        "CREATE TABLE items (id INT)",
    )
    .await;
    env.crash(
        DdlStep::Prepared,
        alter("orders"),
        "ALTER TABLE orders ADD c INT",
    )
    .await;

    // Too young: left alone.
    let young = ReconcileConfig {
        stuck: Duration::from_secs(3600),
        ..now_cfg()
    };
    let r = env.reconciler(young).pass(env.tenant).await.unwrap();
    assert_eq!(r.jobs_waiting, 2);
    assert!(r.resolved.is_empty());
    // A job's schema busy with DDL: left alone too, whatever its age.
    env.exec.set_busy(env.schema(1), true);
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert_eq!(r.jobs_waiting, 2);
    // Neither held database was compared, so nothing was adopted.
    assert_eq!(r.adopted, 0);
    env.exec.set_busy(env.schema(1), false);

    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    let mut labels: Vec<&str> = r.resolved.iter().map(|(_, r)| r.label()).collect();
    labels.sort_unstable();
    assert_eq!(labels, ["finished", "rolled_back"]);
    assert_eq!(env.live("items").unwrap().state, ObjectState::Active);
    assert_eq!(env.live("orders").unwrap().pending_job_id, None);
    assert_eq!(r.adopted, 0, "items finished, not adopted");
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert!(
        env.snapshot()
            .settings
            .iter()
            .all(|s| !s.key.starts_with("sprig.ddl."))
    );
}

#[tokio::test]
async fn missing_and_outside_objects() {
    let env = billing().await;
    let s = env.schema(1);
    // A table missing from the schema: no alert (tables live in the
    // storage engine, not in the schema), and the row stays.
    env.exec.drop_object(&s, ObjectKind::Table, "orders");
    // Created outside SprigDB: adopted, internal objects ignored.
    for name in ["legacy", "__sprig_dtx"] {
        env.exec.create_object(
            &s,
            PhysicalObject {
                kind: ObjectKind::Table,
                name: name.to_owned(),
                parent: None,
            },
        );
    }
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert!(r.objects_missing.is_empty(), "{:?}", r.objects_missing);
    assert_eq!(r.adopted, 1);
    assert!(env.live("orders").is_some());
    assert_eq!(env.live("legacy").unwrap().state, ObjectState::Active);
    assert!(env.live("__sprig_dtx").is_none());

    // A database whose schema is gone: an alert.
    env.run(create_db("crm"), "CREATE DATABASE crm").await;
    let crm = env.schema(2);
    env.exec
        .execute(&sprig_catalog::ddl::drop_schema(crm))
        .await
        .unwrap();
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert_eq!(r.schemas_missing, [crm]);
    assert_eq!(r.adopted, 0, "adopted once only");
}

#[tokio::test]
async fn orphans_are_quarantined_then_dropped_when_empty() {
    let env = billing().await;
    let empty = SchemaName::shard(env.tenant, DbId(77), GroupId(7), ShardId(7));
    let full = SchemaName::shard(env.tenant, DbId(78), GroupId(8), ShardId(8));
    env.exec.create_schema(empty);
    env.exec.create_schema(full);
    env.exec.create_object(
        &full,
        PhysicalObject {
            kind: ObjectKind::Table,
            name: "data".to_owned(),
            parent: None,
        },
    );
    // Another tenant's schema is never ours.
    let other = SchemaName::shard(TenantId(env.tenant.0 + 1), DbId(1), GroupId(1), ShardId(1));
    env.exec.create_schema(other);

    let week = ReconcileConfig {
        orphan_retention: Duration::from_secs(7 * 86_400),
        ..now_cfg()
    };
    // Groups 7 and 8 have no shard maps.
    let no_maps: Arc<dyn GroupMaps> = Arc::new(FixedGroups(Ok(BTreeSet::new())));
    let rec = env.reconciler(week).with_group_maps(Arc::clone(&no_maps));
    let r = rec.pass(env.tenant).await.unwrap();
    assert_eq!(r.orphans, [empty, full]);
    assert!(r.orphans_dropped.is_empty(), "quarantined first");
    // Past the quarantine (retention zero): the empty one goes.
    let rec = env.reconciler(now_cfg()).with_group_maps(no_maps);
    rec.pass(env.tenant).await.unwrap();
    let r = rec.pass(env.tenant).await.unwrap();
    assert_eq!(r.orphans_dropped, [empty]);
    assert!(!env.exec.has_schema(&empty));
    assert!(env.exec.has_schema(&full));
    assert!(env.exec.has_schema(&other));
}

#[tokio::test]
async fn a_dropped_databases_schema_is_dropped() {
    let env = billing().await;
    env.run(
        DdlStatement::DropDatabase {
            name: "billing".to_owned(),
            if_exists: false,
        },
        "DROP DATABASE billing",
    )
    .await;
    // Recreated behind SprigDB's back (or a drop that never finished).
    let s = env.schema(1);
    env.exec.create_schema(s);
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert_eq!(r.dropped_schemas, [s]);
    assert!(
        r.orphans.is_empty(),
        "a tombstone's schema is not an orphan"
    );
    assert!(!env.exec.has_schema(&s));
}

#[tokio::test]
async fn tombstones_are_purged_after_the_retention() {
    let env = billing().await;
    env.run(
        DdlStatement::DropObjects {
            kind: ObjectKind::Table,
            names: vec![ObjectName::bare("orders")],
            if_exists: false,
        },
        "DROP TABLE orders",
    )
    .await;
    let dropped = env.snapshot().objects.len();
    assert_eq!(dropped, 1);
    let rec = env.reconciler(now_cfg());
    // Committed just now: kept.
    let r = rec.pass(env.tenant).await.unwrap();
    assert!(r.purged.is_none());
    assert_eq!(env.snapshot().objects.len(), 1);
    // The version row was last written 25 hours ago: purged.
    env.v
        .backend()
        .set_version_time(
            env.tenant,
            SystemTime::now() - Duration::from_secs(25 * 3600),
        )
        .unwrap();
    let r = rec.pass(env.tenant).await.unwrap();
    let (up_to, report) = r.purged.unwrap();
    assert_eq!(up_to, env.snapshot().versions.catalog);
    assert_eq!(report.objects, 1);
    assert!(env.snapshot().objects.is_empty());
    assert_eq!(env.snapshot().versions.purged, up_to);
    // Nothing new: no second purge.
    assert!(rec.pass(env.tenant).await.unwrap().purged.is_none());
}

#[tokio::test]
async fn clamped_values_are_counted() {
    let env = billing().await;
    // A tenant value above the key's hard maximum: read clamped.
    let mut c = env
        .v
        .change(env.tenant, VersionKind::Catalog)
        .await
        .unwrap();
    let v = c.version();
    c.tx().put_setting(SettingRow {
        scope: SettingScope::Tenant,
        key: "catalog.ddl_wait_ms".to_owned(),
        value: Some(serde_json::json!(99_000_000)),
        bounds: None,
        set_by: "system".to_owned(),
        set_at: SystemTime::now(),
        version: v,
    });
    c.commit().await.unwrap();
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert_eq!(r.clamped.get("tenant"), Some(&1));
}

#[tokio::test]
async fn the_loop_lists_active_tenants_here_and_paces_itself() {
    let env = billing().await;
    let rec = env.reconciler(now_cfg());
    let store = MemStore::new(Tier::Dc(dc()));
    let cx = LoopCx::new(
        Arc::new(store.clone()),
        Arc::new(store.with_tier(Tier::Global)),
        None,
        Arc::new(SystemClock),
        sprig_common::CancellationToken::new(),
        tokio::sync::watch::channel(Arc::new(crate::settings::ControlSettings::default())).1,
    );
    assert_eq!(rec.all_keys(&cx).await.unwrap(), [env.tenant]);
    assert_eq!(
        rec.reconcile(&cx, &env.tenant).await.unwrap(),
        Outcome::RequeueAfter(Duration::from_secs(300))
    );
    // Asked again at once: waits out the rest of the interval.
    match rec.reconcile(&cx, &env.tenant).await.unwrap() {
        Outcome::RequeueAfter(d) => {
            assert!(d <= Duration::from_secs(300) && d > Duration::from_secs(290));
        }
        other => panic!("{other:?}"),
    }
    // A tenant being deleted is reconciled too (its leftovers go); one
    // that failed isn't.
    env.dir
        .update(env.tenant, |e| {
            e.state = TenantState::Deleting;
            Ok(true)
        })
        .await
        .unwrap();
    assert_eq!(rec.all_keys(&cx).await.unwrap(), [env.tenant]);
    env.dir
        .update(env.tenant, |e| {
            e.state = TenantState::Failed;
            Ok(true)
        })
        .await
        .unwrap();
    assert!(rec.all_keys(&cx).await.unwrap().is_empty());
}

/// Stuck-state handling for a tenant being deleted (a tenant once stayed
/// `deleting` with a stuck `CREATE DATABASE` and a database nobody could
/// log in to drop): the stuck job is resolved,
/// then every database left is dropped through the DDL path, so cleanup
/// can finish.
#[tokio::test]
async fn a_deleting_tenants_stuck_job_and_databases_go() {
    let env = billing().await;
    env.crash(
        DdlStep::Prepared,
        create_db("leaks"),
        "CREATE DATABASE leaks",
    )
    .await;
    env.dir
        .update(env.tenant, |e| {
            e.state = TenantState::Deleting;
            Ok(true)
        })
        .await
        .unwrap();
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert_eq!(r.resolved.len(), 1, "{r:?}");
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert!(r.deleted_databases.contains(&"billing".to_owned()), "{r:?}");
    assert!(
        env.snapshot()
            .databases
            .iter()
            .all(|d| d.state == DbState::Dropped),
        "every database dropped"
    );
    // A second pass has nothing left to do.
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert!(r.deleted_databases.is_empty() && r.errors.is_empty());
}

/// An object left `creating` with no job behind it (an
/// inherited instance whose creation a crash or the deletion cut short)
/// held its database for ever, and the tenant stayed `deleting`. For a
/// deleted tenant only a live job holds a database.
#[tokio::test]
async fn an_orphan_creating_object_doesnt_hold_a_deleted_tenants_database() {
    let env = billing().await;
    let mut orphan = env.live("orders").expect("orders");
    orphan.state = ObjectState::Creating;
    let mut c = env
        .v
        .change(env.tenant, VersionKind::Catalog)
        .await
        .unwrap();
    c.tx().put_object(orphan);
    c.commit().await.unwrap();
    // An active tenant's pass leaves the database alone (it is held).
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert!(r.deleted_databases.is_empty());
    env.dir
        .update(env.tenant, |e| {
            e.state = TenantState::Deleting;
            Ok(true)
        })
        .await
        .unwrap();
    let r = env.reconciler(now_cfg()).pass(env.tenant).await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(r.deleted_databases, ["billing".to_owned()], "{r:?}");
    assert!(
        env.snapshot()
            .databases
            .iter()
            .all(|d| d.state == DbState::Dropped)
    );
}

/// Group maps from a fixed answer.
struct FixedGroups(std::result::Result<BTreeSet<GroupId>, ()>);

#[async_trait::async_trait]
impl GroupMaps for FixedGroups {
    async fn groups(&self, _tenant: TenantId) -> Result<BTreeSet<GroupId>> {
        self.0
            .clone()
            .map_err(|()| SprigError::internal("etcd unreachable"))
    }
}

/// Group maps that also name the grouped tables.
struct GroupedTables(BTreeSet<sprig_common::ids::ObjectId>);

#[async_trait::async_trait]
impl GroupMaps for GroupedTables {
    async fn groups(&self, _tenant: TenantId) -> Result<BTreeSet<GroupId>> {
        Ok([GroupId(9)].into())
    }
    async fn grouped(
        &self,
        _tenant: TenantId,
    ) -> Result<Option<BTreeSet<sprig_common::ids::ObjectId>>> {
        Ok(Some(self.0.clone()))
    }
}

/// A table moved into a table group lives in the group's shard schemas
/// (perhaps on another cluster), not the database's default shard: no
/// `object_missing` for it. Tables are never compared with the schema any
/// more (they live in the storage engine), so neither is any other table.
#[tokio::test]
async fn grouped_tables_are_not_missing_from_the_default_shard() {
    let env = billing().await;
    let s = env.schema(1);
    env.exec.drop_object(&s, ObjectKind::Table, "orders");
    let orders = env.live("orders").unwrap().object_id;
    let rec = env
        .reconciler(now_cfg())
        .with_group_maps(Arc::new(GroupedTables([orders].into())));
    let r = rec.pass(env.tenant).await.unwrap();
    assert!(r.objects_missing.is_empty(), "{:?}", r.objects_missing);
    // Without the membership: still no alert, it is a table.
    let rec = env
        .reconciler(now_cfg())
        .with_group_maps(Arc::new(GroupedTables(BTreeSet::new())));
    let r = rec.pass(env.tenant).await.unwrap();
    assert!(r.objects_missing.is_empty(), "{:?}", r.objects_missing);
}

/// A split's new shard schemas start empty, and a retired
/// source waits for the mover to drop it. Shard schemas of a group with a
/// shard map are never orphans, and when the maps can't be read (or no
/// source is set) no group's shard schema is.
#[tokio::test]
async fn shard_schemas_of_mapped_groups_are_never_orphans() {
    let env = billing().await;
    let child = SchemaName::shard(env.tenant, DbId(1), GroupId(9), ShardId(5));
    let retired = SchemaName::shard(env.tenant, DbId(1), GroupId(9), ShardId(2));
    let stray = SchemaName::shard(env.tenant, DbId(1), GroupId(11), ShardId(1));
    for s in [child, retired, stray] {
        env.exec.create_schema(s);
    }
    let mapped: Arc<dyn GroupMaps> = Arc::new(FixedGroups(Ok([GroupId(9)].into())));
    let rec = env.reconciler(now_cfg()).with_group_maps(mapped);
    // Quarantined on the first pass, dropped (empty) on the second.
    for _ in 0..2 {
        let r = rec.pass(env.tenant).await.unwrap();
        assert_eq!(r.orphans, [stray]);
    }
    assert!(rec.pass(env.tenant).await.unwrap().orphans.is_empty());
    assert!(env.exec.has_schema(&child) && env.exec.has_schema(&retired));
    assert!(
        !env.exec.has_schema(&stray),
        "an unmapped group's empty schema still goes"
    );
    // Maps unreadable: nothing of a group is an orphan.
    env.exec.create_schema(stray);
    let down: Arc<dyn GroupMaps> = Arc::new(FixedGroups(Err(())));
    let rec = env.reconciler(now_cfg()).with_group_maps(down);
    for _ in 0..3 {
        let r = rec.pass(env.tenant).await.unwrap();
        assert!(r.orphans.is_empty(), "{:?}", r.orphans);
    }
    // No source at all: the same.
    let rec = env.reconciler(now_cfg());
    for _ in 0..3 {
        assert!(rec.pass(env.tenant).await.unwrap().orphans.is_empty());
    }
    assert!(env.exec.has_schema(&child) && env.exec.has_schema(&stray));
}

/// Whether a gateway process has ended, as the test says.
#[derive(Default)]
struct Ended(std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl sprig_catalog::ddl::OwnerCheck for Ended {
    async fn gone(&self, owner: &str, _age: Duration) -> bool {
        owner.starts_with("gateway:") && self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A gateway that crashed in the middle
/// of a DDL statement left its job, and with it the table, for
/// `catalog.stuck_state_minutes` unless another DDL on the same table came
/// and resolved it. The reconciler now asks the gateways' process keys: a
/// job whose gateway process has ended is resolved at its next look, and a
/// tenant with a young gateway job is looked at again after `JOB_RECHECK`,
/// not after the full interval.
#[tokio::test]
async fn a_job_whose_gateway_process_ended_goes_before_the_stuck_age() {
    use std::sync::atomic::Ordering;
    let env = billing().await;
    // A gateway's engine (its jobs name its process) dies after phase 1.
    let f: DdlFailpoint = Arc::new(|_, s| {
        if s == DdlStep::Prepared {
            Err(SprigError::internal("injected crash"))
        } else {
            Ok(())
        }
    });
    assert!(
        env.engine()
            .with_owner("gateway:mum1", None)
            .with_failpoint(f)
            .execute(
                &env.req(alter("orders"), "ALTER TABLE orders ADD c INT"),
                &*env.exec
            )
            .await
            .is_err()
    );
    let cfg = ReconcileConfig {
        stuck: Duration::from_secs(15 * 60),
        ..now_cfg()
    };
    // Without an owner check the job waits for the stuck age.
    let r = env.reconciler(cfg).pass(env.tenant).await.unwrap();
    assert_eq!((r.jobs_waiting, r.resolved.len()), (1, 0), "{r:?}");
    assert_eq!(r.gateway_jobs_waiting, 1);

    // With the process keys, while the gateway still runs: left alone,
    // and looked at again after JOB_RECHECK, not the full interval.
    let ended = Arc::new(Ended::default());
    let rec = env
        .reconciler(cfg)
        .with_owners(Arc::clone(&ended) as Arc<dyn sprig_catalog::ddl::OwnerCheck>);
    let store = MemStore::new(Tier::Dc(dc()));
    let cx = LoopCx::new(
        Arc::new(store.clone()),
        Arc::new(store.with_tier(Tier::Global)),
        None,
        Arc::new(SystemClock),
        sprig_common::CancellationToken::new(),
        tokio::sync::watch::channel(Arc::new(crate::settings::ControlSettings::default())).1,
    );
    assert_eq!(
        rec.reconcile(&cx, &env.tenant).await.unwrap(),
        Outcome::RequeueAfter(JOB_RECHECK)
    );
    assert!(env.live("orders").unwrap().pending_job_id.is_some());

    // The gateway process ends: the next look, inside the full interval,
    // resolves the job (rolled back: the ALTER never ran).
    ended.0.store(true, Ordering::SeqCst);
    match rec.reconcile(&cx, &env.tenant).await.unwrap() {
        Outcome::RequeueAfter(d) => assert!(d > JOB_RECHECK, "back to the interval: {d:?}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(env.live("orders").unwrap().pending_job_id, None);
    assert!(
        env.snapshot()
            .settings
            .iter()
            .all(|s| !s.key.starts_with("sprig.ddl.")),
        "the intent is gone"
    );
    // A job of the controller's own engine is never taken this way.
    env.crash(
        DdlStep::Prepared,
        alter("orders"),
        "ALTER TABLE orders ADD d INT",
    )
    .await;
    let r = rec.pass(env.tenant).await.unwrap();
    assert_eq!((r.jobs_waiting, r.gateway_jobs_waiting), (1, 0), "{r:?}");
}

/// A tenant placed with no MariaDB cluster: the engine applies a
/// statement's physical side only once it is published, so a stuck
/// creation or alteration is rolled back and a drop rolls forward, with
/// no cluster to ask (the executor of `engine-only` tenants).
#[tokio::test]
async fn an_engine_only_tenants_stuck_jobs_are_resolved_without_a_cluster() {
    let env = billing().await;
    env.crash(
        DdlStep::Applied,
        create_db("sales"),
        "CREATE DATABASE sales",
    )
    .await;
    env.crash(
        DdlStep::Applied,
        create_table("items"),
        "CREATE TABLE items (id INT)",
    )
    .await;
    env.crash(
        DdlStep::Applied,
        alter("orders"),
        "ALTER TABLE orders ADD c INT",
    )
    .await;
    let rec = CatalogReconciler::new(
        env.engine(),
        env.dir.clone(),
        Arc::new(FixedExecutor(Arc::new(EngineOnlyExecutor))),
        Arc::new(LogDecisions),
        dc(),
        None,
        Arc::new(SystemClock),
    )
    .with_config(now_cfg());
    let r = rec.pass(env.tenant).await.unwrap();
    let labels: Vec<&str> = r.resolved.iter().map(|(_, r)| r.label()).collect();
    assert_eq!(labels, ["rolled_back"; 3], "{:?}", r.resolved);
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert!(env.live("items").is_none());
    assert_eq!(env.live("orders").unwrap().pending_job_id, None);
    assert!(
        env.snapshot()
            .databases
            .iter()
            .all(|d| d.name != "sales" || d.state == DbState::Dropped),
        "the half-made database is gone"
    );
    // A drop cut off after its physical step rolls forward.
    env.crash(
        DdlStep::Applied,
        DdlStatement::DropObjects {
            kind: ObjectKind::Table,
            names: vec![ObjectName::bare("orders")],
            if_exists: false,
        },
        "DROP TABLE orders",
    )
    .await;
    let r = rec.pass(env.tenant).await.unwrap();
    let labels: Vec<&str> = r.resolved.iter().map(|(_, r)| r.label()).collect();
    assert_eq!(labels, ["rolled_forward"], "{:?}", r.resolved);
    assert!(env.live("orders").is_none());
    assert!(
        env.snapshot()
            .settings
            .iter()
            .all(|s| !s.key.starts_with("sprig.ddl."))
    );
}
