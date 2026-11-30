//! The `inherit` loop (materialized copies), on the DC
//! leader, every second:
//!
//! ```text
//! each active feed subscription of kind `inherit` (inherit:f<root>, one per
//!   tenant of a tree that has copies or cross-tenant shares)
//!   without a live `inherit_copy` job for that root → submit one
//!   (spec: root); a job whose worker died is requeued by dispatch, and a
//!   failed one is replaced here, so each tree has one copy worker
//! ```
//!
//! Like logic jobs, the job carries its tree in the spec, not in
//! `tenant_id`, so a long-running worker doesn't count as a tenant's
//! running job for dispatch's per-tenant rules.

use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use serde_json::json;
use sprig_catalog::pool_wait::Bounded as _;
use sprig_common::Result;
use sprig_feed::subs::Subscription;
use sprig_inherit::subs::{JOB_KIND, KIND, root_of};
use sprig_meta::{ListOpts, Record};

use crate::dispatch::{JobClass, NewJob, list_jobs, submit};
use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler};

/// The loop's one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InheritTick;

impl fmt::Display for InheritTick {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("tick")
    }
}

/// See the module docs.
#[derive(Debug, Default)]
pub struct InheritLoop;

/// The trees that want a copy worker, from the subscriptions' names.
#[must_use]
pub fn wanted(subs: &[Subscription]) -> Vec<u64> {
    let mut out: Vec<u64> = subs
        .iter()
        .filter(|s| s.kind == KIND && s.state == "active")
        .filter_map(|s| root_of(&s.name).map(|r| r.0))
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

#[async_trait::async_trait]
impl Reconciler for InheritLoop {
    type Key = InheritTick;

    fn name(&self) -> &'static str {
        "inherit"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn keys_for(&self, _ev: &MetaEvent) -> Vec<InheritTick> {
        Vec::new()
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<InheritTick>> {
        Ok(vec![InheritTick])
    }

    async fn reconcile(&self, cx: &LoopCx, _key: &InheritTick) -> Result<Outcome> {
        let live: HashSet<u64> = list_jobs(cx.dc.as_ref())
            .await?
            .iter()
            .map(crate::dispatch::StoredJob::job)
            .filter(|j| !j.state.is_final() && j.kind == JOB_KIND)
            .filter_map(|j| j.spec["root"].as_u64())
            .collect();
        let prefix = cx.dc.tier().key("feed/subs/")?;
        let page = cx
            .dc
            .list(
                &prefix,
                ListOpts {
                    limit: 10_000,
                    ..ListOpts::default()
                },
            )
            .await?;
        let subs: Vec<Subscription> = page
            .kvs
            .iter()
            .filter_map(|kv| Record::<Subscription>::decode(&kv.value).ok())
            .map(|r| r.body)
            .collect();
        let l = cx.leader()?;
        for root in wanted(&subs) {
            if live.contains(&root) {
                continue;
            }
            let id = submit(
                l,
                cx.clock.as_ref(),
                NewJob {
                    kind: JOB_KIND.into(),
                    class: JobClass::Other,
                    tenant_id: None,
                    clusters: Vec::new(),
                    priority: 0,
                    cause: "inherit".into(),
                    zone: None,
                    spec: json!({ "root": root }),
                },
            )
            .await?;
            tracing::info!(root, job = %id, "copy worker job submitted");
        }
        Ok(Outcome::RequeueAfter(Duration::from_secs(1)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_common::ids::TenantId;

    fn sub(t: u64, name: &str, kind: &str) -> Subscription {
        Subscription {
            tenant: TenantId(t),
            name: name.into(),
            kind: kind.into(),
            ordering: "merged".into(),
            owner_ref: None,
            state: "active".into(),
            created_at_ms: 0,
        }
    }

    #[test]
    fn one_job_per_tree() {
        let subs = vec![
            sub(1, "inherit:f1", "inherit"),
            sub(2, "inherit:f1", "inherit"),
            sub(9, "inherit:f9", "inherit"),
            sub(3, "logic:b4", "logic"),
        ];
        assert_eq!(wanted(&subs), vec![1, 9]);
    }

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
