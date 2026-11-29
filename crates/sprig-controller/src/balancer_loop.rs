//! The balancer on the DC leader: every
//! `balancer.interval_seconds` it builds the fleet view, polls moves in
//! flight, plans, schedules, and keeps the recommendations; it also serves
//! `sprigctl explain placement` and `sprigctl explain decision`.
//!
//! **The fleet view.** A tenant's placement unit is its whole footprint
//! (catalog and every database's shard schema, on the cluster
//! its `shardmaps/<tenant>/0` names), so the view has one unit per tenant,
//! keyed `t<id>/g0/s0`, as the mover moves it. Clusters come
//! from the registry: `active` and `healthy` are placeable, `degraded`
//! takes nothing, `draining` sheds its tenants; capacity is the declared
//! `capacity`; capability flags come from the published profile. Storage,
//! schemas and tables per tenant come from one index-range read of
//! `mysql.innodb_table_stats` (`database_name LIKE 't<id>\_%'`, the
//! table's primary key prefix, never `information_schema`).
//!
//! **Gateway load.** Gateways don't send load reports on port 7400 yet.
//! What they do send is the workload statistics, flushed every `workload.flush_seconds` into each tenant's
//! catalog (its workload stats records: statements, statement microseconds and rows
//! affected per fingerprint, bucket and gateway). Each run reads one
//! aggregate of the tenant's recent buckets from the catalog it already
//! scans (same cluster, same connection): statements per second, busy
//! milliseconds per second and rows written per second, averaged from the
//! oldest bucket read to now. It reads the buckets that start within
//! `balancer.window_minutes` of the newest one (so with the default
//! 60-minute buckets, the current hour), never more than the window plus
//! an hour back. Connections stay unmeasured. A catalog without the
//! workload tables reads as no load.
//!
//! **Moves.** The controller passes a [`MoveExecutor`] over the mover's
//! job records (`sprig_balancer::mover::MoverExecutor` on
//! `sprig_mover::MetaMover`), so `auto` submits `move_shard` jobs that
//! workers (`sprigdb worker`) claim and run; `recommend` and `dry_run`
//! only write decisions. Without an executor (tests), `auto` runs as
//! `recommend`.
//!
//! **Settings** are resolved at DC scope (and cluster scope for the
//! per-cluster keys); each tenant's knobs also read its own catalog rows
//! through [`crate::tenant_scopes`].
//!
//! **Decision retention.** Once a day the loop deletes each active tenant
//! homed here its decision rows older than its `decisions.retention_days`
//! (tenant or global scope), through the decision log's purge.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use mysql_async::prelude::Queryable;
use serde::{Deserialize, Serialize};
use sprig_balancer::decisions::{CatalogDecisionLog, DecisionLog, DecisionRow};
use sprig_balancer::explain::{PlacementExplanation, explain_placement};
use sprig_balancer::model::{
    Capacity, ClusterCaps, ClusterState, ClusterView, FleetView, LoadVector, ShardKey, ShardView,
    TenantView, Timestamp,
};
use sprig_balancer::recommend::{RecommendationBook, RecommendationStore};
use sprig_balancer::settings::{BalancerMode, BalancerSettings, ClusterLimits, GB, TenantKnobs};
use sprig_balancer::{MoveExecutor, PlacementPolicy, PlanReport, Planner, Scheduler};
use sprig_catalog::placement::ShardMap;
use sprig_cluster::health::ClusterHealth;
use sprig_cluster::record::AdminState;
use sprig_cluster::{ClusterRecord, ClusterRegistry};
use sprig_common::ids::{ClusterId, DcId, TenantId};
use sprig_common::time::Clock;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::{ListOpts, MetaStore, Record};
use sprig_settings::{LiveSettings, MemSettings, SettingCtx};
use tokio::sync::Mutex;

use crate::catalogs::ClusterPools;
use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler};
use crate::tree::Directory;

/// What the loop and the Admin API share.
struct Inner {
    planner: Planner,
    scheduler: Scheduler,
    book: RecommendationBook,
    last_view: Option<FleetView>,
    last_report: Option<PlanReport>,
    /// Statements per second per tenant, from the gateways' workload
    /// statistics, as of the last run.
    last_qps: BTreeMap<TenantId, f64>,
}

/// The DC leader's balancer (module docs).
pub struct BalancerLoop {
    dc: DcId,
    registry: ClusterRegistry,
    dc_store: Arc<dyn MetaStore>,
    pools: Arc<dyn ClusterPools>,
    dir: Directory,
    live: Option<LiveSettings>,
    clock: Arc<dyn Clock>,
    exec: Option<Arc<dyn MoveExecutor>>,
    log: Arc<CatalogDecisionLog>,
    recs: RecommendationStore,
    inner: Mutex<Inner>,
    /// Tenants' own catalog rows: a tenant's
    /// `balancer.*` knobs win over its DC's.
    scopes: Option<Arc<crate::tenant_scopes::TenantScopes>>,
    /// `balancer.mode = approve` holds a tenant's moves.
    pub approvals: std::sync::OnceLock<Arc<crate::approvals::ControllerApprovals>>,
    /// When the decision log was last purged.
    last_purge: std::sync::Mutex<Option<std::time::Instant>>,
}

/// How often the decision log is purged.
const PURGE_EVERY: Duration = Duration::from_secs(24 * 3600);

/// `decisions.retention_days` for tenant `t`: its own catalog rows over
/// the etcd scopes.
fn retention_days(
    etcd: &MemSettings<'_>,
    rows: Option<&sprig_settings::TenantSettings>,
    dc: &DcId,
    t: TenantId,
) -> u32 {
    let ctx = SettingCtx::process(dc).for_tenant(t, &[]);
    crate::tenant_scopes::get(
        etcd,
        rows,
        &sprig_balancer::settings::DECISIONS_RETENTION_DAYS,
        &ctx,
    )
}

impl std::fmt::Debug for BalancerLoop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BalancerLoop")
            .field("dc", &self.dc)
            .finish_non_exhaustive()
    }
}

fn secs(clock: &dyn Clock) -> Timestamp {
    clock
        .wall()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl BalancerLoop {
    /// The loop for `dc`. `exec` runs moves; `None` makes `auto` behave
    /// as `recommend`.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dc: DcId,
        registry: ClusterRegistry,
        dc_store: Arc<dyn MetaStore>,
        pools: Arc<dyn ClusterPools>,
        records: Arc<dyn sprig_catalog::RecordStore>,
        dir: Directory,
        live: Option<LiveSettings>,
        clock: Arc<dyn Clock>,
        exec: Option<Arc<dyn MoveExecutor>>,
        actor: String,
    ) -> Self {
        let tier = dc_store.tier().clone();
        Self {
            recs: RecommendationStore::new(Arc::clone(&dc_store), tier),
            log: Arc::new(CatalogDecisionLog::new(records)),
            inner: Mutex::new(Inner {
                planner: Planner::new(BalancerSettings::default()),
                scheduler: Scheduler::new(dc.to_string(), actor),
                book: RecommendationBook::new(),
                last_view: None,
                last_report: None,
                last_qps: BTreeMap::new(),
            }),
            dc,
            registry,
            dc_store,
            pools,
            dir,
            live,
            clock,
            exec,
            scopes: None,
            approvals: std::sync::OnceLock::new(),
            last_purge: std::sync::Mutex::new(None),
        }
    }

    /// The daily retention pass: each active tenant homed here loses its
    /// decisions older than its `decisions.retention_days`. Returns the
    /// rows deleted.
    async fn purge_decisions(&self) -> u64 {
        {
            let mut last = self
                .last_purge
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if last.is_some_and(|t| t.elapsed() < PURGE_EVERY) {
                return 0;
            }
            *last = Some(std::time::Instant::now());
        }
        let Some(live) = &self.live else { return 0 };
        let tenants = match self.dir.list().await {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!(error = %e, "decision retention: tenant list");
                return 0;
            }
        };
        let now_us = self
            .clock
            .wall()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
        let mut deleted = 0;
        for e in tenants.iter().map(crate::tree::StoredEntry::body) {
            if e.home_dc != self.dc || e.state != crate::tree::TenantState::Active {
                continue;
            }
            let t = e.tenant_id;
            let rows = match &self.scopes {
                Some(s) => s.get(t).await,
                None => None,
            };
            let days = retention_days(&live.snapshot(), rows.as_deref(), &self.dc, t);
            match self.log.purge(t, days, now_us).await {
                Ok(n) => deleted += n,
                Err(e) => tracing::debug!(tenant = %t, error = %e, "decision retention"),
            }
        }
        if deleted > 0 {
            tracing::info!(deleted, "decision retention: old decisions deleted");
        }
        deleted
    }

    /// The tenants under `approve` whose planned move is
    /// approved now (their moves run as under `auto` this run).
    async fn approved_moves(
        &self,
        report: &sprig_balancer::plan::PlanReport,
        mode_of: &(dyn Fn(TenantId) -> BalancerMode + Send + Sync),
    ) -> BTreeMap<TenantId, sprig_approvals::Ticket> {
        use sprig_approvals::{Action, Kind, Proposal, Verdict};
        let mut out = BTreeMap::new();
        let Some(a) = self.approvals.get() else {
            return out;
        };
        for m in &report.moves {
            if mode_of(m.tenant) != BalancerMode::Approve {
                continue;
            }
            let policy = a
                .policy(Kind::BalancerMove, Some(m.tenant), None, None, None)
                .await;
            let p = Proposal {
                kind: Kind::BalancerMove,
                subject: a.subject(m.tenant).await,
                target: format!("t{}/cluster", m.tenant),
                action: Action {
                    text: format!(
                        "move tenant {} from cluster {} to {}",
                        m.tenant, m.from, m.to
                    ),
                    machine: serde_json::json!({ "to": m.to.to_string() }),
                },
                evidence: serde_json::json!({
                    "from": m.from.to_string(),
                    "to": m.to.to_string(),
                    "reason": format!("{:?}", m.reason),
                    "gain": m.gain,
                    "value": m.value,
                    "size_bytes": m.size_bytes,
                    "shards": m.shards.len(),
                }),
                score: m.gain.max(0.0),
                summary: format!(
                    "move tenant {} from cluster {} to {} ({:?})",
                    m.tenant, m.from, m.to, m.reason
                ),
                emergency: false,
            };
            if let Verdict::Proceed(t) = a.gate(&p, &policy).await {
                out.insert(m.tenant, t);
            }
        }
        out
    }

    /// The same loop reading tenants' own `balancer.*` rows.
    #[must_use]
    pub fn with_tenant_scopes(mut self, s: Arc<crate::tenant_scopes::TenantScopes>) -> Self {
        self.scopes = Some(s);
        self
    }

    fn settings(&self) -> BalancerSettings {
        match &self.live {
            Some(l) => {
                let snap = l.snapshot();
                let ctx = SettingCtx::process(&self.dc);
                resolve_balancer(&snap, &ctx)
            }
            None => BalancerSettings::default(),
        }
    }

    fn limits(&self, c: &ClusterId) -> ClusterLimits {
        let copy_slots = match &self.live {
            Some(l) => {
                let ctx = SettingCtx {
                    cluster: Some(c),
                    ..SettingCtx::process(&self.dc)
                };
                u32::try_from(l.get(&crate::settings::MAX_COPIES_PER_CLUSTER, &ctx))
                    .unwrap_or(u32::MAX)
            }
            None => {
                u32::try_from(crate::settings::MAX_COPIES_PER_CLUSTER.default).unwrap_or(u32::MAX)
            }
        };
        match &self.live {
            Some(l) => {
                let snap = l.snapshot();
                let ctx = SettingCtx {
                    cluster: Some(c),
                    ..SettingCtx::process(&self.dc)
                };
                resolve_limits(&snap, &ctx, copy_slots)
            }
            None => ClusterLimits {
                copy_slots,
                ..ClusterLimits::default()
            },
        }
    }

    /// Builds the view (module docs).
    ///
    /// # Errors
    /// The stores'; a cluster whose scan fails is marked stale instead.
    pub async fn view(&self) -> Result<FleetView> {
        Ok(self.view_and_qps().await?.0)
    }

    /// The view, and each tenant's statements per second (module docs).
    async fn view_and_qps(&self) -> Result<(FleetView, BTreeMap<TenantId, f64>)> {
        let mut v = FleetView::default();
        let mut qps = BTreeMap::new();
        for sc in self.registry.list().await? {
            let r = sc.body();
            if r.dc_id != self.dc {
                continue;
            }
            v.add_cluster(cluster_view(r, self.limits(&r.cluster_id)));
        }
        // One unit per tenant homed here: its catalog's cluster.
        let prefix = self.dc_store.tier().key("shardmaps/")?;
        let mut opts = ListOpts::default();
        let mut units: Vec<(TenantId, ClusterId)> = Vec::new();
        loop {
            let page = self.dc_store.list(&prefix, opts.clone()).await?;
            for kv in &page.kvs {
                if !kv.key.as_str().ends_with("/0") {
                    continue;
                }
                if let Ok(m) = Record::<ShardMap>::decode(&kv.value)
                    && let Some(c) = m.body.catalog_cluster()
                {
                    units.push((m.body.tenant_id, c.clone()));
                }
            }
            if !page.more {
                break;
            }
            opts.at = Some(page.revision);
            opts.after = page.kvs.last().map(|kv| kv.key.clone());
        }
        // A pin names where its tenant is: one an operator's move left
        // behind follows it.
        let placements: BTreeMap<TenantId, ClusterId> = units.iter().cloned().collect();
        if let Err(e) = self.follow_pins(&placements).await {
            tracing::warn!(error = %e, "pins not brought up to date");
        }
        let mut by_cluster: BTreeMap<ClusterId, Vec<TenantId>> = BTreeMap::new();
        for (t, c) in units {
            by_cluster.entry(c).or_default().push(t);
        }
        for (c, tenants) in by_cluster {
            // Tenants placed with no MariaDB cluster have nothing there to
            // measure.
            if c.as_str() == crate::tenants::ENGINE_ONLY_CLUSTER {
                continue;
            }
            let scan = tokio::time::timeout(CALL_TIMEOUT, self.scan(&c, &tenants));
            let sizes = match scan
                .await
                .unwrap_or_else(|_| Err(timed_out("storage scan")))
            {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!(cluster = %c, error = %e, "balancer storage scan failed");
                    if let Some(cv) = v.clusters.get_mut(&c) {
                        cv.probe_stale = true;
                    }
                    BTreeMap::new()
                }
            };
            for t in tenants {
                let (load, q) = sizes.get(&t).copied().unwrap_or((
                    LoadVector {
                        schemas: 1.0,
                        ..LoadVector::default()
                    },
                    0.0,
                ));
                qps.insert(t, q);
                let mut tv = TenantView::new(t);
                tv.knobs = self.tenant_knobs(t);
                v.tenants.insert(t, tv);
                v.add_shard(ShardView::new(ShardKey::new(t.0, 0, 0), c.clone(), load));
            }
        }
        // Residency: each tenant's allowed DCs. No view without them (a
        // plan that ignored residency could place a copy outside).
        for (t, a) in crate::residency::allowed_map(&**self.dir.store()).await? {
            if let Some(tv) = v.tenants.get_mut(&t) {
                tv.allowed_dcs = Some(a);
            }
        }
        // Operator pins: a pinned tenant is never a candidate. No view
        // without them (a plan that ignored pins could move one).
        sprig_balancer::pins::apply_pins(
            &mut v,
            &sprig_balancer::pins::PinStore::new(Arc::clone(&self.dc_store))
                .list()
                .await?,
        );
        // A tenant with table groups doesn't move whole (the mover
        // refuses it with 39472). Its shards move one by one,
        // so the tenant-level plan leaves it where it is.
        for t in sharded_tenants(&*self.dc_store).await? {
            if let Some(tv) = v.tenants.get_mut(&t) {
                tv.pinned = true;
            }
        }
        Ok((v, qps))
    }

    /// Re-points pins at their tenants' clusters once no move of the
    /// tenant is in flight before its commit (`sprig_balancer::pins`
    /// module docs); each is a `shard.pin` decision.
    async fn follow_pins(&self, placements: &BTreeMap<TenantId, ClusterId>) -> Result<()> {
        let store = sprig_balancer::pins::PinStore::new(Arc::clone(&self.dc_store));
        let pins = store.list().await?;
        if pins.is_empty() {
            return Ok(());
        }
        let moving: std::collections::BTreeSet<TenantId> =
            sprig_mover::JobStore::new(Arc::clone(&self.dc_store), Arc::clone(&self.clock))
                .all()
                .await?
                .into_iter()
                .map(|(r, _)| r)
                .filter(|r| !r.state.is_terminal() && !r.state.is_committed())
                .map(|r| r.tenant_id)
                .collect();
        for p in sprig_balancer::pins::follow_moves(&pins, placements, &moving) {
            let was = pins.get(&p.tenant_id).map(|o| o.cluster.clone());
            store.pin(&p).await?;
            tracing::info!(tenant = %p.tenant_id, from = ?was, to = %p.cluster,
                "pin follows its tenant");
            let d = sprig_balancer::decisions::NewDecision {
                decided_at_us: i64::try_from(secs(&*self.clock)).unwrap_or(0) * 1_000_000,
                component: "balancer".to_owned(),
                kind: "shard.pin".to_owned(),
                subject_type: "shard".to_owned(),
                subject_id: format!("t{}/g0/s0", p.tenant_id),
                mode: sprig_balancer::decisions::Mode::Operator,
                outcome: sprig_balancer::decisions::Outcome::Succeeded,
                reason_code: "pin_follows_tenant".to_owned(),
                summary: format!(
                    "the pin of t{} moved from {} to {}, where the tenant is now \
                     (an operator's move committed or rolled back)",
                    p.tenant_id,
                    was.as_ref().map_or("-".to_owned(), ToString::to_string),
                    p.cluster
                ),
                evidence: serde_json::json!({
                    "from": was.map(|c| c.to_string()),
                    "to": p.cluster.to_string(),
                    "pinned_by": p.pinned_by,
                }),
                alternatives: None,
                job_id: None,
                parent_id: None,
                actor: p.pinned_by.clone(),
                dc_id: self.dc.to_string(),
            };
            if let Err(e) = BoundedLog(Arc::clone(&self.log))
                .record(p.tenant_id, &d)
                .await
            {
                tracing::warn!(tenant = %p.tenant_id, error = %e, "pin decision not written");
            }
        }
        Ok(())
    }

    fn tenant_knobs(&self, t: TenantId) -> TenantKnobs {
        match &self.live {
            Some(l) => {
                let snap = l.snapshot();
                let ctx = SettingCtx::process(&self.dc).for_tenant(t, &[]);
                // The tenant's own rows, as cached (read in the
                // background when missing or stale).
                let rows = self.scopes.as_ref().and_then(|s| s.cached(t));
                TenantKnobs::resolve_with(&snap, rows.as_deref(), &ctx)
            }
            None => TenantKnobs::default(),
        }
    }

    /// Bytes, tables and schemas of each tenant on `c`, with its gateway
    /// load (module docs) and statements per second.
    async fn scan(
        &self,
        c: &ClusterId,
        tenants: &[TenantId],
    ) -> Result<BTreeMap<TenantId, (LoadVector, f64)>> {
        let pool = self.pools.writer(c).await?;
        let mut conn = crate::catalogs::acquire(&pool, "balancer storage scan").await?;
        let page = sprig_balancer::load::page_size(&mut conn).await?;
        let now = secs(&*self.clock);
        let window = self.settings().window.as_secs();
        let since = now.saturating_sub(window + 3600);
        let mut out = BTreeMap::new();
        for t in tenants {
            let row: Option<(u64, u64, u64)> = conn
                .exec_first(
                    "SELECT COUNT(DISTINCT database_name), COUNT(*), \
                     CAST(COALESCE(SUM(clustered_index_size + sum_of_other_index_sizes), 0) \
                     AS UNSIGNED) FROM mysql.innodb_table_stats WHERE database_name LIKE ?",
                    (format!("t{t}\\_%"),),
                )
                .await
                .map_err(scan_err)?;
            let (schemas, tables, pages) = row.unwrap_or((0, 0, 0));
            let g = gateway_load(*t, since, window, now).await;
            #[allow(clippy::cast_precision_loss)]
            out.insert(
                *t,
                (
                    LoadVector {
                        storage_bytes: (pages * page) as f64,
                        schemas: schemas.max(1) as f64,
                        tables: tables as f64,
                        busy_ms_per_sec: g.busy_ms_per_sec,
                        write_rows_per_sec: g.write_rows_per_sec,
                        ..LoadVector::default()
                    },
                    g.statements_per_sec,
                ),
            );
        }
        Ok(out)
    }

    /// One planning run.
    ///
    /// # Errors
    /// Building the view.
    pub async fn run_once(&self) -> Result<PlanReport> {
        let now = secs(&*self.clock);
        let settings = self.settings();
        let (mut view, qps) = self.view_and_qps().await?;
        let mut g = self.inner.lock().await;
        g.last_qps = qps;
        if g.planner.settings != settings {
            let mut p = Planner::new(settings.clone());
            p.avoid_move_back = g.planner.avoid_move_back;
            g.planner = p;
        }
        let no_mover = sprig_balancer::schedule::NoMover;
        let exec: &dyn MoveExecutor = self.exec.as_deref().unwrap_or(&no_mover);
        let log = BoundedLog(Arc::clone(&self.log));
        g.scheduler.poll(&view, exec, &log, now).await;
        g.scheduler.annotate(&mut view, now);
        let report = g.planner.rebalance(&view, now);
        let has_mover = self.exec.is_some();
        let dc_mode = settings.mode;
        let knobs: BTreeMap<TenantId, BalancerMode> = view
            .tenants
            .iter()
            .map(|(t, v)| (*t, v.knobs.mode))
            .collect();
        let base = move |t: TenantId| {
            let m = match (dc_mode, knobs.get(&t).copied().unwrap_or(dc_mode)) {
                (BalancerMode::Off, _) | (_, BalancerMode::Off) => BalancerMode::Off,
                (_, m) => m,
            };
            if m == BalancerMode::Auto && !has_mover {
                BalancerMode::Recommend
            } else {
                m
            }
        };
        let approved = self.approved_moves(&report, &base).await;
        let approved_now = approved.clone();
        let mode_of = move |t: TenantId| match base(t) {
            BalancerMode::Approve if approved.contains_key(&t) && has_mover => BalancerMode::Auto,
            m => m,
        };
        if dc_mode != BalancerMode::Off {
            let max = settings.max_concurrent_moves_per_dc as usize;
            let scheduled = g
                .scheduler
                .schedule(&report, &view, &mode_of, max, exec, &log, now)
                .await;
            // An approved tenant's item is applied once its
            // move is submitted; until then the next run re-enters it.
            if let Some(a) = self.approvals.get() {
                for (t, ticket) in &approved_now {
                    if let Some(s) = scheduled
                        .iter()
                        .find(|s| s.planned.tenant == *t && s.ticket.is_some())
                    {
                        a.finished(ticket, true, &format!("move to {} submitted", s.planned.to))
                            .await;
                    }
                }
            }
        }
        let changes = g.book.observe(&view, &report, now);
        if let Err(e) = self.recs.apply(&changes).await {
            tracing::warn!(error = %e, "recommendations not written");
        }
        for (k, n) in g.book.counts() {
            #[allow(clippy::cast_precision_loss)]
            metrics::gauge!("sprig_balancer_recommendations", "kind" => k.as_str()).set(n as f64);
        }
        for (c, f) in &report.fullness {
            metrics::gauge!("sprig_balancer_cluster_full_ratio", "cluster" => c.to_string(),
                "dimension" => f.bottleneck.to_string())
            .set(f.value);
        }
        for (c, l) in view.loads() {
            metrics::gauge!("sprig_balancer_shard_schemas", "cluster" => c.to_string())
                .set(l.schemas);
        }
        metrics::gauge!("sprig_balancer_constraint_violations").set(0.0);
        tracing::info!(dc = %self.dc, clusters = view.clusters.len(), units = view.shards.len(),
            spread = report.spread, trigger = ?report.trigger, moves = report.moves.len(),
            notes = report.notes.len(), "balancer run");
        g.last_view = Some(view);
        g.last_report = Some(report.clone());
        Ok(report)
    }

    /// How full each cluster was in the last run, 0 to 1, with its
    /// bottleneck dimension: `(cluster, dimension, value)`.
    pub async fn fullness(&self) -> Vec<(String, String, f64)> {
        let g = self.inner.lock().await;
        g.last_report
            .as_ref()
            .map(|r| {
                r.fullness
                    .iter()
                    .map(|(c, f)| (c.to_string(), f.bottleneck.to_string(), f.value))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The tenant's storage in the last fleet view (for the
    /// `migration.auto_size_limit_gb` guard); `None` before a run or for a
    /// tenant not homed here.
    pub async fn tenant_storage_bytes(&self, t: TenantId) -> Option<f64> {
        let g = self.inner.lock().await;
        let v = g.last_view.as_ref()?;
        let total: f64 = v
            .shards
            .values()
            .filter(|s| s.key.tenant == t)
            .map(|s| s.load.storage_bytes)
            .sum();
        Some(total)
    }

    /// Writes this DC's `dc-load` record from the last fleet view and its
    /// active engine nodes, when due (for least-busy placement). An
    /// engine-only DC (no fleet view, no cluster) publishes too, so it
    /// takes new tenants (SE764).
    async fn publish_dc_load(&self, global: &Arc<dyn sprig_meta::MetaStore>) {
        let view = self.inner.lock().await.last_view.clone();
        let engine_nodes = match sprig_catalog::units::nodes(&*self.dc_store).await {
            Ok(ns) => {
                u32::try_from(ns.iter().filter(|n| n.state == "active").count()).unwrap_or(u32::MAX)
            }
            Err(e) => {
                tracing::debug!(error = %e, "dc-load: engine nodes not listed");
                0
            }
        };
        let Some(view) = view.or_else(|| (engine_nodes > 0).then(FleetView::default)) else {
            return;
        };
        let now = secs(&*self.clock).saturating_mul(1000);
        if let Err(e) = crate::least_busy::publish(global, &self.dc, &view, engine_nodes, now).await
        {
            tracing::warn!(error = %e, "dc-load not written");
        }
    }

    /// `sprigctl explain placement <tenant>`.
    ///
    /// # Errors
    /// 39070-family errors building the view; 39360-family when the
    /// tenant doesn't exist.
    pub async fn explain_placement(&self, tenant: &str) -> Result<PlacementExplanation> {
        let t = self.tenant_id(tenant).await?;
        let now = secs(&*self.clock);
        let g = self.inner.lock().await;
        let Some(view) = g.last_view.clone() else {
            drop(g);
            let v = self.view().await?;
            return Ok(explain_placement(
                &v,
                None,
                t,
                self.settings().mode.as_str(),
                now,
            ));
        };
        let mut e = explain_placement(
            &view,
            g.last_report.as_ref(),
            t,
            self.tenant_knobs(t).mode.as_str(),
            now,
        );
        if let Some(q) = g.last_qps.get(&t) {
            for l in &mut e.shards {
                l.statements_per_sec = *q;
            }
        }
        Ok(e)
    }

    /// `sprigctl explain decision <id> --tenant <name>`.
    ///
    /// # Errors
    /// The catalog's; 39792 when there is no such decision.
    pub async fn decision(&self, tenant: &str, id: u64) -> Result<DecisionRow> {
        let t = self.tenant_id(tenant).await?;
        tokio::time::timeout(CALL_TIMEOUT, self.log.get(t, id))
            .await
            .unwrap_or_else(|_| Err(timed_out("decision read")))?
            .ok_or_else(|| {
                SprigError::new(
                    SprigCode::AdminRequestInvalid,
                    format!("tenant {tenant} has no decision {id}"),
                )
            })
    }

    /// `tenant`'s newest decisions of the last `days` days about
    /// `subject`: a decision id, or words matched against the subject,
    /// kind, reason and summary. With no match, the newest decisions and a
    /// note saying so.
    ///
    /// # Errors
    /// An unknown tenant; the catalog's; a timeout.
    pub async fn search_decisions(
        &self,
        tenant: &str,
        subject: &str,
        days: u64,
    ) -> Result<(Vec<DecisionRow>, Option<String>)> {
        let t = self.tenant_id(tenant).await?;
        if let Ok(id) = subject.trim().parse::<u64>() {
            let one = tokio::time::timeout(CALL_TIMEOUT, self.log.get(t, id))
                .await
                .unwrap_or_else(|_| Err(timed_out("decision read")))?;
            return Ok((one.into_iter().collect(), None));
        }
        let now_us = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_micros()),
        )
        .unwrap_or(i64::MAX);
        let since = now_us - i64::try_from(days.clamp(1, 90)).unwrap_or(30) * 86_400_000_000;
        let words: Vec<String> = subject
            .to_lowercase()
            .split(|c: char| c.is_whitespace() || matches!(c, ',' | '?' | '!' | '\'' | '"'))
            .filter(|w| {
                w.len() >= 3
                    && !matches!(
                        *w,
                        "why"
                            | "did"
                            | "does"
                            | "the"
                            | "and"
                            | "for"
                            | "what"
                            | "when"
                            | "how"
                            | "recent"
                            | "all"
                            | "this"
                            | "that"
                            | "decision"
                            | "decisions"
                    )
            })
            .map(str::to_owned)
            .collect();
        let hits = tokio::time::timeout(CALL_TIMEOUT, self.log.search(t, &words, since, 50))
            .await
            .unwrap_or_else(|_| Err(timed_out("decision search")))?;
        if !hits.is_empty() || words.is_empty() {
            return Ok((hits, None));
        }
        let recent = tokio::time::timeout(CALL_TIMEOUT, self.log.search(t, &[], since, 50))
            .await
            .unwrap_or_else(|_| Err(timed_out("decision search")))?;
        Ok((
            recent,
            Some(format!(
                "nothing matched {subject:?}; the newest decisions of the last {days} days follow"
            )),
        ))
    }

    async fn tenant_id(&self, name: &str) -> Result<TenantId> {
        if let Ok(id) = name.parse::<u64>() {
            return Ok(TenantId(id));
        }
        self.dir
            .by_name(name)
            .await?
            .map(|e| e.body().tenant_id)
            .ok_or_else(|| {
                SprigError::new(
                    SprigCode::AdminRequestInvalid,
                    format!("no tenant named {name}"),
                )
            })
    }

    /// The decision log (for other components that record through it).
    #[must_use]
    pub fn decisions(&self) -> Arc<dyn DecisionLog> {
        Arc::clone(&self.log) as Arc<dyn DecisionLog>
    }

    /// Clusters the last run's load model put above their high watermark
    /// (`full` above `balancer.high_pct`), for load splits;
    /// `None` before the first run.
    pub async fn above_high(&self) -> Option<BTreeSet<ClusterId>> {
        let g = self.inner.lock().await;
        let (view, report) = (g.last_view.as_ref()?, g.last_report.as_ref()?);
        Some(
            report
                .fullness
                .iter()
                .filter(|(c, f)| {
                    view.clusters
                        .get(*c)
                        .is_some_and(|v| f.value > v.limits.high)
                })
                .map(|(c, _)| c.clone())
                .collect(),
        )
    }
}

/// A tenant's load as its gateways recorded it (module docs).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct GatewayLoad {
    /// Statements per second.
    pub statements_per_sec: f64,
    /// Statement time, milliseconds per second.
    pub busy_ms_per_sec: f64,
    /// Rows written per second.
    pub write_rows_per_sec: f64,
}

impl GatewayLoad {
    /// Rates from summed counters over `[oldest, now]`; none under 10 s.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn from_sums(statements: u64, busy_us: u64, rows: u64, oldest: u64, now: u64) -> Self {
        let span = now.saturating_sub(oldest);
        if span < 10 {
            return Self::default();
        }
        let s = span as f64;
        Self {
            statements_per_sec: statements as f64 / s,
            busy_ms_per_sec: busy_us as f64 / 1000.0 / s,
            write_rows_per_sec: rows as f64 / s,
        }
    }
}

/// Reads `tenant`'s gateway load from its catalog's workload records: the
/// buckets that start within `window` seconds of its newest one, and not
/// before `since`; no load when the tenant has none or the read fails.
async fn gateway_load(tenant: TenantId, since: u64, window: u64, now: u64) -> GatewayLoad {
    let read = async {
        let mut rec = crate::catalog_records().begin(tenant).await?;
        sprig_workload::store::WorkloadTables::recent_sums(&mut *rec, since, window).await
    };
    match read.await {
        Ok(Some((n, us, rows, oldest))) if n > 0 => {
            GatewayLoad::from_sums(n, us, rows, oldest, now)
        }
        Ok(_) => GatewayLoad::default(),
        Err(e) => {
            tracing::debug!(%tenant, error = %e, "no gateway load for the tenant");
            GatewayLoad::default()
        }
    }
}

/// How long one catalog or cluster call of a planning run may take: a
/// cluster whose connections hang must not stop the loop (or hold the lock
/// `explain placement` waits on).
const CALL_TIMEOUT: Duration = Duration::from_secs(15);

fn timed_out(what: &str) -> SprigError {
    SprigError::new(
        SprigCode::CatalogUnavailable,
        format!("{what} timed out after {} s", CALL_TIMEOUT.as_secs()),
    )
}

/// The decision log with [`CALL_TIMEOUT`] on every call: a decision that
/// can't be written in time counts as not written (and an `auto` move
/// without its decision doesn't start).
struct BoundedLog(Arc<CatalogDecisionLog>);

#[async_trait::async_trait]
impl DecisionLog for BoundedLog {
    async fn record(
        &self,
        tenant: TenantId,
        d: &sprig_balancer::decisions::NewDecision,
    ) -> Result<u64> {
        tokio::time::timeout(CALL_TIMEOUT, self.0.record(tenant, d))
            .await
            .unwrap_or_else(|_| Err(timed_out("decision write")))
    }

    async fn update_outcome(
        &self,
        tenant: TenantId,
        id: u64,
        o: sprig_balancer::decisions::Outcome,
        at_us: i64,
    ) -> Result<()> {
        tokio::time::timeout(CALL_TIMEOUT, self.0.update_outcome(tenant, id, o, at_us))
            .await
            .unwrap_or_else(|_| Err(timed_out("decision update")))
    }
}

fn scan_err(e: mysql_async::Error) -> SprigError {
    SprigError::new(SprigCode::ClusterUnavailable, "storage scan failed").with_source(e)
}

/// The placement view of one registered cluster.
#[must_use]
pub fn cluster_view(r: &ClusterRecord, limits: ClusterLimits) -> ClusterView {
    #[allow(clippy::cast_precision_loss)]
    let cap = Capacity {
        storage_bytes: r.capacity.storage_gb.unwrap_or(0) as f64 * GB,
        busy_ms_per_sec: r.capacity.busy_ms_per_sec.unwrap_or(0) as f64,
        write_rows_per_sec: r.capacity.write_rows_per_sec.unwrap_or(0) as f64,
        connections: r.capacity.connections.unwrap_or(0) as f64,
        threads: 0.0,
    };
    let health = r.health.as_ref().map(|h| h.state);
    let state = match (r.admin_state, health) {
        (AdminState::Active, Some(ClusterHealth::Healthy)) => ClusterState::Placeable,
        (AdminState::Active, Some(ClusterHealth::Degraded)) => ClusterState::Degraded,
        (AdminState::Draining, _) => ClusterState::Draining,
        _ => ClusterState::Unavailable,
    };
    let mut c = ClusterView::new(r.cluster_id.clone(), r.dc_id.clone(), cap);
    c.state = state;
    c.limits = limits;
    c.caps = match &r.profile {
        Some(p) => ClusterCaps {
            mover_source: p.derived.mover_source,
            mover_target: p.derived.mover_target,
            xa: p.derived.xa,
            zero_loss: p.derived.zero_loss_failover,
            features: std::collections::BTreeSet::new(),
        },
        None => ClusterCaps::default(),
    };
    if let Some(d) = &r.declared {
        c.replica_dcs.clone_from(&d.replica_dcs);
    }
    c.over_table_budget = r.gaps.iter().any(|g| g.contains("over table budget"));
    c
}

fn resolve_balancer(s: &MemSettings<'_>, ctx: &SettingCtx<'_>) -> BalancerSettings {
    BalancerSettings::resolve(s, ctx)
}

fn resolve_limits(s: &MemSettings<'_>, ctx: &SettingCtx<'_>, slots: u32) -> ClusterLimits {
    ClusterLimits::resolve(s, ctx, slots)
}

/// The loop's one key.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Dc(pub DcId);

impl std::fmt::Display for Dc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[async_trait::async_trait]
impl Reconciler for Arc<BalancerLoop> {
    type Key = Dc;

    fn name(&self) -> &'static str {
        "balancer"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn keys_for(&self, _ev: &MetaEvent) -> Vec<Dc> {
        Vec::new()
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<Dc>> {
        Ok(vec![Dc(self.dc.clone())])
    }

    async fn reconcile(&self, cx: &LoopCx, _key: &Dc) -> Result<Outcome> {
        let started = std::time::Instant::now();
        let interval = self.settings().interval;
        if let Err(e) = self.run_once().await {
            tracing::warn!(error = %e, "balancer run failed");
        }
        // This DC's spare capacity for least-busy
        // placement and relief moves.
        self.publish_dc_load(&cx.global).await;
        self.purge_decisions().await;
        // Draining clusters whose shards have all moved away become
        // `drained`.
        if let Ok(l) = cx.leader() {
            let guard = vec![sprig_meta::Cmp::CreateRev(l.key().clone(), l.token)];
            if let Err(e) =
                crate::drain::finish_drains(&self.registry, &*cx.dc, &self.dc, guard).await
            {
                tracing::warn!(error = %e, "drains not finished");
            }
        }
        metrics::histogram!("sprig_balancer_plan_duration_seconds")
            .record(started.elapsed().as_secs_f64());
        Ok(Outcome::RequeueAfter(interval.max(Duration::from_secs(5))))
    }
}

/// Tenants with a table group's shard map (`shardmaps/<tenant>/<g>`,
/// `g > 0`) in `dc`.
async fn sharded_tenants(dc: &dyn sprig_meta::MetaStore) -> Result<BTreeSet<TenantId>> {
    let prefix = dc.tier().key("shardmaps/")?;
    let mut out = BTreeSet::new();
    let mut opts = sprig_meta::ListOpts::default();
    loop {
        let page = dc.list(&prefix, opts.clone()).await?;
        for kv in &page.kvs {
            let mut it = kv.key.as_str().rsplit('/');
            let g = it.next().and_then(|g| g.parse::<u32>().ok());
            let t = it.next().and_then(|t| t.parse::<u64>().ok());
            if let (Some(g), Some(t)) = (g, t)
                && g != 0
            {
                out.insert(TenantId(t));
            }
        }
        if !page.more {
            break;
        }
        opts.at = Some(page.revision);
        opts.after = page.kvs.last().map(|kv| kv.key.clone());
    }
    Ok(out)
}

#[cfg(test)]
mod tests;

/// Bootstrap hooks that add the `decisions` module to `H`'s, so
/// every new tenant catalog gets its decision log with its core tables.
/// (Older catalogs get it on the first decision: see
/// `CatalogDecisionLog`.)
#[derive(Debug, Clone, Copy, Default)]
pub struct WithDecisions<H>(pub H);

#[async_trait::async_trait]
impl<H: crate::tenants::BootstrapHooks> crate::tenants::BootstrapHooks for WithDecisions<H> {
    fn modules(&self) -> Vec<sprig_catalog::Module> {
        let mut m = self.0.modules();
        if !m
            .iter()
            .any(|x| x.name == sprig_balancer::DECISIONS_MODULE.name)
        {
            m.push(sprig_balancer::DECISIONS_MODULE);
        }
        m
    }

    async fn catalog_ready(
        &self,
        tenant: &crate::tree::DirectoryEntry,
        catalog: &sprig_catalog::CatalogEndpoint,
    ) -> Result<()> {
        self.0.catalog_ready(tenant, catalog).await
    }

    async fn dropping(
        &self,
        tenant: &crate::tree::DirectoryEntry,
        catalog: Option<&sprig_catalog::CatalogEndpoint>,
    ) -> Result<()> {
        self.0.dropping(tenant, catalog).await
    }
}
