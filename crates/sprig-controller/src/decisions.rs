//! The decision log and the DC's load record, on the DC leader: what the
//! MariaDB cluster balancer (`balancer_loop`, removed in P3 slice 5b) did
//! for the engine too.
//!
//! - [`Decisions`]: a tenant's decision rows for `sprigctl explain
//!   decision` and the DBA assistant's `decision_log`, and the daily
//!   retention pass: each active tenant homed here loses its rows older
//!   than its `decisions.retention_days` (tenant or global scope).
//! - [`DcLoadLoop`]: every `balancer.interval_seconds`, this DC's load for
//!   least-busy placement of new tenants (`least_busy::publish`, with the
//!   count of active engine nodes and no MariaDB clusters, SE764), then
//!   the retention pass.
//! - [`WithDecisions`]: bootstrap hooks that give every new tenant catalog
//!   its decision log module.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use sprig_balancer::decisions::{CatalogDecisionLog, DecisionLog, DecisionRow};
use sprig_balancer::model::FleetView;
use sprig_balancer::settings::BalancerSettings;
use sprig_common::ids::{DcId, TenantId};
use sprig_common::time::Clock;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::MetaStore;
use sprig_settings::{LiveSettings, MemSettings, SettingCtx};

use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler};
use crate::tree::Directory;

/// How long a decision read or search may take.
const CALL_TIMEOUT: Duration = Duration::from_secs(15);

/// How often the decision log is purged.
const PURGE_EVERY: Duration = Duration::from_secs(24 * 3600);

fn timed_out(what: &str) -> SprigError {
    SprigError::new(
        SprigCode::CatalogUnavailable,
        format!("{what} timed out after {} s", CALL_TIMEOUT.as_secs()),
    )
}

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

/// The tenants' decision logs (module docs).
pub struct Decisions {
    dc: DcId,
    dir: Directory,
    live: Option<LiveSettings>,
    clock: Arc<dyn Clock>,
    log: Arc<CatalogDecisionLog>,
    /// Tenants' own catalog rows: a tenant's `decisions.retention_days`
    /// wins over its DC's.
    scopes: Option<Arc<crate::tenant_scopes::TenantScopes>>,
    /// When the decision log was last purged.
    last_purge: std::sync::Mutex<Option<std::time::Instant>>,
}

impl std::fmt::Debug for Decisions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Decisions")
            .field("dc", &self.dc)
            .finish_non_exhaustive()
    }
}

impl Decisions {
    /// The decision logs of the tenants in `records`.
    #[must_use]
    pub fn new(
        dc: DcId,
        records: Arc<dyn sprig_catalog::RecordStore>,
        dir: Directory,
        live: Option<LiveSettings>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            dc,
            dir,
            live,
            clock,
            log: Arc::new(CatalogDecisionLog::new(records)),
            scopes: None,
            last_purge: std::sync::Mutex::new(None),
        }
    }

    /// The same logs with tenants' own `decisions.retention_days` rows.
    #[must_use]
    pub fn with_tenant_scopes(mut self, s: Arc<crate::tenant_scopes::TenantScopes>) -> Self {
        self.scopes = Some(s);
        self
    }

    /// The decision log (for other components that record through it).
    #[must_use]
    pub fn log(&self) -> Arc<dyn DecisionLog> {
        Arc::clone(&self.log) as Arc<dyn DecisionLog>
    }

    /// `sprigctl explain decision <tenant> <id>`.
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

    /// The daily retention pass: each active tenant homed here loses its
    /// decisions older than its `decisions.retention_days`. Returns the
    /// rows deleted.
    async fn purge(&self) -> u64 {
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
}

/// The loop's one key: this DC.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Dc(pub DcId);

impl std::fmt::Display for Dc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// This DC's load record and the decisions' retention (module docs).
pub struct DcLoadLoop {
    dc: DcId,
    dc_store: Arc<dyn MetaStore>,
    live: Option<LiveSettings>,
    clock: Arc<dyn Clock>,
    decisions: Arc<Decisions>,
}

impl std::fmt::Debug for DcLoadLoop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DcLoadLoop")
            .field("dc", &self.dc)
            .finish_non_exhaustive()
    }
}

impl DcLoadLoop {
    /// The loop for `dc`.
    #[must_use]
    pub fn new(
        dc: DcId,
        dc_store: Arc<dyn MetaStore>,
        live: Option<LiveSettings>,
        clock: Arc<dyn Clock>,
        decisions: Arc<Decisions>,
    ) -> Self {
        Self {
            dc,
            dc_store,
            live,
            clock,
            decisions,
        }
    }

    /// `balancer.interval_seconds` at DC scope.
    fn interval(&self) -> Duration {
        match &self.live {
            Some(l) => {
                BalancerSettings::resolve(&l.snapshot(), &SettingCtx::process(&self.dc)).interval
            }
            None => BalancerSettings::default().interval,
        }
    }

    /// This DC's spare capacity for least-busy placement: its active engine
    /// nodes, and no MariaDB clusters (an empty fleet view, as every
    /// engine-only DC published before).
    async fn publish_dc_load(&self, global: &Arc<dyn MetaStore>) {
        let engine_nodes = match sprig_catalog::units::nodes(&*self.dc_store).await {
            Ok(ns) => {
                u32::try_from(ns.iter().filter(|n| n.state == "active").count()).unwrap_or(u32::MAX)
            }
            Err(e) => {
                tracing::debug!(error = %e, "dc-load: engine nodes not listed");
                0
            }
        };
        let now = self
            .clock
            .wall()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
            .saturating_mul(1000);
        if let Err(e) =
            crate::least_busy::publish(global, &self.dc, &FleetView::default(), engine_nodes, now)
                .await
        {
            tracing::warn!(error = %e, "dc-load not written");
        }
    }
}

#[async_trait::async_trait]
impl Reconciler for DcLoadLoop {
    type Key = Dc;

    fn name(&self) -> &'static str {
        "dc_load"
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
        self.publish_dc_load(&cx.global).await;
        self.decisions.purge().await;
        Ok(Outcome::RequeueAfter(
            self.interval().max(Duration::from_secs(5)),
        ))
    }
}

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
