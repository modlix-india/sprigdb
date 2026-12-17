//! The `standby_lag` loop (N3 M18 step 4, SE2103): the RPO measure of the
//! tenants whose standbys this DC holds, on the DC leader every
//! [`PUBLISH`]:
//!
//! ```text
//! copies   := this DC's standby copies (`standby-units/`, SE2101): the
//!             units homed elsewhere with a standby here
//! records  := each node's `standby-lag/<raft id>`: its standbys' own lag
//!             (measured on the learner, so known when the home is gone)
//! per unit := its best standby here: lag + the record's age; unbounded
//!             with no record, a `null` (not caught up once: a new standby,
//!             a split's new unit) or a record older than STALE_AFTER
//! per tenant: its worst unit; over RPO when that is over the tenant's
//!             failover.rpo_seconds (unbounded included)
//! ```
//!
//! Gauges: `sprig_controller_standby_lag_max_seconds` (the worst bounded
//! lag as published), `sprig_controller_tenants_over_rpo`,
//! `sprig_controller_standby_units_unbounded`. A tenant going over its RPO
//! is a warning in the log, coming back an info line.
//!
//! The RPO check adds the record's age to its lag: between two records the
//! standby may have heard nothing (its home gone), so a crossing shows
//! within one period whatever the phase of the node's publishing against
//! this loop. The gauge shows the lag as published, which may be up to a
//! period old.
//!
//! [`StandbyLagLoop::report`] is what step 6's observers read (each
//! tenant's lag, as LLD 25's `StandbyLag`).
//!
//! The loop runs only with the engine cluster across DCs
//! (`SPRIGDB_ENGINE_MULTI_DC`): without it, it isn't registered.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, UNIX_EPOCH};

use sprig_catalog::standby_lag::{self, Lag, NodeLags, PUBLISH};
use sprig_catalog::units::UnitDescriptor;
use sprig_common::Result;
use sprig_common::ids::{DcId, TenantId};
use sprig_meta::MetaStore;
use sprig_settings::{LiveSettings, SettingCtx};

use crate::failover::settings::RPO_SECONDS;
use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler};
use crate::tenant_scopes::TenantScopes;

/// The switch the loop runs behind (as the gateways' N3 code does).
const MULTI_DC_VAR: &str = "SPRIGDB_ENGINE_MULTI_DC";

/// Whether the engine cluster spans DCs here: the loop is registered only
/// then.
#[must_use]
pub fn on() -> bool {
    std::env::var(MULTI_DC_VAR).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// One tenant's lag as this DC sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantLag {
    /// Its worst unit's lag for the RPO check (`None`: unbounded).
    pub lag: Option<Duration>,
    /// Its worst unit's lag as published (`None`: unbounded).
    pub published: Option<Duration>,
    /// Its `failover.rpo_seconds`.
    pub rpo: Duration,
    /// Whether `lag` is over `rpo` (unbounded is).
    pub over: bool,
    /// Its units with no caught-up, reporting standby here.
    pub unbounded_units: usize,
}

/// What one pass found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Per tenant with a standby here.
    pub tenants: BTreeMap<u64, TenantLag>,
}

impl Report {
    /// The worst bounded lag as published (`None`: none bounded).
    #[must_use]
    pub fn max_published(&self) -> Option<Duration> {
        self.tenants.values().filter_map(|t| t.published).max()
    }

    /// Tenants over their RPO.
    #[must_use]
    pub fn over(&self) -> usize {
        self.tenants.values().filter(|t| t.over).count()
    }

    /// Units with no caught-up, reporting standby here.
    #[must_use]
    pub fn unbounded_units(&self) -> usize {
        self.tenants.values().map(|t| t.unbounded_units).sum()
    }
}

/// The tenants' lag from this DC's copies and the nodes' records at wall
/// time `now_ms`, each judged against `rpo(tenant)` (pure: the loop's
/// whole decision).
#[must_use]
pub fn evaluate(
    copies: &[UnitDescriptor],
    here: &str,
    records: &BTreeMap<u64, NodeLags>,
    now_ms: u64,
    rpo: &dyn Fn(u64) -> Duration,
) -> Report {
    let mut out = Report::default();
    for (tenant, lags) in standby_lag::tenant_lags(copies, here, records, now_ms) {
        let unbounded_units = lags.iter().filter(|(_, l)| *l == Lag::Unbounded).count();
        let worst = |f: &dyn Fn(Lag) -> Option<Duration>| -> Option<Duration> {
            if unbounded_units > 0 {
                return None;
            }
            lags.iter().filter_map(|(_, l)| f(*l)).max()
        };
        let lag = worst(&Lag::now);
        let published = worst(&|l| match l {
            Lag::Bounded { published, .. } => Some(published),
            Lag::Unbounded => None,
        });
        let rpo = rpo(tenant);
        out.tenants.insert(
            tenant,
            TenantLag {
                lag,
                published,
                rpo,
                over: lag.is_none_or(|l| l > rpo),
                unbounded_units,
            },
        );
    }
    out
}

/// The loop's one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StandbyLagTick;

impl fmt::Display for StandbyLagTick {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("tick")
    }
}

/// See the module docs.
pub struct StandbyLagLoop {
    live: Option<(LiveSettings, DcId)>,
    scopes: Option<Arc<TenantScopes>>,
    /// The last pass's report.
    last: Mutex<Report>,
}

impl fmt::Debug for StandbyLagLoop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StandbyLagLoop").finish_non_exhaustive()
    }
}

impl StandbyLagLoop {
    /// The loop, reading `failover.rpo_seconds` from `live` and tenant
    /// overrides from `scopes` (the default without).
    #[must_use]
    pub fn new(live: Option<(LiveSettings, DcId)>, scopes: Option<Arc<TenantScopes>>) -> Self {
        Self {
            live,
            scopes,
            last: Mutex::new(Report::default()),
        }
    }

    /// The last pass's report: each tenant's lag (step 6's observers).
    #[must_use]
    pub fn report(&self) -> Report {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// `failover.rpo_seconds` for `tenant`.
    async fn rpo(&self, tenant: u64) -> Duration {
        let default = Duration::from_secs(RPO_SECONDS.default);
        let Some((live, dc)) = &self.live else {
            return default;
        };
        let snap = live.snapshot();
        let rows = match &self.scopes {
            Some(s) => s.get(TenantId(tenant)).await,
            None => None,
        };
        let ctx = SettingCtx::process(dc).for_tenant(TenantId(tenant), &[]);
        let r = match &rows {
            Some(r) => r.resolve(&snap, RPO_SECONDS.key, &ctx).ok(),
            None => snap.resolve(RPO_SECONDS.key, &ctx).ok(),
        };
        match r.map(|r| r.value) {
            Some(sprig_settings::Value::Int(i)) => {
                Duration::from_secs(u64::try_from(i).unwrap_or(0))
            }
            _ => default,
        }
    }

    /// One pass at wall time `now_ms`: reads this DC's copies and the
    /// nodes' records, judges every tenant, sets the gauges, logs
    /// crossings, and keeps the report.
    ///
    /// # Errors
    /// The store's, reading the copies or the records.
    pub async fn pass(&self, dc: &dyn MetaStore, now_ms: u64) -> Result<Report> {
        let here = match dc.tier() {
            sprig_meta::Tier::Dc(d) => d.to_string(),
            sprig_meta::Tier::Global => String::new(),
        };
        let copies = standby_lag::standby_copies(dc).await?;
        let records = standby_lag::read_all(dc).await?;
        let tenants: BTreeSet<u64> = copies.iter().map(|d| d.tenant).collect();
        let mut rpos = BTreeMap::new();
        for t in tenants {
            rpos.insert(t, self.rpo(t).await);
        }
        let default = Duration::from_secs(RPO_SECONDS.default);
        let report = evaluate(&copies, &here, &records, now_ms, &|t| {
            rpos.get(&t).copied().unwrap_or(default)
        });
        self.publish(&report);
        Ok(report)
    }

    fn publish(&self, report: &Report) {
        #[allow(clippy::cast_precision_loss)] // seconds and counts as gauges
        {
            metrics::gauge!("sprig_controller_standby_lag_max_seconds")
                .set(report.max_published().map_or(0.0, |d| d.as_secs_f64()));
            metrics::gauge!("sprig_controller_tenants_over_rpo").set(report.over() as f64);
            metrics::gauge!("sprig_controller_standby_units_unbounded")
                .set(report.unbounded_units() as f64);
        }
        let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        for (tenant, t) in &report.tenants {
            let was = last.tenants.get(tenant).is_some_and(|o| o.over);
            if t.over && !was {
                tracing::warn!(
                    tenant,
                    lag_ms = t
                        .lag
                        .map(|l| u64::try_from(l.as_millis()).unwrap_or(u64::MAX)),
                    rpo_s = t.rpo.as_secs(),
                    unbounded_units = t.unbounded_units,
                    "standby lag: the tenant is over its RPO (a DC failover now could lose more than failover.rpo_seconds)"
                );
            } else if !t.over && was {
                tracing::info!(
                    tenant,
                    lag_ms = t
                        .lag
                        .map(|l| u64::try_from(l.as_millis()).unwrap_or(u64::MAX)),
                    "standby lag: the tenant is back within its RPO"
                );
            }
        }
        *last = report.clone();
    }
}

#[async_trait::async_trait]
impl Reconciler for StandbyLagLoop {
    type Key = StandbyLagTick;

    fn name(&self) -> &'static str {
        "standby_lag"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn keys_for(&self, _ev: &MetaEvent) -> Vec<StandbyLagTick> {
        Vec::new()
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<StandbyLagTick>> {
        Ok(vec![StandbyLagTick])
    }

    async fn reconcile(&self, cx: &LoopCx, _key: &StandbyLagTick) -> Result<Outcome> {
        cx.leader()?;
        let now_ms = cx
            .clock
            .wall()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        self.pass(cx.dc.as_ref(), now_ms).await?;
        Ok(Outcome::RequeueAfter(PUBLISH))
    }
}

#[cfg(test)]
mod tests;
