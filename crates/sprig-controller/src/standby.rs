//! The `standby` loop (N3 M18 step 3, SE2102): every engine unit homed in
//! this DC keeps one standby learner in each of its tenant's standby DCs.
//! On the DC leader, every [`PASS`] and when this DC's unit descriptors
//! change:
//!
//! ```text
//! units    := this DC's unit descriptors (the home copies)
//! DCs      := the active full DCs other than this one (the global `dcs/`)
//! nodes    := each DC's active nodes (the global node records, SE2100),
//!             loaded with the units they hold there and the standbys
//!             placed on them from here
//! per tenant: n := failover.standby_dcs (0: none)
//!             the standby DCs := placement.standby_dc (comma-separated, in
//!             order) or, empty, the ring of DCs after this one by id;
//!             the first n that the tenant's residency allows
//!             (residency::unit_allows); none allowed: StandbyNotAllowed
//! plan     := units::standby_plan (pure): one standby per unit per standby
//!             DC, on the emptiest node holding nothing of the unit; others
//!             dropped; a lost standby replaced after its cooldown
//! each change: the home descriptor's `standby`, compare-and-set with its
//!             generation raised, then the standby DC's copy of it
//!             (`standby-units/`), written after the home copy
//! ```
//!
//! The unit's leader adds the standby as a Raft learner (and removes one the
//! descriptor dropped), as it does read copies ([`sprig_catalog::units`]'s
//! descriptor is the interface); a new learner is seeded by a snapshot, paced
//! across DCs by `replication.standby_mb_per_second`. Units that follow their
//! tenant's descriptor (partition groups, shards placed with it) gain the
//! tenant's standbys from their own leaders.
//!
//! Standbys are the lowest priority: at most [`MAX_PER_PASS`] changes a pass,
//! and a unit's standby isn't replaced or dropped within [`COOLDOWN`] of its
//! last change (a missing one is placed at once, so a split's new units get
//! theirs in the next pass).
//!
//! The loop runs only with the engine cluster across DCs
//! (`SPRIGDB_ENGINE_MULTI_DC`): without it, it isn't registered.
//!
//! The standby DC's copy is written through `relay`: this DC's store in
//! single-etcd mode, or in two tiers the relay to the other DCs'
//! controllers (`sprig_meta::relay::RoutedStore`), as the contract pass
//! reads other DCs' tiers.
//!
//! **Limits.** `placement.standby_dc` is read at the DC and tenant scopes
//! (the database scope would need a standby per database's shard units).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_catalog::units::{self, StandbyChange, StandbyInputs, StandbyNode, UnitDescriptor};
use sprig_common::Result;
use sprig_common::ids::{DcId, TenantId};
use sprig_meta::MetaStore;
use sprig_settings::{Apply, HardBounds, LiveSettings, Scopes, Setting, SettingCtx};

use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler, WatchSpec};
use crate::tenant_scopes::TenantScopes;

/// The switch the loop runs behind (as the gateways' N3 code does).
pub const MULTI_DC_VAR: &str = "SPRIGDB_ENGINE_MULTI_DC";

/// Whether the engine cluster spans DCs here (`SPRIGDB_ENGINE_MULTI_DC`
/// is `1` or `true`): the loop is registered only then.
#[must_use]
pub fn on() -> bool {
    std::env::var(MULTI_DC_VAR).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// How often the loop looks at every unit.
pub const PASS: Duration = Duration::from_secs(10);

/// At most this many standby changes a pass (the lowest priority).
pub const MAX_PER_PASS: usize = 32;

/// A unit's standby isn't replaced or dropped within this long of its last
/// change.
pub const COOLDOWN: Duration = Duration::from_secs(60);

/// `placement.standby_dc`.
pub static STANDBY_DC: Setting<Cow<'static, str>> = Setting {
    key: "placement.standby_dc",
    default: Cow::Borrowed(""),
    scopes: Scopes::TREE,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: false,
    owner: 61,
    doc: "The DCs that hold standby copies of the units homed in a DC, comma-separated in order of preference (set per DC: pairs or a ring; per tenant to override); empty: the next DCs by id. Only DCs the tenant's residency allows are used. Needs SPRIGDB_ENGINE_MULTI_DC",
};
sprig_settings::register!(STANDBY_DC);

/// `failover.standby_dcs`.
pub static STANDBY_DCS: Setting<u64> = Setting {
    key: "failover.standby_dcs",
    default: 1,
    scopes: Scopes::TREE,
    hard: HardBounds::range(0, 3),
    apply: Apply::Live,
    operator_only: false,
    owner: 61,
    doc: "How many DCs hold a standby copy of each of the tenant's units (0: none). Needs SPRIGDB_ENGINE_MULTI_DC",
};
sprig_settings::register!(STANDBY_DCS);

/// The loop's one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StandbyTick;

impl fmt::Display for StandbyTick {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("tick")
    }
}

/// See the module docs.
pub struct StandbyLoop {
    live: Option<(LiveSettings, DcId)>,
    scopes: Option<Arc<TenantScopes>>,
    /// Other DCs' tiers (module docs); `None`: through the DC store.
    relay: Option<Arc<dyn MetaStore>>,
    /// When each unit's standby last changed here.
    changed: Mutex<BTreeMap<u64, Instant>>,
}

impl fmt::Debug for StandbyLoop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StandbyLoop").finish_non_exhaustive()
    }
}

impl StandbyLoop {
    /// The loop, reading its settings from `live` and tenant overrides
    /// from `scopes` (defaults without).
    #[must_use]
    pub fn new(live: Option<(LiveSettings, DcId)>, scopes: Option<Arc<TenantScopes>>) -> Self {
        Self {
            live,
            scopes,
            relay: None,
            changed: Mutex::new(BTreeMap::new()),
        }
    }

    /// Writes other DCs' copies through `relay` (module docs).
    #[must_use]
    pub fn with_relay(mut self, relay: Arc<dyn MetaStore>) -> Self {
        self.relay = Some(relay);
        self
    }

    /// `failover.standby_dcs` and `placement.standby_dc` for `tenant`.
    async fn tenant_knobs(&self, tenant: u64) -> (u64, String) {
        let Some((live, dc)) = &self.live else {
            return (STANDBY_DCS.default, STANDBY_DC.default.to_string());
        };
        let snap = live.snapshot();
        let rows = match &self.scopes {
            Some(s) => s.get(TenantId(tenant)).await,
            None => None,
        };
        let ctx = SettingCtx::process(dc).for_tenant(TenantId(tenant), &[]);
        let get = |key: &str| match &rows {
            Some(r) => r.resolve(&snap, key, &ctx).ok(),
            None => snap.resolve(key, &ctx).ok(),
        };
        let n = match get(STANDBY_DCS.key).map(|r| r.value) {
            Some(sprig_settings::Value::Int(i)) => u64::try_from(i).unwrap_or(0),
            _ => STANDBY_DCS.default,
        };
        let pref = match get(STANDBY_DC.key).map(|r| r.value) {
            Some(sprig_settings::Value::Str(s)) => s,
            _ => String::new(),
        };
        (n, pref)
    }
}

/// The standby DCs a tenant wants, in order: `pref` (comma-separated) or,
/// empty, the ring of `dcs` after `here` by id. `here` is never one.
#[must_use]
pub fn wanted_dcs(here: &str, dcs: &[String], pref: &str) -> Vec<String> {
    let listed: Vec<String> = pref
        .split(',')
        .map(str::trim)
        .filter(|x| !x.is_empty() && *x != here)
        .map(str::to_owned)
        .collect();
    if !listed.is_empty() {
        let mut out = Vec::new();
        for x in listed {
            if !out.contains(&x) {
                out.push(x);
            }
        }
        return out;
    }
    let mut sorted: Vec<String> = dcs.iter().filter(|x| *x != here).cloned().collect();
    sorted.sort();
    sorted.dedup();
    let (after, before): (Vec<String>, Vec<String>) =
        sorted.into_iter().partition(|x| x.as_str() > here);
    after.into_iter().chain(before).collect()
}

/// Each DC's active nodes with their load: the units held there (from
/// each DC's records as the global tier mirrors them, which carry no
/// counts, so: the standbys this DC placed on them) and nothing else
/// known. `descs`' standbys count.
fn loads(
    nodes: &[units::GlobalNode],
    dcs: &BTreeSet<String>,
    descs: &[UnitDescriptor],
) -> BTreeMap<String, Vec<StandbyNode>> {
    let mut held: BTreeMap<u64, usize> = BTreeMap::new();
    for d in descs {
        for s in &d.standby {
            *held.entry(s.node).or_default() += 1;
        }
    }
    let mut out: BTreeMap<String, Vec<StandbyNode>> = BTreeMap::new();
    for n in nodes {
        if n.state != units::NODE_ACTIVE || !dcs.contains(&n.dc) {
            continue;
        }
        out.entry(n.dc.clone()).or_default().push(StandbyNode {
            id: n.id,
            units: held.get(&n.id).copied().unwrap_or(0),
            bytes: 0,
        });
    }
    out
}

/// Whether this DC's cluster version is this build's or later (SE2100):
/// older builds would drop `standby` when they rewrite a descriptor.
async fn fields_writable(dc: &dyn MetaStore) -> bool {
    match sprig_catalog::cluster_version::read(dc).await {
        Ok(Some(cv)) => {
            sprig_catalog::cluster_version::compare(&cv.version, env!("CARGO_PKG_VERSION"))
                != std::cmp::Ordering::Less
        }
        Ok(None) | Err(_) => false,
    }
}

fn here_of(store: &dyn MetaStore) -> String {
    match store.tier() {
        sprig_meta::Tier::Dc(dc) => dc.to_string(),
        sprig_meta::Tier::Global => String::new(),
    }
}

/// Carries out one change: the home descriptor first, then the copies in
/// the standby DCs. Returns whether the descriptor changed.
async fn act(
    dc: &Arc<dyn MetaStore>,
    relay: &Arc<dyn MetaStore>,
    c: &StandbyChange,
) -> Result<bool> {
    let (tenant, unit) = c.unit();
    let mut before: Vec<String> = Vec::new();
    let d = units::update_unit(dc.as_ref(), tenant, unit, |d| {
        let next = c.apply(d);
        if next == d.standby {
            return false;
        }
        before = d.standby.iter().map(|s| s.dc.clone()).collect();
        d.standby = next;
        true
    })
    .await?;
    let Some(d) = d else {
        return Ok(false);
    };
    units::copy_standby_to_dcs(relay, &d, &before).await;
    Ok(true)
}

#[async_trait::async_trait]
impl Reconciler for StandbyLoop {
    type Key = StandbyTick;

    fn name(&self) -> &'static str {
        "standby"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn watches(&self) -> Vec<WatchSpec> {
        vec![WatchSpec::dc("units/")]
    }

    fn keys_for(&self, _ev: &MetaEvent) -> Vec<StandbyTick> {
        vec![StandbyTick]
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<StandbyTick>> {
        Ok(vec![StandbyTick])
    }

    async fn reconcile(&self, cx: &LoopCx, _key: &StandbyTick) -> Result<Outcome> {
        cx.leader()?;
        self.pass(&cx.dc, &cx.global).await?;
        Ok(Outcome::RequeueAfter(PASS))
    }
}

impl StandbyLoop {
    /// One pass (module docs): the changes made, each with its result
    /// (`ok`, `unchanged`, `failed`).
    ///
    /// # Errors
    /// The stores', reading the descriptors, DCs or nodes.
    #[allow(clippy::too_many_lines)] // one pass, step by step
    pub async fn pass(
        &self,
        dc: &Arc<dyn MetaStore>,
        global: &Arc<dyn MetaStore>,
    ) -> Result<Vec<(StandbyChange, &'static str)>> {
        let here = here_of(dc.as_ref());
        let descs: Vec<UnitDescriptor> = units::list(dc.as_ref())
            .await?
            .into_iter()
            .filter(|d| d.tenant != 0)
            .collect();
        if descs.is_empty() {
            return Ok(Vec::new());
        }
        // SE2100's rule: no loop writes the N3 fields until every node runs
        // a build that keeps them (`sprigctl node finalize`).
        if !fields_writable(dc.as_ref()).await {
            tracing::debug!(
                "standby: waiting for the cluster version to reach this build (sprigctl node finalize)"
            );
            return Ok(Vec::new());
        }
        let dcs: Vec<String> = crate::dc::list(global.as_ref())
            .await?
            .into_iter()
            .filter(|r| r.kind != "witness" && r.state == "active")
            .map(|r| r.dc_id.to_string())
            .filter(|x| *x != here)
            .collect();
        let tenants: BTreeSet<u64> = descs.iter().map(|d| d.tenant).collect();
        let mut inp = StandbyInputs {
            max: MAX_PER_PASS,
            ..StandbyInputs::default()
        };
        for t in tenants {
            let (n, pref) = self.tenant_knobs(t).await;
            if n == 0 {
                inp.dcs.insert(t, Vec::new());
                continue;
            }
            let wanted = wanted_dcs(&here, &dcs, &pref);
            let mut chosen = Vec::new();
            for x in &wanted {
                if chosen.len() >= usize::try_from(n).unwrap_or(usize::MAX) {
                    break;
                }
                if matches!(
                    sprig_shard::residency::unit_allows(global.as_ref(), t, x).await,
                    Ok(true)
                ) {
                    chosen.push(x.clone());
                }
            }
            if chosen.is_empty() && !wanted.is_empty() {
                inp.not_allowed.insert(t);
                tracing::warn!(event = "decision", component = "standby", kind = "StandbyNotAllowed",
                    tenant = t, wanted = ?wanted,
                    "standby: the tenant's residency allows none of its standby DCs; its units have no standby");
            }
            inp.dcs.insert(t, chosen);
        }
        metrics::gauge!("sprig_controller_standby_not_allowed").set(f64::from(
            u32::try_from(inp.not_allowed.len()).unwrap_or(u32::MAX),
        ));
        let all: BTreeSet<String> = inp.dcs.values().flatten().cloned().collect();
        let nodes = units::global_nodes(global.as_ref()).await?;
        inp.nodes = loads(&nodes, &all, &descs);
        {
            let mut ch = self.changed.lock().unwrap_or_else(PoisonError::into_inner);
            ch.retain(|_, at| at.elapsed() < COOLDOWN);
            inp.cooling = ch.keys().copied().collect();
        }
        let mut done = Vec::new();
        for c in units::standby_plan(&descs, &inp) {
            let (tenant, unit) = c.unit();
            let (kind, node, to) = match &c {
                StandbyChange::Place { node, dc, .. } => ("place", *node, dc.clone()),
                StandbyChange::Drop { node, dc, .. } => ("drop", *node, dc.clone()),
            };
            let relay = self.relay.as_ref().unwrap_or(dc);
            let result = match act(dc, relay, &c).await {
                Ok(true) => {
                    self.changed
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(unit, Instant::now());
                    "ok"
                }
                Ok(false) => "unchanged",
                Err(e) => {
                    tracing::debug!(tenant, unit, error = %e, "standby: a change wasn't made now");
                    "failed"
                }
            };
            metrics::counter!("sprig_controller_standbys_placed_total", "kind" => kind, "result" => result)
                .increment(1);
            tracing::info!(event = "decision", component = "standby", kind, tenant, unit, node,
                dc = %to, result, "standby: a unit's standby in another DC changes");
            done.push((c, result));
        }
        Ok(done)
    }
}

#[cfg(test)]
mod tests;
