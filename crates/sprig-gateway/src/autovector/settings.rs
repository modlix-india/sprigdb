//! The `vector.*` keys automatic graphs and recall validation add, and the
//! loop's settings for one tenant (with the `auto_index.*` keys it shares
//! with automatic indexes: window, triggers, cooldown, observation, the
//! daily budget, the block on re-creation, the recommendation lifetime).
//!
//! Older `vector.*` keys stay where they are: `vector.auto_ann`
//! (sprig-approvals, the mode key of approvals of kind `vector.ann`),
//! `vector.min_recall` and `vector.default_m` (`http::model_settings`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, PoisonError, RwLock};

use sprig_advisor::autoindex::settings::AutoIndexSettings;
use sprig_catalog::TenantCatalog;
use sprig_common::ids::{DbId, ObjectId};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use crate::tenant::TenantServices;

/// Database, tenant (and its ancestors), dc and global.
const DB_TENANT_DC: Scopes = Scopes(0b11_0110);
/// Tenant (and its ancestors), dc and global.
const TENANT_DC: Scopes = Scopes(0b11_0100);

/// `vector.recall_sample_rate`: the share of graph searches whose query
/// is re-run exactly (in the background) to measure the graph's recall.
pub(crate) static RECALL_SAMPLE_RATE: Setting<f64> = Setting {
    key: "vector.recall_sample_rate",
    default: 0.001,
    scopes: TENANT_DC,
    hard: HardBounds {
        min: Some(0.0),
        max: Some(1.0),
        allowed: None,
    },
    apply: Apply::Live,
    operator_only: false,
    owner: 34,
    doc: "Share of graph searches re-run exactly to measure recall (0 turns it off)",
};
sprig_settings::register!(RECALL_SAMPLE_RATE);

/// `vector.ann_min_rows_search`: vectors a column holds before an
/// automatic graph is considered for it.
pub(crate) static ANN_MIN_ROWS_SEARCH: Setting<u64> = Setting {
    key: "vector.ann_min_rows_search",
    default: 1000,
    scopes: DB_TENANT_DC,
    hard: HardBounds::range(0, 1_000_000_000),
    apply: Apply::Live,
    operator_only: false,
    owner: 34,
    doc: "Vectors a column holds before an automatic graph is considered for it; below it searches stay exact",
};
sprig_settings::register!(ANN_MIN_ROWS_SEARCH);

/// The process's recall sample rate as 1 in N searches (0: off), set at
/// every loop tick from the dc and global value, so searches read an
/// atomic, never the settings; tenants the loop serves here get their own
/// value (their scopes resolved) at each tick.
static SAMPLE_EVERY: AtomicU64 = AtomicU64::new(1000);

fn tenant_every() -> &'static RwLock<HashMap<u64, u64>> {
    static T: OnceLock<RwLock<HashMap<u64, u64>>> = OnceLock::new();
    T.get_or_init(|| RwLock::new(HashMap::new()))
}

fn every_of(rate: f64) -> u64 {
    if rate <= 0.0 || !rate.is_finite() {
        0
    } else {
        (1.0 / rate.min(1.0)).round().max(1.0) as u64
    }
}

/// 1 in how many graph searches is sampled (0: none).
pub(crate) fn sample_every() -> u64 {
    SAMPLE_EVERY.load(Ordering::Relaxed)
}

/// 1 in how many of `tenant`'s graph searches is sampled (0: none).
pub(crate) fn sample_every_for(tenant: u64) -> u64 {
    tenant_every()
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&tenant)
        .copied()
        .unwrap_or_else(sample_every)
}

pub(crate) fn set_sample_rate(rate: f64) {
    SAMPLE_EVERY.store(every_of(rate), Ordering::Relaxed);
}

/// `vector.recall_sample_rate` for `tenant` (`None`: it left this node).
pub(crate) fn set_tenant_sample_rate(tenant: u64, rate: Option<f64>) {
    let mut m = tenant_every()
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    match rate {
        Some(r) => {
            m.insert(tenant, every_of(r));
        }
        None => {
            m.remove(&tenant);
        }
    }
}

/// `vector.recall_sample_rate` at `tenant`'s scopes (its catalog `cat`).
pub(crate) fn tenant_sample_rate(svc: &TenantServices, cat: &TenantCatalog) -> f64 {
    svc.settings.get(
        &RECALL_SAMPLE_RATE,
        &cat.setting_ctx(&svc.dc),
        Some(&cat.settings),
    )
}

/// `vector.auto_ann` as the loop takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Build, validate and serve without asking.
    On,
    /// `recommend` or `approve`: the approvals inbox first.
    Ask,
    /// Nothing new; existing automatic graphs stay.
    Off,
}

impl Mode {
    pub(crate) fn of(s: &str) -> Self {
        match s {
            "on" => Self::On,
            "off" => Self::Off,
            _ => Self::Ask,
        }
    }
}

/// The loop's settings for one tenant.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Settings {
    /// The `auto_index.*` keys the loop shares.
    pub auto: AutoIndexSettings,
    /// `vector.min_recall`.
    pub min_recall: f64,
    /// `vector.ann_min_rows_search`.
    pub min_rows: u64,
    /// `vector.default_m`.
    pub default_m: usize,
}

/// The loop's settings for the tenant whose catalog is `cat`, at the
/// tenant scope.
pub(crate) fn of(svc: &TenantServices, cat: &TenantCatalog) -> Settings {
    let ctx = cat.setting_ctx(&svc.dc);
    let s = &svc.settings;
    let get_u = |x: &Setting<u64>| s.get(x, &ctx, Some(&cat.settings));
    Settings {
        auto: crate::autoindex::settings_of(svc, cat),
        min_recall: s
            .get(
                &crate::http::model_settings::VECTOR_MIN_RECALL,
                &ctx,
                Some(&cat.settings),
            )
            .clamp(0.0, 1.0),
        min_rows: get_u(&ANN_MIN_ROWS_SEARCH),
        default_m: usize::try_from(get_u(&crate::http::model_settings::VECTOR_DEFAULT_M))
            .unwrap_or(16),
    }
}

/// `vector.auto_ann` for table `object` of database `db` (the table's own
/// value, else its database's, tenant's, ...).
pub(crate) fn mode_of(
    svc: &TenantServices,
    cat: &TenantCatalog,
    db: DbId,
    object: ObjectId,
) -> Mode {
    let mut ctx = cat.setting_ctx(&svc.dc);
    ctx.db = Some(db);
    ctx.object = Some(object);
    Mode::of(&svc.settings.get(
        &sprig_approvals::settings::VECTOR_AUTO_ANN,
        &ctx,
        Some(&cat.settings),
    ))
}

/// The dc and global `vector.recall_sample_rate` (searches don't know
/// their tenant's settings; a tenant value applies to its loop's
/// measurements only).
pub(crate) fn refresh_process(svc: &TenantServices) {
    let ctx = sprig_settings::SettingCtx::process(&svc.dc);
    set_sample_rate(svc.settings.get(&RECALL_SAMPLE_RATE, &ctx, None));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_become_one_in_n() {
        set_sample_rate(0.001);
        assert_eq!(sample_every(), 1000);
        set_sample_rate(1.0);
        assert_eq!(sample_every(), 1);
        set_sample_rate(0.0);
        assert_eq!(sample_every(), 0);
        set_sample_rate(0.3);
        assert_eq!(sample_every(), 3);
        set_sample_rate(0.001);
        set_tenant_sample_rate(93_000_000_001, Some(0.5));
        assert_eq!(sample_every_for(93_000_000_001), 2);
        assert_eq!(sample_every_for(93_000_000_002), sample_every());
        set_tenant_sample_rate(93_000_000_001, None);
        assert_eq!(sample_every_for(93_000_000_001), sample_every());
        assert_eq!(Mode::of("on"), Mode::On);
        assert_eq!(Mode::of("recommend"), Mode::Ask);
        assert_eq!(Mode::of("approve"), Mode::Ask);
        assert_eq!(Mode::of("off"), Mode::Off);
    }

    #[test]
    fn keys_are_valid() {
        sprig_settings::Registry::new([
            &RECALL_SAMPLE_RATE as &dyn sprig_settings::AnySetting,
            &ANN_MIN_ROWS_SEARCH,
        ])
        .unwrap_or_else(|e| panic!("{e}"));
    }
}
