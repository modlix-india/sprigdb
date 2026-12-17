//! The DC lease's `failover.*` keys, and a typed snapshot.
//!
//! `recovery.stability_minutes` is least-busy placement's, declared in
//! [`crate::settings`].
//! (`recovery.max_rebuilds_per_cluster`, the scheduler's rebuild slots,
//! went in P3 slice 5d; the tenant DC failover's keys (`standby_dcs`,
//! `min_sites`, the observers', `recovery.*` traffic steps, ...) with it in
//! slice 13. `failover.rpo_seconds` is back for N3's learner lag, SE2103.)

use std::borrow::Cow;
use std::time::Duration;

use sprig_common::ids::DcId;
use sprig_settings::{Apply, HardBounds, MemSettings, Scopes, Setting, SettingCtx};

/// Tenant, cluster, dc and global.
const TCDG: Scopes = Scopes(0b11_1100);
/// Dc and global.
const DG: Scopes = Scopes::PROCESS;

macro_rules! key {
    ($(#[$doc:meta])* $name:ident: $t:ty = $key:literal, $default:expr, $scopes:expr, $min:expr, $max:expr, $text:literal) => {
        $(#[$doc])*
        pub static $name: Setting<$t> = Setting {
            key: $key,
            default: $default,
            scopes: $scopes,
            hard: HardBounds::range($min, $max),
            apply: Apply::Live,
            operator_only: true,
            owner: 25,
            doc: $text,
        };
        sprig_settings::register!($name);
    };
}

/// `failover.mode`: `auto`, or `manual` (the dry run).
pub static MODE: Setting<Cow<'static, str>> = Setting {
    key: "failover.mode",
    default: Cow::Borrowed("auto"),
    scopes: TCDG,
    hard: HardBounds::one_of(&["auto", "approve", "manual"]),
    apply: Apply::Live,
    operator_only: true,
    owner: 25,
    doc: "auto, approve (held for approval; global scope only) or manual (the dry run)",
};
sprig_settings::register!(MODE);

/// `failover.self_fence`: false also disables automatic DC failover.
pub static SELF_FENCE: Setting<bool> = Setting {
    key: "failover.self_fence",
    default: true,
    scopes: DG,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 25,
    doc: "False also disables automatic DC failover",
};
sprig_settings::register!(SELF_FENCE);

key! {
    /// `failover.dc_lease_seconds`.
    DC_LEASE_SECONDS: u64 = "failover.dc_lease_seconds", 10, DG, 2, 600,
    "DC lease TTL"
}
key! {
    /// `failover.fence_lead_ms`.
    FENCE_LEAD_MS: u64 = "failover.fence_lead_ms", 3000, DG, 100, 600_000,
    "Fence this long before a lease could expire"
}
key! {
    /// `failover.watchdog_ms` (read by gateways and workers by name).
    WATCHDOG_MS: u64 = "failover.watchdog_ms", 1000, DG, 50, 60_000,
    "Stall that triggers a direct fence"
}
key! {
    /// `failover.rpo_seconds` (SE2103): read per tenant by the standby DC's
    /// `standby_lag` loop.
    RPO_SECONDS: u64 = "failover.rpo_seconds", 5, Scopes::TREE, 0, 86_400,
    "Most data loss, in seconds of a standby's learner lag, a tenant accepts on an automatic DC failover; the standby DC's controller counts tenants whose lag is over it in sprig_controller_tenants_over_rpo. Needs SPRIGDB_ENGINE_MULTI_DC"
}

/// A snapshot of the DC lease's keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverSettings {
    /// `failover.mode = manual` at the DC or global scope.
    pub manual: bool,
    /// `failover.dc_lease_seconds`.
    pub dc_lease: Duration,
    /// `failover.fence_lead_ms`.
    pub fence_lead: Duration,
    /// `failover.self_fence`.
    pub self_fence: bool,
    /// `failover.watchdog_ms`.
    pub watchdog: Duration,
}

impl Default for FailoverSettings {
    fn default() -> Self {
        Self {
            manual: false,
            dc_lease: Duration::from_secs(DC_LEASE_SECONDS.default),
            fence_lead: Duration::from_millis(FENCE_LEAD_MS.default),
            self_fence: SELF_FENCE.default,
            watchdog: Duration::from_millis(WATCHDOG_MS.default),
        }
    }
}

impl FailoverSettings {
    /// Resolves every key for `dc`.
    #[must_use]
    pub fn resolve(settings: &MemSettings<'_>, dc: &DcId) -> Self {
        let cx = SettingCtx::process(dc);
        Self {
            manual: settings.get(&MODE, &cx) == "manual",
            dc_lease: Duration::from_secs(settings.get(&DC_LEASE_SECONDS, &cx)),
            fence_lead: Duration::from_millis(settings.get(&FENCE_LEAD_MS, &cx)),
            self_fence: settings.get(&SELF_FENCE, &cx),
            watchdog: Duration::from_millis(settings.get(&WATCHDOG_MS, &cx)),
        }
    }

    /// The DC lease options these settings give.
    #[must_use]
    pub fn lease_opts(&self) -> sprig_meta::dclease::DcLeaseOpts {
        let mut o = sprig_meta::dclease::DcLeaseOpts::new(self.dc_lease, self.fence_lead);
        o.self_fence = self.self_fence;
        // Across data centres with self-fencing on, each grant is confirmed
        // by a keep-alive sent after its request arrived (SE2104).
        o.confirm = self.self_fence && sprig_common::dcfence::multi_dc();
        o
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_follow_the_book() {
        let s = FailoverSettings::default();
        assert_eq!(s.dc_lease, Duration::from_secs(10));
        assert_eq!(s.fence_lead, Duration::from_secs(3));
        assert_eq!(s.lease_opts().period, Duration::from_millis(2500));
    }
}
