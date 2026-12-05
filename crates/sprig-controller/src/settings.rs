//! The settings the controller runtime and the job scheduler read,
//! declared next to the code, and a typed snapshot of them.
//!
//! The one slot key left is automatic indexing's build key,
//! `auto_index.max_builds_per_cluster`, `sprig-advisor`'s
//! ([`MAX_BUILDS_PER_CLUSTER`]), registered there once. (The mover's copy
//! key went with the MariaDB mover in P3 slice 13, the recovery key in slice
//! 5d.)
//!
//! The engine balancer's and least-busy placement's keys (the
//! `unit_balance` loop, `least_busy`, `decisions`) are declared here too,
//! with the names, defaults, scopes and bounds they had in the balancer crate
//! (deleted in P3 slice 15).
//!
//! Until the etcd mirror of settings lands, the role
//! runs on [`ControlSettings::default`]; the runtime reads the snapshot
//! through a `watch` channel so live values need no restart.

use std::borrow::Cow;
use std::time::Duration;

pub use sprig_advisor::autoindex::settings::MAX_BUILDS_PER_CLUSTER;
use sprig_common::ids::DcId;
use sprig_settings::{Apply, HardBounds, MemSettings, Scopes, Setting, SettingCtx};

/// Dc and global.
const PROCESS: Scopes = Scopes::PROCESS;
/// Cluster, dc and global.
const OPS: Scopes = Scopes::OPERATIONAL;
/// Tenant and global.
const TENANT_GLOBAL: Scopes = Scopes(0b10_0100);

macro_rules! key {
    ($(#[$doc:meta])* $name:ident: $t:ty = $key:literal, $default:expr, $scopes:expr, $min:expr, $max:expr, $owner:literal, $text:literal) => {
        $(#[$doc])*
        pub static $name: Setting<$t> = Setting {
            key: $key,
            default: $default,
            scopes: $scopes,
            hard: HardBounds::range($min, $max),
            apply: Apply::Live,
            operator_only: true,
            owner: $owner,
            doc: $text,
        };
        sprig_settings::register!($name);
    };
}

key! {
    /// `control.resync_seconds`.
    RESYNC_SECONDS: u64 = "control.resync_seconds", 300, PROCESS, 1, 86_400, 23,
    "Full resync period of every loop"
}
key! {
    /// `control.job_max_attempts`.
    JOB_MAX_ATTEMPTS: u32 = "control.job_max_attempts", 10, PROCESS, 1, 1000, 23,
    "Attempts before a job fails"
}
key! {
    /// `control.tenant_jobs_per_hour`.
    TENANT_JOBS_PER_HOUR: u32 = "control.tenant_jobs_per_hour", 12, PROCESS, 1, 10_000, 23,
    "Automatic jobs a tenant may start per hour"
}
key! {
    /// `control.leader_lease_seconds`.
    LEADER_LEASE_SECONDS: u64 = "control.leader_lease_seconds", 5, PROCESS, 2, 600, 23,
    "DC leader session TTL; used at the next campaign"
}
key! {
    /// `control.etcd_member_refresh_seconds`: endpoint discovery's period
    /// (`sprig_meta::discovery`).
    ETCD_MEMBER_REFRESH_SECONDS: u64 = "control.etcd_member_refresh_seconds", 60, PROCESS, 1, 3600, 23,
    "Endpoint discovery period"
}
key! {
    /// `control.global_leader_lease_seconds`.
    GLOBAL_LEADER_LEASE_SECONDS: u64 = "control.global_leader_lease_seconds", 15, Scopes(0b10_0000), 2, 600, 23,
    "Global leader session TTL"
}
key! {
    /// `meta.request_timeout_ms`.
    REQUEST_TIMEOUT_MS: u64 = "meta.request_timeout_ms", 2000, PROCESS, 100, 60_000, 23,
    "Timeout per etcd request"
}
key! {
    /// `tenant.max_depth`: the deepest tenant tree (root at depth 0).
    TENANT_MAX_DEPTH: u32 = "tenant.max_depth", 64, Scopes(0b10_0000), 1, 4096, 23,
    "Deepest tenant tree (root at depth 0)"
}

key! {
    /// `tenant.id_min`: the lowest tenant id this deployment allocates.
    /// The id counter starts here, and only `t<id>_` schemas inside the
    /// range raise it.
    TENANT_ID_MIN: u64 = "tenant.id_min", 1, Scopes(0b10_0000), 1, i64::MAX, 23,
    "Lowest tenant id this deployment allocates"
}
key! {
    /// `tenant.id_max`: the highest tenant id this deployment allocates;
    /// past it, tenant creation fails with 39080.
    #[allow(clippy::cast_sign_loss)] // i64::MAX is positive
    TENANT_ID_MAX: u64 = "tenant.id_max", i64::MAX as u64, Scopes(0b10_0000), 1, i64::MAX, 23,
    "Highest tenant id this deployment allocates"
}

/// `balancer.mode`: `auto`, `approve`, `recommend`, `dry_run` or `off`
/// (the `unit_balance` loop, per DC). Tenant and cluster scopes went with
/// the cluster balancer, the only reader of them.
pub static BALANCER_MODE: Setting<Cow<'static, str>> = Setting {
    key: "balancer.mode",
    default: Cow::Borrowed("auto"),
    scopes: PROCESS,
    hard: HardBounds::one_of(&["auto", "approve", "recommend", "dry_run", "off"]),
    apply: Apply::Live,
    operator_only: true,
    owner: 11,
    doc: "auto, approve (held for approval), recommend, dry_run or off",
};
sprig_settings::register!(BALANCER_MODE);

key! {
    /// `balancer.interval_seconds`: the `unit_balance` and `dc_load`
    /// loops' period.
    BALANCER_INTERVAL_SECONDS: u64 = "balancer.interval_seconds", 60, PROCESS, 5, 86_400, 11,
    "Planning period"
}
key! {
    /// `balancer.shard_cooldown_hours`: between moves of one unit (per DC;
    /// tenant and cluster scopes went with the cluster balancer).
    SHARD_COOLDOWN_HOURS: u64 = "balancer.shard_cooldown_hours", 24, PROCESS, 0, 8760, 11,
    "Between moves of one shard"
}
key! {
    /// `balancer.max_concurrent_moves_per_dc`: unit moves pending at once.
    MAX_CONCURRENT_MOVES_PER_DC: u32 = "balancer.max_concurrent_moves_per_dc", 4, PROCESS, 0, 1000, 11,
    "Moves at once per DC"
}

/// `placement.least_busy_weights` ([`crate::least_busy::LeastBusyWeights`]).
pub static LEAST_BUSY_WEIGHTS: Setting<Cow<'static, str>> = Setting {
    key: "placement.least_busy_weights",
    default: Cow::Borrowed("storage=0.4,cpu=0.4,connections=0.2"),
    scopes: PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 11,
    doc: "Spare-capacity weights when no cluster clearly wins (also across DCs)",
};
sprig_settings::register!(LEAST_BUSY_WEIGHTS);

key! {
    /// `decisions.retention_days`: the decision log's retention.
    DECISIONS_RETENTION_DAYS: u32 = "decisions.retention_days", 180, TENANT_GLOBAL, 1, 36_500, 11,
    "Decision log retention"
}
key! {
    /// `recovery.stability_minutes`: how long a DC stays active before
    /// least-busy placement counts it as stable.
    RECOVERY_STABILITY_MINUTES: u64 = "recovery.stability_minutes", 60, OPS, 0, 10_080, 25,
    "Healthy time before a recovered cluster receives shards by rebalancing"
}

/// A snapshot of the controller's keys, resolved for one DC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlSettings {
    /// Full resync period of every loop.
    pub resync: Duration,
    /// Attempts before a job fails.
    pub job_max_attempts: u32,
    /// Automatic jobs a tenant may start per hour (the DC's value; the
    /// tenant scope needs the catalog).
    pub tenant_jobs_per_hour: u32,
    /// DC leader session TTL.
    pub leader_lease: Duration,
    /// Global leader session TTL.
    pub global_leader_lease: Duration,
    /// Timeout per etcd request.
    pub request_timeout: Duration,
    /// `build` slots per cluster.
    pub max_builds_per_cluster: u32,
}

impl Default for ControlSettings {
    /// The built-in defaults.
    fn default() -> Self {
        Self {
            resync: Duration::from_secs(RESYNC_SECONDS.default),
            job_max_attempts: JOB_MAX_ATTEMPTS.default,
            tenant_jobs_per_hour: TENANT_JOBS_PER_HOUR.default,
            leader_lease: Duration::from_secs(LEADER_LEASE_SECONDS.default),
            global_leader_lease: Duration::from_secs(GLOBAL_LEADER_LEASE_SECONDS.default),
            request_timeout: Duration::from_millis(REQUEST_TIMEOUT_MS.default),
            max_builds_per_cluster: MAX_BUILDS_PER_CLUSTER.default,
        }
    }
}

impl ControlSettings {
    /// Resolves every key for the DC `dc`.
    #[must_use]
    pub fn resolve(settings: &MemSettings<'_>, dc: &DcId) -> Self {
        let ctx = SettingCtx::process(dc);
        Self {
            resync: Duration::from_secs(settings.get(&RESYNC_SECONDS, &ctx)),
            job_max_attempts: settings.get(&JOB_MAX_ATTEMPTS, &ctx),
            tenant_jobs_per_hour: settings.get(&TENANT_JOBS_PER_HOUR, &ctx),
            leader_lease: Duration::from_secs(settings.get(&LEADER_LEASE_SECONDS, &ctx)),
            global_leader_lease: Duration::from_secs(
                settings.get(&GLOBAL_LEADER_LEASE_SECONDS, &ctx),
            ),
            request_timeout: Duration::from_millis(settings.get(&REQUEST_TIMEOUT_MS, &ctx)),
            max_builds_per_cluster: settings.get(&MAX_BUILDS_PER_CLUSTER, &ctx),
        }
    }
}

#[cfg(test)]
mod tests {
    use sprig_settings::{Level, Registry, Value};

    use super::*;

    #[test]
    fn keys_are_registered_and_resolve() {
        let reg = Registry::global().unwrap();
        for k in [
            "control.resync_seconds",
            "control.job_max_attempts",
            "control.tenant_jobs_per_hour",
            "control.leader_lease_seconds",
            "balancer.mode",
            "balancer.interval_seconds",
            "balancer.shard_cooldown_hours",
            "balancer.max_concurrent_moves_per_dc",
            "placement.least_busy_weights",
            "decisions.retention_days",
            "recovery.stability_minutes",
        ] {
            assert!(reg.get(k).is_some(), "{k}");
        }
        let mut s = MemSettings::new(reg);
        let dc = DcId::new("mum1").unwrap();
        assert_eq!(
            ControlSettings::resolve(&s, &dc),
            ControlSettings::default()
        );
        s.set_value(
            Level::Dc,
            &SettingCtx::process(&dc),
            "control.job_max_attempts",
            &Value::Int(3),
        )
        .unwrap();
        assert_eq!(ControlSettings::resolve(&s, &dc).job_max_attempts, 3);
        // Hard bounds refuse a balancer mode that doesn't exist.
        assert!(
            s.set_value(
                Level::Dc,
                &SettingCtx::process(&dc),
                "balancer.mode",
                &Value::Str("fast".into())
            )
            .is_err()
        );
    }
}
