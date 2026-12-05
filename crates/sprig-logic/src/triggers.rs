//! The gateway's mapping of validation `CHECK` failures, and the settings
//! and retry backoff of the message-trigger runner (`crate::msgrun`).
//!
//! (The MariaDB-era after-commit trigger runner, which read each binding's
//! feed subscription `logic:b<binding>` from the cluster binlogs, and its
//! `maria` apply side went in P3 slice 18 with the binlog feed. Bindings
//! still name their subscription with [`subscription_name`].)

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use sprig_common::{ErrorKind, Result, SprigCode, SprigError};

/// The feed subscription of a binding.
#[must_use]
pub fn subscription_name(binding: u64) -> String {
    format!("logic:b{binding}")
}

/// The binding of a subscription name, if it is a logic one.
#[must_use]
pub fn binding_of(subscription: &str) -> Option<u64> {
    subscription.strip_prefix("logic:b")?.parse().ok()
}

// ---- CHECK failures (validations) ------------------------------------------

static CHECKS: LazyLock<Mutex<HashMap<String, (String, String)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static LOADED: LazyLock<Mutex<std::collections::HashSet<u64>>> =
    LazyLock::new(|| Mutex::new(std::collections::HashSet::new()));

/// Whether this process still has to load `tenant`'s validation messages
/// ([`load_checks`]); marks it loaded.
#[must_use]
pub fn checks_wanted(tenant: u64) -> bool {
    LOADED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(tenant)
}

/// Remembers a validation's `CHECK` constraint: its validation and
/// message, for [`map_check_error`].
pub fn remember_check(constraint: &str, validation: &str, message: &str) {
    CHECKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(
            constraint.to_owned(),
            (validation.to_owned(), message.to_owned()),
        );
}

/// The `sprig_lc<b>_v<v>` constraint a 4025 message names.
#[must_use]
pub fn check_constraint_of(message: &str) -> Option<String> {
    let at = message.find("sprig_lc")?;
    let name: String = message[at..]
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    let rest = name.strip_prefix("sprig_lc")?;
    let (b, v) = rest.split_once("_v")?;
    (b.parse::<u64>().is_ok() && v.parse::<u64>().is_ok()).then_some(name)
}

/// A validation's `CHECK` failure (4025 or 3819 on `sprig_lc<b>_v<v>`) as 39863
/// with the validation's message; any other error unchanged. A
/// constraint this process hasn't seen deployed gets a message naming it.
#[must_use]
pub fn map_check_error(e: SprigError) -> SprigError {
    // 4025 (`CONSTRAINT x failed`) or, on 11.8, 3819 (`Check constraint
    // 'x' is violated`).
    // MariaDB's answer (a backend's), or the engine's own (a validation's
    // `CHECK` form on an engine table).
    if !matches!(
        e.kind,
        ErrorKind::Backend {
            errno: 4025 | 3819,
            ..
        } | ErrorKind::Standard {
            errno: 4025 | 3819,
            ..
        }
    ) {
        return e;
    }
    let Some(name) = check_constraint_of(&e.message) else {
        return e;
    };
    let known = CHECKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&name)
        .cloned();
    let msg = if let Some((_, m)) = known {
        m
    } else {
        // Deployed through another gateway: every tenant reloads its
        // messages at its next statement.
        LOADED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        format!("rejected by a validation (constraint {name})")
    };
    SprigError::new(SprigCode::LogicValidationFailed, msg)
}

/// Loads every `CHECK` validation of a tenant catalog into the registry
/// [`map_check_error`] reads.
///
/// # Errors
/// 39070 or a backend error.
pub async fn load_checks(c: &mut dyn sprig_catalog::records::RecordTx) -> Result<usize> {
    let rows = crate::LogicStore::default().check_validations(c).await?;
    let n = rows.len();
    for (b, v, name, msg) in rows {
        remember_check(
            &crate::enforce::check_name(b, v),
            &name,
            msg.as_deref().unwrap_or("rejected by a validation"),
        );
    }
    Ok(n)
}

/// The runner's settings (`logic.trigger_*`).
#[derive(Debug, Clone)]
pub struct RunOpts {
    /// `logic.trigger_lanes`.
    pub lanes: usize,
    /// `logic.trigger_max_attempts`.
    pub max_attempts: u32,
    /// `logic.trigger_retry_initial_ms`.
    pub retry_initial: Duration,
    /// `logic.trigger_retry_max_ms`.
    pub retry_max: Duration,
    /// How often the checkpoint is acknowledged.
    pub ack_every: Duration,
    /// Items read ahead of the checkpoint at most.
    pub max_in_flight: usize,
    /// Resolves these settings again while a runner runs (a worker's live
    /// settings): attempts and retry waits follow it at each failure;
    /// lanes stay as they started. `None` keeps them fixed.
    pub live: Option<LiveRunOpts>,
}

/// `logic.trigger_budget_ms` as it resolves now, for a job that keeps
/// running while the setting changes.
#[derive(Clone)]
pub struct LiveBudget(pub std::sync::Arc<dyn Fn() -> std::time::Duration + Send + Sync>);

impl std::fmt::Debug for LiveBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LiveBudget")
    }
}

/// A source of [`RunOpts`] as they resolve now.
#[derive(Clone)]
pub struct LiveRunOpts(pub std::sync::Arc<dyn Fn() -> RunOpts + Send + Sync>);

impl std::fmt::Debug for LiveRunOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LiveRunOpts")
    }
}

impl RunOpts {
    /// The settings as they are now: [`RunOpts::live`]'s, else these.
    #[must_use]
    pub fn current(&self) -> RunOpts {
        match &self.live {
            Some(l) => (l.0)(),
            None => self.clone(),
        }
    }
}

impl Default for RunOpts {
    fn default() -> Self {
        Self {
            lanes: 8,
            max_attempts: 10,
            retry_initial: Duration::from_secs(1),
            retry_max: Duration::from_secs(300),
            ack_every: Duration::from_secs(1),
            max_in_flight: 10_000,
            live: None,
        }
    }
}

/// The delay before attempt `n + 1` (`n` failures so far): doubling from
/// `initial`, capped at `max`, with up to 25% jitter drawn from `seed`
/// (the event's key: deterministic, and different per event).
#[must_use]
pub fn backoff(n: u32, initial: Duration, max: Duration, seed: &str) -> Duration {
    let base = initial
        .saturating_mul(1u32 << n.saturating_sub(1).min(20))
        .min(max);
    let jitter = {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (n, seed).hash(&mut h);
        h.finish() % 250
    };
    base + base.mul_f64(f64::from(u32::try_from(jitter).unwrap_or(0)) / 1000.0)
}

#[cfg(test)]
mod tests;
