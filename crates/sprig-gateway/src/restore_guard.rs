//! Tenants an unfinished restore holds (SE1960–SE1969): until a restore
//! into the tenant finishes or an operator cancels it
//! ([`sprig_backup::unfinished`]), clients get 39561
//! (`ER_SPRIG_RESTORE_UNFINISHED`) on every protocol.
//!
//! - **Logins** read the tenant's mark from this node's replica of its unit
//!   ([`GuardedTenants`], around the directory every login reads): MySQL,
//!   MariaDB, MongoDB, Redis, Bolt, Kafka, AMQP and the native port through
//!   the login service (passwords and tokens alike), HTTP and gRPC through
//!   basic credentials, API keys and every use of a session's access token
//!   (Studio's included), external tokens and second factors. A login is
//!   refused before its credentials are checked: the stopped restore
//!   removed or replaced the tenant's accounts. The node a login reaches is
//!   the one serving the tenant (a leader or a replica, `crate::forward`),
//!   so it holds the mark.
//! - **Sessions without a fresh login**: a Redis session following its
//!   tenant's leader (SE1872), a leader's shadow sessions on a replica and
//!   connections handed over with their principal check [`check`] when
//!   they are rebuilt.
//! - **Sessions already open**: every [`WATCH_EVERY`] this node looks at
//!   the tenants with sessions here. A marked tenant's table sessions
//!   (MySQL, MariaDB, Bolt, native) close at their next command, inside a
//!   transaction too, with 39561; its other connections (Redis, MongoDB)
//!   close. A restore marks its target before its first write and leads
//!   every target unit here (SE1683), where the tenant's sessions run.
//! - Internal work (backups, archive passes, the controller's catalog
//!   repair over the catalog peer service, triggers' and feeds' own reads)
//!   is not refused.
//! - `sprig_backup_restores_unfinished`: marked tenants whose unit this
//!   node leads (every marked tenant on an engine that doesn't replicate).

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use sprig_auth::account::{TenantDirectory, TenantInfo, TenantResidency};
use sprig_common::ids::TenantId;
use sprig_common::{CancellationToken, Result};
use sprig_engine::Engine;

use crate::session::SessionTable;

/// How often open sessions are checked.
pub const WATCH_EVERY: Duration = Duration::from_millis(250);

/// How often the gauge is recomputed.
const GAUGE_EVERY: Duration = Duration::from_secs(15);

static ENGINE: OnceLock<Engine> = OnceLock::new();

/// Gives the guard the node's engine (called when it opens).
pub(crate) fn set_engine(e: &Engine) {
    let _ = ENGINE.set(e.clone());
}

/// Tenant `tenant`'s unfinished restore as this node's replica holds it;
/// `None` when it has none, or the engine isn't open here.
#[must_use]
pub fn unfinished(tenant: u64) -> Option<sprig_backup::unfinished::Mark> {
    let e = ENGINE.get()?;
    match sprig_backup::unfinished::get(e, tenant) {
        Ok(m) => m,
        Err(err) => {
            tracing::warn!(tenant, error = %err, "restore guard: the tenant's mark can't be read");
            None
        }
    }
}

/// `Err(39561)` while an unfinished restore holds `tenant`.
///
/// # Errors
/// 39561.
pub fn check(tenant: TenantId) -> Result<()> {
    match unfinished(tenant.0) {
        Some(m) => Err(sprig_backup::unfinished::refusal(&m)),
        None => Ok(()),
    }
}

/// The directory logins read, with each tenant's unfinished restore from
/// this node's replica ([`TenantInfo::restore_unfinished`]).
pub(crate) struct GuardedTenants(pub(crate) Arc<dyn TenantDirectory>);

#[async_trait::async_trait]
impl TenantDirectory for GuardedTenants {
    async fn lookup(&self, name: &str) -> Result<Option<TenantInfo>> {
        let mut t = self.0.lookup(name).await?;
        if t.as_ref().is_some_and(|t| t.can_log_in) && ENGINE.get().is_none() {
            // The first login after a start opens the engine (its catalog
            // load would, a moment later): its mark counts from the first.
            let _ = tokio::task::spawn_blocking(crate::node_engine::engine).await;
        }
        if let Some(t) = t.as_mut()
            && t.can_log_in
            && let Some(m) = unfinished(t.id.0)
        {
            t.restore_unfinished = Some(sprig_backup::unfinished::message(&m));
        }
        Ok(t)
    }

    async fn residency(&self, name: &str) -> Result<Option<TenantResidency>> {
        self.0.residency(name).await
    }
}

/// Closes the open sessions of marked tenants on this node and keeps the
/// gauge, until `stop`.
pub(crate) fn watch(sessions: Arc<SessionTable>, stop: CancellationToken) {
    tokio::spawn(async move {
        let mut gauge_at: Option<Instant> = None;
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(WATCH_EVERY) => {}
            }
            let Some(e) = ENGINE.get().cloned() else {
                continue;
            };
            let mut tenants: BTreeSet<u64> = sessions.tenants().into_iter().map(|t| t.0).collect();
            tenants.extend(crate::forward::watch::watched_tenants());
            for t in tenants {
                if t == 0 || unfinished(t).is_none() {
                    continue;
                }
                let n = sessions.close_restore_unfinished(TenantId(t))
                    + crate::forward::watch::close_watched(t);
                if n > 0 {
                    metrics::counter!("sprig_backup_restore_sessions_closed_total")
                        .increment(n as u64);
                    tracing::warn!(
                        tenant = t,
                        sessions = n,
                        "an unfinished restore holds the tenant: its sessions here close (39561)"
                    );
                }
            }
            if gauge_at.is_none_or(|at| at.elapsed() >= GAUGE_EVERY) {
                gauge_at = Some(Instant::now());
                let led = tokio::task::spawn_blocking(move || led_marks(&e))
                    .await
                    .unwrap_or(0);
                #[allow(clippy::cast_precision_loss)]
                metrics::gauge!("sprig_backup_restores_unfinished").set(led as f64);
            }
        }
    });
}

/// Marked tenants whose unit this node leads (all of them on an engine
/// that doesn't replicate).
fn led_marks(e: &Engine) -> usize {
    match sprig_backup::unfinished::list(e) {
        Ok(marks) => marks
            .iter()
            .filter(|m| {
                let u = Engine::unit_of_tenant(m.into);
                !e.is_replicated_unit(u) || e.leader_epoch(u) != 0
            })
            .count(),
        Err(err) => {
            tracing::warn!(error = %err, "restore guard: unfinished restores can't be listed");
            0
        }
    }
}
