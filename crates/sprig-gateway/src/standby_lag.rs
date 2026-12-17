//! Learner lag of the standby replicas this node holds (N3 M18 step 4,
//! SE2103), published to its DC's controller.
//!
//! Every [`PUBLISH`], for each unit whose standby copy in this DC
//! (`standby-units/`, SE2101) names this node as a standby, the replica's
//! own measure (`sprig_raft::Node::lead_lag`: now minus the last time it
//! held every write its leader had acknowledged when it last heard from
//! it). The measure needs nothing from the home DC, so it keeps rising
//! when that DC is gone. A replica not caught up once, or not created yet,
//! is unbounded.
//!
//! Each bounded lag is observed in `sprig_node_learner_lag_seconds`; the
//! whole set goes to this DC's tier as `standby-lag/<raft id>`
//! ([`sprig_catalog::standby_lag`]), where the DC leader's `standby_lag`
//! loop turns it into the tenants' lag and the RPO check.
//!
//! Runs only with the cluster across DCs (`SPRIGDB_ENGINE_MULTI_DC`).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use sprig_catalog::standby_lag::{self, NodeLags, PUBLISH, UnitLag};
use sprig_catalog::units::UnitDirectory;
use sprig_meta::MetaStore;

/// What this node holds as standbys now, and their lag.
#[must_use]
pub fn measure(node: &sprig_raft::Node, standbys: &UnitDirectory, at_ms: u64) -> NodeLags {
    let me = node.id();
    let mut units: Vec<UnitLag> = standbys
        .all()
        .into_iter()
        .filter(|d| d.is_standby(me))
        .map(|d| UnitLag {
            tenant: d.tenant,
            unit: d.unit,
            lag_ms: node
                .lead_lag(d.unit)
                .map(|l| u64::try_from(l.as_millis()).unwrap_or(u64::MAX)),
        })
        .collect();
    units.sort_by_key(|u| (u.tenant, u.unit));
    NodeLags { at_ms, units }
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Starts the publisher (module docs) until `stop`.
pub fn start(dc: Arc<dyn MetaStore>, stop: sprig_common::CancellationToken) {
    tokio::spawn(async move {
        let mut failing = false;
        // A node holding no standby writes its empty record once.
        let mut wrote_empty = false;
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(PUBLISH) => {}
            }
            let (Some(node), Some(dir)) = (
                crate::node_engine::raft_node(),
                crate::node_engine::standby_directory(),
            ) else {
                continue;
            };
            let lags = measure(&node, &dir, wall_ms());
            for u in &lags.units {
                if let Some(ms) = u.lag_ms {
                    #[allow(clippy::cast_precision_loss)] // milliseconds as seconds
                    metrics::histogram!("sprig_node_learner_lag_seconds")
                        .record(ms as f64 / 1_000.0);
                }
            }
            #[allow(clippy::cast_precision_loss)] // a count
            metrics::gauge!("sprig_node_standbys_unbounded")
                .set(lags.units.iter().filter(|u| u.lag_ms.is_none()).count() as f64);
            if lags.units.is_empty() && wrote_empty {
                continue;
            }
            match standby_lag::publish(dc.as_ref(), node.id(), &lags).await {
                Ok(()) => {
                    failing = false;
                    wrote_empty = lags.units.is_empty();
                }
                Err(e) if !failing => {
                    failing = true;
                    tracing::warn!(error = %e, "standby lag: not published to this DC's controller");
                }
                Err(_) => {}
            }
        }
    });
}
