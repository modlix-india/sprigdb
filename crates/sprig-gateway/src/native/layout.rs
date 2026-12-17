//! Where a tenant's data is served, for drivers that connect straight to it
//! (SE2495): the answer to a `layout` request on channel 0, and the address
//! a login is redirected to when its driver asks for redirects.
//!
//! Addresses are `host:port` of each node's native listener, from the node
//! registry (its record's address and its `native` listener port).

use std::time::Duration;

use sprig_proto_native::messages::{Layout, UnitLayout};

use crate::node_engine::{self, UnitLeader};
use crate::registry::GatewayRecord;

/// How long a layout waits for the node registry.
const REGISTRY_WAIT: Duration = Duration::from_secs(1);

/// The connection attribute a driver sets to be told where its tenant is
/// served (error 39502 naming the node) instead of having its login handed
/// there and relayed (SE2497).
pub(super) const REDIRECT_ATTR: &str = "sprig_redirect";

/// Whether the client's `Hello` asked for redirects.
pub(super) fn wants_redirect(attrs: &[(String, String)]) -> bool {
    attrs
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case(REDIRECT_ATTR) && matches!(v.trim(), "1" | "true"))
}

/// The registered nodes, or none when the registry is slow or absent.
async fn records() -> Vec<GatewayRecord> {
    let Some(host) = crate::forward::host() else {
        return Vec::new();
    };
    match tokio::time::timeout(REGISTRY_WAIT, host.peers.gateways()).await {
        Ok(Ok(recs)) => recs,
        _ => Vec::new(),
    }
}

/// `host:port` of node `n`'s native listener in `recs`, if registered.
fn addr_in(recs: &[GatewayRecord], n: u64) -> Option<String> {
    recs.iter()
        .find(|r| r.raft_node == Some(n))
        .and_then(|r| Some(format!("{}:{}", r.addr, r.listeners.get("native")?)))
}

/// `host:port` of node `n`'s native listener; empty when unknown.
pub(super) async fn node_addr(n: u64) -> String {
    addr_in(&records().await, n).unwrap_or_default()
}

/// The layout of `tenant`'s data as this node knows it now.
pub(super) async fn layout(tenant: Option<u64>) -> Layout {
    let recs = records().await;
    let me = node_engine::raft_id_from_env();
    let node = me.and_then(|m| addr_in(&recs, m)).unwrap_or_default();
    let Some(t) = tenant.filter(|t| *t != 0) else {
        return Layout {
            node,
            units: Vec::new(),
        };
    };
    let units = unit_layout(t, me, &recs).into_iter().collect();
    Layout { node, units }
}

/// The tenant's unit: its leader and copies. `None` where any node serves
/// it (one node, or a unit no replica has started yet).
fn unit_layout(tenant: u64, me: Option<u64>, recs: &[GatewayRecord]) -> Option<UnitLayout> {
    let leader = match node_engine::tenant_leader(tenant) {
        UnitLeader::Any => return None,
        UnitLeader::Here => me,
        UnitLeader::Node(n) => Some(n),
        UnitLeader::Unknown => None,
    };
    let addrs =
        |ids: &[u64]| -> Vec<String> { ids.iter().filter_map(|n| addr_in(recs, *n)).collect() };
    let (voters, learners) =
        if let Some(d) = node_engine::unit_directory().and_then(|d| d.get(tenant)) {
            (addrs(&d.voters), addrs(&d.learners))
        } else {
            // Units not placed per tenant: every node holds every unit.
            let all: Vec<u64> = recs.iter().filter_map(|r| r.raft_node).collect();
            (addrs(&all), Vec::new())
        };
    Some(UnitLayout {
        unit: tenant,
        leader: leader.and_then(|n| addr_in(recs, n)).unwrap_or_default(),
        voters,
        learners,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redirects_are_asked_for_by_attribute() {
        let a = |k: &str, v: &str| vec![(k.to_owned(), v.to_owned())];
        assert!(wants_redirect(&a("sprig_redirect", "1")));
        assert!(wants_redirect(&a("SPRIG_REDIRECT", "true")));
        assert!(!wants_redirect(&a("sprig_redirect", "0")));
        assert!(!wants_redirect(&a("application", "1")));
        assert!(!wants_redirect(&[]));
    }

    #[tokio::test]
    async fn a_node_without_replication_names_no_units() {
        // No Raft here: every unit is served where the client is.
        let l = layout(Some(7)).await;
        assert!(l.units.is_empty(), "{l:?}");
        let l = layout(None).await;
        assert!(l.units.is_empty(), "{l:?}");
    }
}
