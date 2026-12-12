//! One engine cluster across data centres (N3 M18 seam D1, SE2100).
//!
//! ```text
//! SPRIGDB_ENGINE_MULTI_DC=true (off by default: with it off nothing here runs)
//! at start, before placement: claim this node's Raft id in the global tier
//!   (/sprig/g/nodes/<raft id>); another node (another DC or gateway) with
//!   the id -> the node doesn't start (39998, naming both)
//! every 10 s:
//!   mirror this node's record into the global tier: its DC, Raft address,
//!     HTTP listener (the clock probe) and state (as its DC record says)
//!   read every DC's global node records: the Raft transport learns the
//!     nodes of other DCs from them (peers), and the clock probe measures
//!     its offset against every DC (clock)
//! ```
//!
//! A node's DC is the DC tier it registers in; its DC record carries it too
//! (`NodeRecord::dc`). The DC controller's verdicts (`dead`, `removed`)
//! reach the global record through the controller (`node_health`), so other
//! DCs see a node that is down. Revocations of node certificates already
//! live in the global tier (`/sprig/g/ca/revoked/`), so every DC refuses a
//! revoked node; certificates name `node-<raft id>`, which the unique id
//! space makes unambiguous across DCs.

use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use sprig_catalog::units::{self, GlobalNode};
use sprig_meta::{ListOpts, MetaStore, Record, Tier, Versioned};

use super::nodes;
use crate::node_engine;

/// Turns on the cluster across DCs (off by default).
pub const MULTI_DC_VAR: &str = "SPRIGDB_ENGINE_MULTI_DC";

/// How often the global record is mirrored and the others read.
const EVERY: Duration = Duration::from_secs(10);

/// Whether the cluster spans DCs ([`MULTI_DC_VAR`]).
#[must_use]
pub fn on() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| on_from(|k| std::env::var(k).ok()))
}

fn on_from(lookup: impl Fn(&str) -> Option<String>) -> bool {
    match lookup(MULTI_DC_VAR).as_deref().map(str::trim) {
        Some("true" | "1" | "yes" | "on") => true,
        None | Some("" | "false" | "0" | "no" | "off") => false,
        Some(other) => {
            tracing::warn!(
                value = other,
                "{MULTI_DC_VAR} must be true or false; taken as false"
            );
            false
        }
    }
}

/// The DC of a DC tier (empty for the global tier).
#[must_use]
pub fn dc_of(store: &dyn MetaStore) -> String {
    match store.tier() {
        Tier::Dc(dc) => dc.to_string(),
        Tier::Global => String::new(),
    }
}

/// With the cluster across DCs: claims this node's Raft id across the
/// installation before it places anything. Does nothing when off or on a
/// one-node engine.
///
/// # Errors
/// 39998 naming both nodes when another node holds the id (the node must
/// not start); the store's.
pub async fn claim(
    global: &dyn MetaStore,
    dc: &dyn MetaStore,
    gateway_id: &str,
) -> sprig_common::Result<()> {
    let Some(id) = node_engine::raft_id_from_env() else {
        return Ok(());
    };
    if !on() {
        return Ok(());
    }
    let rec = units::claim_raft_id(global, id, &dc_of(dc), gateway_id).await?;
    tracing::info!(node = id, dc = %rec.dc, "raft: this node's id is claimed across the installation");
    Ok(())
}

/// Every DC's nodes as last read from the global tier.
static GLOBAL: RwLock<Vec<GlobalNode>> = RwLock::new(Vec::new());

/// Every DC's nodes as last read from the global tier (empty when off).
#[must_use]
pub fn global_nodes() -> Vec<GlobalNode> {
    GLOBAL
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// The DC of node `id`: from the global records, else this DC's when this
/// DC's records hold it. `None` when unknown.
#[must_use]
pub fn dc_of_node(id: u64) -> Option<String> {
    if let Some(n) = GLOBAL
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|n| n.id == id)
    {
        return Some(n.dc.clone());
    }
    // A node of this DC's records: its own DC field, or (a record from a
    // build before N3) this DC.
    let rec = nodes::directory()?.get(id)?;
    if !rec.dc.is_empty() {
        return Some(rec.dc);
    }
    super::dc().map(|s| dc_of(s.as_ref()))
}

/// Starts the mirror and the reading of the global records (module docs).
/// Does nothing when off.
pub fn start(
    id: u64,
    dc: &Arc<dyn MetaStore>,
    global: &Arc<dyn MetaStore>,
    gateway_id: String,
    stop: sprig_common::CancellationToken,
) {
    if !on() {
        return;
    }
    let (dc, global) = (Arc::clone(dc), Arc::clone(global));
    tokio::spawn(async move {
        loop {
            if let Err(e) = pass(id, dc.as_ref(), global.as_ref(), &gateway_id).await {
                tracing::warn!(error = %e, "node records across DCs: not mirrored or read now");
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(EVERY) => {}
            }
        }
    });
}

async fn pass(
    id: u64,
    dc: &dyn MetaStore,
    global: &dyn MetaStore,
    gateway_id: &str,
) -> sprig_common::Result<()> {
    if let Some(own) = nodes::directory().and_then(|d| d.get(id)) {
        let rec = GlobalNode {
            id,
            dc: dc_of(dc),
            gateway_id: gateway_id.to_owned(),
            addr: own.addr.clone(),
            raft_addr: own.raft_addr.clone(),
            http: own_http(dc, id).await.unwrap_or_default(),
            state: own.state.clone(),
            since_ms: 0,
            region: own.region.clone(),
        };
        if units::mirror_global_node(global, &rec).await? {
            tracing::info!(node = id, dc = %rec.dc, state = %rec.state, "node record mirrored into the global tier");
        }
    }
    let all = units::global_nodes(global).await?;
    *GLOBAL
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = all;
    Ok(())
}

/// This node's HTTP listener (`host:port`) from its gateway registration
/// in the DC tier.
async fn own_http(dc: &dyn MetaStore, id: u64) -> Option<String> {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Gw {
        #[serde(default)]
        addr: String,
        #[serde(default)]
        listeners: std::collections::BTreeMap<String, u16>,
        #[serde(default)]
        raft_node: Option<u64>,
    }
    impl Versioned for Gw {
        const V: u32 = 1;
    }
    let prefix = dc.tier().key("gateways/").ok()?;
    let page = dc
        .list(
            &prefix,
            ListOpts {
                limit: 10_000,
                ..ListOpts::default()
            },
        )
        .await
        .ok()?;
    page.kvs
        .iter()
        .filter_map(|kv| Record::<Gw>::decode(&kv.value).ok())
        .find(|g| g.body.raft_node == Some(id))
        .and_then(|g| {
            let port = g.body.listeners.get("http")?;
            Some(format!("{}:{port}", g.body.addr))
        })
}

/// The clock probe's peers across every DC: `(id, url, dc)` of each other
/// node whose global record is running (`active` or `draining`) and names
/// its HTTP listener.
#[must_use]
pub fn clock_peers(me: u64, path: &str) -> Vec<(u64, String, String)> {
    peers_from(&global_nodes(), me, path)
}

fn peers_from(all: &[GlobalNode], me: u64, path: &str) -> Vec<(u64, String, String)> {
    let mut v: Vec<(u64, String, String)> = all
        .iter()
        .filter(|n| n.id != me && !n.http.is_empty())
        .filter(|n| n.state == units::NODE_ACTIVE || n.state == units::NODE_DRAINING)
        .map(|n| (n.id, format!("http://{}{path}", n.http), n.dc.clone()))
        .collect();
    v.sort_unstable();
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_switch_is_off_unless_asked_for() {
        assert!(!on_from(|_| None));
        assert!(!on_from(|_| Some("false".into())));
        assert!(!on_from(|_| Some("maybe".into())));
        assert!(on_from(|_| Some(" true ".into())));
        assert!(on_from(|_| Some("1".into())));
    }

    #[test]
    fn the_clock_probes_every_running_node_of_every_dc() {
        let n = |id: u64, dc: &str, http: &str, state: &str| GlobalNode {
            id,
            dc: dc.into(),
            gateway_id: format!("gw{id}"),
            http: http.into(),
            state: state.into(),
            ..GlobalNode::default()
        };
        let all = [
            n(1, "a", "h1:80", "active"),
            n(2, "a", "h2:80", "active"),
            n(4, "b", "h4:80", "draining"),
            n(5, "b", "h5:80", "dead"),
            n(6, "c", "", "active"),
            n(7, "c", "h7:80", "active"),
        ];
        assert_eq!(
            peers_from(&all, 1, "/clock"),
            vec![
                (2, "http://h2:80/clock".to_owned(), "a".to_owned()),
                (4, "http://h4:80/clock".to_owned(), "b".to_owned()),
                (7, "http://h7:80/clock".to_owned(), "c".to_owned()),
            ]
        );
    }
}
