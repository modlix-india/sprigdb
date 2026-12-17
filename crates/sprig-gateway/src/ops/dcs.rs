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
//! Replicas outside the home DC (seam D2, SE2101): a DC holding a replica
//! of a unit homed elsewhere keeps a copy of its descriptor
//! (`standby-units/`), followed here ([`node_engine::standby_directory`]),
//! so the sweeps never drop a replica this node holds for another DC. The
//! per-unit residency check ([`allows`], over
//! `sprig_shard::residency::unit_allows`) is read by re-replication, moves
//! and the read copies' reconciler; a node refuses to create a replica its
//! tenant doesn't allow in its DC ([`admits`], on the Raft thread: 39507
//! in its log, `sprig_node_residency_refusals_total`).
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

/// `replication.standby_mb_per_second` (SE2102).
pub static STANDBY_MB_PER_SECOND: sprig_settings::Setting<u64> = sprig_settings::Setting {
    key: "replication.standby_mb_per_second",
    default: 40,
    scopes: sprig_settings::Scopes::PROCESS,
    hard: sprig_settings::HardBounds::range(0, 100_000),
    apply: sprig_settings::Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "MB per second a node sends a unit snapshot to a node in another DC at (seeding standbys and read copies there), set per sending DC; such transfers go one at a time on a sender of their own, so re-replication within the DC never waits behind them, and never above replication.snapshot_mb_per_second (0: that rate only). Needs SPRIGDB_ENGINE_MULTI_DC",
};
sprig_settings::register!(STANDBY_MB_PER_SECOND);

/// Every DC's nodes as last read from the global tier.
static GLOBAL: RwLock<Vec<GlobalNode>> = RwLock::new(Vec::new());
/// The global tier and this node's DC, once [`start`] ran.
static STORES: OnceLock<(Arc<dyn MetaStore>, String)> = OnceLock::new();

/// This node's DC, once placement started.
#[must_use]
pub fn here() -> Option<String> {
    STORES.get().map(|(_, dc)| dc.clone())
}

/// The per-unit residency check (SE2101) where this node places a replica:
/// whether `tenant`'s units may live in `dc`. With the cluster in one DC
/// (the switch off) every replica stays in the tenant's home DC, which
/// residency always allows (a policy that excludes it is refused when
/// applied), so nothing is read. A global tier that can't be read and has
/// never answered for the tenant: `false` (nothing is placed now).
pub async fn allows(tenant: u64, dc: &str) -> bool {
    if !on() {
        return true;
    }
    let Some((global, _)) = STORES.get() else {
        return false;
    };
    match sprig_shard::residency::unit_allows(global.as_ref(), tenant, dc).await {
        Ok(ok) => {
            if !ok {
                tracing::info!(
                    tenant,
                    dc,
                    code = 39507,
                    "residency: the tenant's data may not live in this DC; no replica placed there"
                );
            }
            ok
        }
        Err(e) => {
            tracing::debug!(tenant, dc, error = %e, "residency: not readable now; no replica placed");
            false
        }
    }
}

/// Whether the N3 record fields (`standby`, `learner_dcs`, `dcs`, `region`)
/// may be written in `dc`'s tier: only once its cluster version reaches this
/// build's (SE2100's rule), since a node of an older build drops them when it
/// rewrites a descriptor. `false` when it can't be read.
pub async fn fields_writable(dc: &dyn MetaStore) -> bool {
    match sprig_catalog::cluster_version::read(dc).await {
        Ok(Some(cv)) => {
            sprig_catalog::cluster_version::compare(&cv.version, env!("CARGO_PKG_VERSION"))
                != std::cmp::Ordering::Less
        }
        Ok(None) | Err(_) => false,
    }
}

/// When this node last refused each unit, and asked for each tenant's
/// residency (so the Raft thread logs, counts and reads at most once a
/// minute per unit, and every 2 s per tenant).
static REFUSED: std::sync::Mutex<Option<std::collections::HashMap<u64, std::time::Instant>>> =
    std::sync::Mutex::new(None);
static ASKED: std::sync::Mutex<Option<std::collections::HashMap<u64, std::time::Instant>>> =
    std::sync::Mutex::new(None);

fn due(
    m: &std::sync::Mutex<Option<std::collections::HashMap<u64, std::time::Instant>>>,
    k: u64,
    every: Duration,
) -> bool {
    let mut g = m.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let map = g.get_or_insert_with(std::collections::HashMap::new);
    let now = std::time::Instant::now();
    if map.get(&k).is_some_and(|t| now.duration_since(*t) < every) {
        return false;
    }
    if map.len() > 10_000 {
        map.retain(|_, t| now.duration_since(*t) < every);
    }
    map.insert(k, now);
    true
}

/// The Raft thread's admission of a replica of `unit` on this node (the
/// joining node's refusal, SE2101): from memory only. A tenant whose
/// residency isn't known here yet is read in the background (on `rt`) and
/// refused meanwhile: the unit's leader keeps sending, and the next message
/// after the read is admitted. Units of no tenant are always admitted.
pub fn admits(unit: u64, rt: &tokio::runtime::Handle) -> bool {
    if unit >= sprig_engine::NODE_UNIT.0 {
        return true;
    }
    let tenant = node_engine::tenant_of_unit(unit);
    if tenant == 0 {
        return true;
    }
    let Some((global, dc)) = STORES.get() else {
        // Placement hasn't started: this node's DC isn't known yet.
        return false;
    };
    let answer = sprig_shard::residency::unit_allows_cached(tenant, dc);
    if (answer.is_none() || sprig_shard::residency::refresh_due(tenant))
        && due(&ASKED, tenant, Duration::from_secs(2))
    {
        let global = Arc::clone(global);
        rt.spawn(async move {
            if let Err(e) = sprig_shard::residency::refresh(global.as_ref(), tenant).await {
                tracing::debug!(tenant, error = %e, "residency: not readable now");
            }
        });
    }
    match answer {
        Some(true) => true,
        Some(false) => {
            if due(&REFUSED, unit, Duration::from_secs(60)) {
                metrics::counter!("sprig_node_residency_refusals_total").increment(1);
                let e = sprig_common::SprigError::new(
                    sprig_common::SprigCode::ResidencyUnsatisfiable,
                    format!(
                        "tenant {tenant}'s residency doesn't allow its data in DC {dc}: this node refuses a replica of unit {unit}"
                    ),
                );
                tracing::warn!(unit, tenant, dc = %dc, code = 39507, error = %e, "residency: a replica refused on this node");
            }
            false
        }
        None => false,
    }
}

/// Writes `d`'s copy into the DC tier of each DC other than this one that
/// holds a replica of it (a standby, or a read copy placed there), and
/// deletes the copy from DCs in `dropped` (that no longer hold one), so
/// those DCs find the unit and keep their replicas (SE2101). Through this
/// node's own etcd connection: a DC tier other than this node's is
/// reachable only where one etcd serves every tier (single-etcd mode, as
/// `TierView` notes); separate DC tiers need the relay, which the standby
/// loop (N3 M18 step 3) brings for standbys and read copies alike.
pub async fn copy_to_dcs(dc: &Arc<dyn MetaStore>, d: &units::UnitDescriptor, dropped: &[String]) {
    let here = dc_of(dc.as_ref());
    let mut to: Vec<&str> = d
        .standby
        .iter()
        .chain(&d.learner_dcs)
        .map(|r| r.dc.as_str())
        .filter(|x| !x.is_empty() && *x != here)
        .collect();
    to.sort_unstable();
    to.dedup();
    for x in to {
        let Ok(id) = sprig_common::ids::DcId::new(x) else {
            continue;
        };
        let tier = sprig_meta::TierView::over(dc, Tier::Dc(id));
        if let Err(e) = units::put_standby_copy(tier.as_ref(), d).await {
            tracing::debug!(unit = d.unit, dc = x, error = %e, "a unit's descriptor copy wasn't written in another DC now");
        }
    }
    for x in dropped {
        if *x == here || d.standby.iter().chain(&d.learner_dcs).any(|r| r.dc == *x) {
            continue;
        }
        let Ok(id) = sprig_common::ids::DcId::new(x.as_str()) else {
            continue;
        };
        let tier = sprig_meta::TierView::over(dc, Tier::Dc(id));
        if let Err(e) = units::remove_standby_copy(tier.as_ref(), d.tenant, d.unit).await {
            tracing::debug!(unit = d.unit, dc = %x, error = %e, "a unit's descriptor copy wasn't removed from another DC now");
        }
    }
}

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
    let _ = STORES.set((Arc::clone(global), dc_of(dc.as_ref())));
    if !on() {
        return;
    }
    // The copies this DC keeps of units homed elsewhere (SE2101).
    if let Some(sdir) = node_engine::standby_directory() {
        tokio::spawn(sdir.follow_standby(Arc::clone(dc), stop.clone()));
    }
    // Their lag, for this DC's controller (SE2103).
    crate::standby_lag::start(Arc::clone(dc), stop.clone());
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
    apply_peer_rate(&dc_of(dc));
    Ok(())
}

/// Gives snapshots to other DCs' nodes their own sender and pace
/// (`replication.standby_mb_per_second`, SE2102).
fn apply_peer_rate(here: &str) {
    let Some(raft) = node_engine::engine_raft() else {
        return;
    };
    let far: std::collections::BTreeSet<u64> = GLOBAL
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter(|n| !n.dc.is_empty() && n.dc != here)
        .map(|n| n.id)
        .collect();
    let bytes = super::setting(&STANDBY_MB_PER_SECOND).saturating_mul(1 << 20);
    let f: sprig_raft::node::PeerRate = Arc::new(move |p| far.contains(&p).then_some(bytes));
    raft.node().set_snapshot_peer_rate(Some(f));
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

    #[tokio::test]
    async fn a_joining_node_refuses_a_replica_its_tenants_residency_forbids() {
        let global: Arc<dyn MetaStore> = Arc::new(sprig_meta::MemStore::new(Tier::Global));
        let _ = STORES.set((global, "dc-a".to_owned()));
        let dc = STORES.get().map(|(_, d)| d.clone()).unwrap();
        let rt = tokio::runtime::Handle::current();
        let other = if dc == "dc-a" { "dc-b" } else { "dc-a" };
        // Allowed only elsewhere: refused (39507 in the log, counted).
        sprig_shard::residency::remember(
            880_001,
            Some(std::iter::once(other.to_owned()).collect()),
        );
        assert!(!admits(880_001, &rt));
        // Allowed here, or no residency: admitted.
        sprig_shard::residency::remember(880_002, Some(std::iter::once(dc.clone()).collect()));
        assert!(admits(880_002, &rt));
        sprig_shard::residency::remember(880_003, None);
        assert!(admits(880_003, &rt));
        // Not known yet: refused until read (no entry: then admitted).
        assert!(!admits(880_004, &rt));
        for _ in 0..200 {
            if sprig_shard::residency::unit_allows_cached(880_004, &dc).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(admits(880_004, &rt));
        // Units of no tenant: always.
        assert!(admits(0, &rt));
        assert!(admits(sprig_engine::NODE_UNIT.0, &rt));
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
