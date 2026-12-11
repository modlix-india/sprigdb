//! The Redis Cluster presentation of a tenant's sharded Redis databases
//! (N2 M15 step 2b, SE1647): [`sprig_redis::cluster::ClusterView`] from
//! this node's engine and the gateway registry.
//!
//! - A database's slot ranges come from its object map on this node's
//!   engine (the split jobs applied here, SE1646): each shard's routing
//!   hashes are a slot range (slot `s` at hash `s << 50`). A database never
//!   split is one range, all 16384 slots, in the tenant's unit.
//! - Each range's node is its shard unit's leader as this node's Raft
//!   state knows it, named by the gateway record whose `raft_node` it is:
//!   that gateway's address and Redis listener port. A leader this node
//!   doesn't know now (an election) is shown as this node, which serves
//!   the key anyway (the engine finds the leader).
//! - The gateway records are read at most once a second (as Kafka's broker
//!   list), and a tenant's `redis.cluster_mode` at most once a second from
//!   its catalog; a login reads both fresh.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_common::ids::TenantId;
use sprig_engine::shards::{self, rules};
use sprig_meta::MetaStore;
use sprig_redis::cluster::{ClusterNode, ClusterView, SLOTS, SlotRange, node_id};

use crate::node_engine::{self, UnitLeader};
use crate::registry::{self, GatewayState, Registrar};

/// How long the gateway records and a tenant's mode are reused.
const TTL: Duration = Duration::from_secs(1);

/// The gateways clients may reach, as last read.
#[derive(Debug, Clone, Default)]
struct Nodes {
    at: Option<Instant>,
    /// Every ready gateway with a Redis listener, by node id.
    list: Vec<ClusterNode>,
    /// Raft id of each replicated one, with its node.
    raft: Vec<(u64, ClusterNode)>,
}

/// [`ClusterView`] over this node's engine and the gateway registry.
pub(crate) struct GatewayClusterView {
    store: Arc<dyn MetaStore>,
    registrar: Registrar,
    node: Arc<super::engine::NodeEngine>,
    nodes: Arc<Mutex<Nodes>>,
    reading: Arc<AtomicBool>,
    /// Each tenant's `redis.cluster_mode`, and when it was read.
    modes: Arc<Mutex<HashMap<u64, (Instant, bool)>>>,
}

impl std::fmt::Debug for GatewayClusterView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayClusterView").finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl GatewayClusterView {
    /// The view of the gateway `registrar` registers in `store`, over the
    /// tenants' settings `node` reads.
    #[must_use]
    pub(crate) fn new(
        store: Arc<dyn MetaStore>,
        registrar: Registrar,
        node: Arc<super::engine::NodeEngine>,
    ) -> Self {
        Self {
            store,
            registrar,
            node,
            nodes: Arc::new(Mutex::new(Nodes::default())),
            reading: Arc::new(AtomicBool::new(false)),
            modes: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Reads tenant `tenant`'s mode and the gateway records now (a login's
    /// first command sees them current); answers the mode.
    pub(crate) async fn prime(&self, tenant: u64) -> bool {
        read_nodes(self.store.as_ref(), &self.registrar, &self.nodes).await;
        let on = self.read_mode(tenant).await;
        lock(&self.modes).insert(tenant, (Instant::now(), on));
        on
    }

    async fn read_mode(&self, tenant: u64) -> bool {
        let Some(svc) = self.node.services() else {
            return false;
        };
        read_mode(&svc, tenant).await
    }

    /// The gateway records as last read; a stale copy starts a read.
    fn nodes_now(&self) -> Nodes {
        let n = lock(&self.nodes).clone();
        if n.at.is_none_or(|t| t.elapsed() >= TTL)
            && !self.reading.swap(true, Ordering::AcqRel)
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            let (store, registrar, nodes, reading) = (
                Arc::clone(&self.store),
                self.registrar.clone(),
                Arc::clone(&self.nodes),
                Arc::clone(&self.reading),
            );
            rt.spawn(async move {
                read_nodes(store.as_ref(), &registrar, &nodes).await;
                reading.store(false, Ordering::Release);
            });
        }
        if n.list.is_empty() {
            // Nothing read yet: this node alone.
            let me = self.me();
            return Nodes {
                at: None,
                list: me.clone().into_iter().collect(),
                raft: Vec::new(),
            };
        }
        n
    }

    /// This gateway as a node (`None` without a Redis listener).
    fn me(&self) -> Option<ClusterNode> {
        let r = self.registrar.record();
        Some(ClusterNode {
            id: node_id(&r.gateway_id),
            host: r.addr.clone(),
            port: *r.listeners.get("redis")?,
            myself: true,
        })
    }

    /// The node that leads `unit`: `None` when it is this node, or when no
    /// leader is known now.
    fn leader(nodes: &Nodes, unit: u64) -> Option<ClusterNode> {
        match node_engine::unit_leader(unit) {
            UnitLeader::Node(id) => nodes
                .raft
                .iter()
                .find(|(r, _)| *r == id)
                .map(|(_, n)| n.clone())
                .filter(|n| !n.myself),
            UnitLeader::Here | UnitLeader::Any | UnitLeader::Unknown => None,
        }
    }
}

/// Reads the ready gateways with a Redis listener into `nodes`.
async fn read_nodes(store: &dyn MetaStore, registrar: &Registrar, nodes: &Mutex<Nodes>) {
    let records = match registry::list(store).await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(error = %e, "redis cluster: gateway records unreadable");
            return;
        }
    };
    let me = registrar.record().gateway_id;
    let mut list = Vec::new();
    let mut raft = Vec::new();
    for r in records.iter().filter(|r| r.state == GatewayState::Ready) {
        let Some(port) = r.listeners.get("redis") else {
            continue;
        };
        let n = ClusterNode {
            id: node_id(&r.gateway_id),
            host: r.addr.clone(),
            port: *port,
            myself: r.gateway_id == me,
        };
        if let Some(id) = r.raft_node {
            raft.push((id, n.clone()));
        }
        list.push(n);
    }
    list.sort_by(|a, b| a.id.cmp(&b.id));
    *lock(nodes) = Nodes {
        at: Some(Instant::now()),
        list,
        raft,
    };
}

/// Tenant `tenant`'s `redis.cluster_mode` from its catalog (`false` when
/// it can't be read).
async fn read_mode(svc: &crate::tenant::TenantServices, tenant: u64) -> bool {
    let cat = match svc
        .cache
        .get(TenantId(tenant), sprig_catalog::Freshness::Latest)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            tracing::debug!(tenant, error = %e, "redis cluster: the tenant's settings weren't read");
            return false;
        }
    };
    let ctx = cat.setting_ctx(&svc.dc);
    svc.settings
        .get(&super::CLUSTER_MODE, &ctx, Some(&cat.settings))
}

/// The slot ranges of a database: `(first, last, unit)`.
fn spans(tenant: u64, db: u32) -> Vec<(u16, u16, u64)> {
    let home = sprig_engine::Engine::unit_of_tenant(tenant).0;
    let whole = vec![(0, SLOTS - 1, home)];
    let Ok(engine) = node_engine::engine() else {
        return whole;
    };
    let Some(object) = sprig_engine::keys::REDIS_OBJECTS.start.checked_add(db) else {
        return whole;
    };
    let Some(map) = engine.object_map(tenant, object) else {
        return whole;
    };
    map.ranges
        .iter()
        .enumerate()
        .map(|(i, (lo, shard))| {
            let end = map.ranges.get(i + 1).map_or(SLOTS - 1, |(next, _)| {
                rules::slot_of_hash(*next).saturating_sub(1)
            });
            let unit = shards::shard_unit(tenant, *shard).map_or(home, |u| u.0);
            (rules::slot_of_hash(*lo), end, unit)
        })
        .collect()
}

impl ClusterView for GatewayClusterView {
    fn cluster_mode(&self, scope: &str) -> bool {
        let Ok(tenant) = scope.parse::<u64>() else {
            return false;
        };
        let cached = lock(&self.modes).get(&tenant).copied();
        if let Some((at, on)) = cached
            && at.elapsed() < TTL
        {
            return on;
        }
        // Stale: read again in the background; meanwhile the last value.
        lock(&self.modes).insert(tenant, (Instant::now(), cached.is_some_and(|c| c.1)));
        if let (Some(svc), Ok(rt)) = (self.node.services(), tokio::runtime::Handle::try_current()) {
            let modes = Arc::clone(&self.modes);
            rt.spawn(async move {
                let on = read_mode(&svc, tenant).await;
                lock(&modes).insert(tenant, (Instant::now(), on));
            });
        }
        cached.is_some_and(|c| c.1)
    }

    fn slots(&self, scope: &str, db: u32) -> Vec<SlotRange> {
        let Ok(tenant) = scope.parse::<u64>() else {
            return Vec::new();
        };
        let nodes = self.nodes_now();
        let Some(me) = nodes
            .list
            .iter()
            .find(|n| n.myself)
            .cloned()
            .or_else(|| self.me())
        else {
            return Vec::new();
        };
        spans(tenant, db)
            .into_iter()
            .map(|(start, end, unit)| SlotRange {
                start,
                end,
                node: Self::leader(&nodes, unit).unwrap_or_else(|| me.clone()),
            })
            .collect()
    }

    fn nodes(&self) -> Vec<ClusterNode> {
        self.nodes_now().list
    }

    fn moved(&self, scope: &str, db: u32, slot: u16) -> Option<ClusterNode> {
        let tenant = scope.parse::<u64>().ok()?;
        let unit = spans(tenant, db)
            .into_iter()
            .find(|(start, end, _)| (*start..=*end).contains(&slot))
            .map(|(_, _, u)| u)?;
        Self::leader(&self.nodes_now(), unit)
    }
}
