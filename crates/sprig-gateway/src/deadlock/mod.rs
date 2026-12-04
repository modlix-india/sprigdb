//! Deadlocks across nodes (N2 M14, SE43): the per-tenant detector on the
//! tenant's home node, and each node's reports to it.
//!
//! ```text
//! every node, every 50 ms (one thread, started with a replicated engine)
//!     edges = lock table's remote_edges(50 ms)    one atomic read when no
//!                                                 transaction is distributed
//!     grouped by tenant (the waited key's unit's tenant); each group, and
//!     one empty report for a tenant that had edges last time, goes to the
//!     tenant's home (the node leading the tenant's unit):
//!         here      -> this node's detector for the tenant
//!         node n    -> DeadlockPeer.Report to n (peer listener, mTLS)
//! the home, every 50 ms, per tenant detector
//!     candidates (cycles of this period's edges, victim = youngest)
//!     each edge confirmed by its node (DeadlockPeer.Confirm, or here)
//!     all confirmed -> DeadlockPeer.Abort to the victim's coordinator and
//!     to every node where it waits; its wait ends with 1213 (InnoDB's
//!     rollback scope), or it is doomed and its next statement answers 1213
//! ```
//!
//! A detector whose node stops leading the tenant's unit is dropped; the
//! new home starts empty and fills within one period. The detector's rules
//! against false aborts (full sets, expiry, this period's edges only,
//! confirm before abort) are in `sprig_engine::locks::detector`.
//!
//! Fan-in transactions register with their anchor tenant's detector (LLD
//! 61): their waits are reported to the tenant of the key they wait on. A
//! cycle that spans two tenants' detectors is left to the backstop, the
//! 10 s cap on a multi-unit transaction's lock waits (SE1634).

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use sprig_api::proto::internal::deadlock_peer_client::DeadlockPeerClient;
use sprig_api::proto::internal::deadlock_peer_server::{DeadlockPeer, DeadlockPeerServer};
use sprig_api::proto::internal::{
    DeadlockAbortReply, DeadlockAbortRequest, DeadlockConfirmReply, DeadlockConfirmRequest,
    DeadlockEdge, DeadlockReportReply, DeadlockReportRequest, GlobalTxnId,
};
use sprig_engine::Engine;
use sprig_engine::keys::Ts;
use sprig_engine::locks::detector::{Candidate, CycleEdge, Detector, DetectorConfig};
use sprig_engine::locks::{CrossAbort, GlobalTxn, WaitEdge};

use crate::node_engine::{self, UnitLeader};

/// How often nodes report and detectors look for cycles; also the age a
/// wait reaches before it is reported (`locks.remote_edge_ms`).
const PERIOD: Duration = Duration::from_millis(50);

/// How long a peer call may take before it counts as lost.
const CALL_TIMEOUT: Duration = Duration::from_millis(200);

/// Each tenant's detector on this node (the tenants it is home for).
fn detectors() -> &'static Mutex<HashMap<u64, Detector>> {
    static D: OnceLock<Mutex<HashMap<u64, Detector>>> = OnceLock::new();
    D.get_or_init(|| Mutex::new(HashMap::new()))
}

fn lock_detectors() -> std::sync::MutexGuard<'static, HashMap<u64, Detector>> {
    detectors()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn to_wire(g: &GlobalTxn) -> GlobalTxnId {
    GlobalTxnId {
        node: g.node,
        id: g.id,
        start: g.start.0,
    }
}

fn from_wire(g: Option<&GlobalTxnId>) -> Option<GlobalTxn> {
    g.map(|g| GlobalTxn {
        node: g.node,
        id: g.id,
        start: Ts(g.start),
    })
}

fn edge_to_wire(e: &WaitEdge) -> DeadlockEdge {
    DeadlockEdge {
        waiter: Some(to_wire(&e.waiter)),
        holder: Some(to_wire(&e.holder)),
        key: e.key.to_vec(),
        insert: e.insert,
        since_ms: e.since_ms,
    }
}

fn edge_from_wire(e: &DeadlockEdge) -> Option<WaitEdge> {
    Some(WaitEdge {
        waiter: from_wire(e.waiter.as_ref())?,
        holder: from_wire(e.holder.as_ref())?,
        key: bytes::Bytes::copy_from_slice(&e.key),
        insert: e.insert,
        since_ms: e.since_ms,
    })
}

/// Whether this node is `tenant`'s home (leads its unit, or no node alone
/// does).
fn home_here(tenant: u64) -> bool {
    matches!(
        node_engine::unit_leader(tenant),
        UnitLeader::Here | UnitLeader::Any
    )
}

/// Feeds `node`'s report for `tenant` into this node's detector. False when
/// this node isn't the tenant's home.
fn local_report(tenant: u64, node: u64, epoch: u64, edges: Vec<WaitEdge>) -> bool {
    if !home_here(tenant) {
        return false;
    }
    let mut d = lock_detectors();
    d.entry(tenant)
        .or_insert_with(|| Detector::new(DetectorConfig::default()))
        .report(node, epoch, edges, now_ms());
    true
}

/// Joins the engine to the detector across nodes: names its lock table's
/// transactions with this node's Raft id (`node`, for a replicated engine)
/// and starts the thread that reports, detects and exports the deadlock
/// metrics. Without replication it only exports the metrics: on one node
/// every wait is in one lock table, where the local detector sees every
/// cycle.
pub(crate) fn start(engine: &Engine, node: Option<u64>) {
    static STARTED: OnceLock<()> = OnceLock::new();
    if let Some(n) = node {
        engine.txn_shared().locks().set_node(n);
    }
    STARTED.get_or_init(|| {
        let e = engine.clone();
        let spawned = std::thread::Builder::new()
            .name("sprig-deadlock".into())
            .spawn(move || run(&e, node));
        if let Err(err) = spawned {
            tracing::error!(error = %err, "deadlock detector across nodes not started");
        }
    });
}

/// The lock table's counters the metrics last saw.
#[derive(Default)]
struct Seen {
    local: u64,
    capped: u64,
}

/// Exports what the lock table counted since the last call:
/// `sprig_deadlocks_total{scope="local"}` and
/// `sprig_deadlock_detector_cycles_unresolved_total` (multi-unit waits that
/// timed out at the 10 s cap: cycles no detector broke).
fn export(locks: &sprig_engine::locks::LockTable, seen: &mut Seen) {
    use std::sync::atomic::Ordering;
    let local = locks.stats.deadlocks.load(Ordering::Relaxed);
    let capped = locks.stats.capped_timeouts.load(Ordering::Relaxed);
    if local > seen.local {
        metrics::counter!("sprig_deadlocks_total", "scope" => "local")
            .increment(local - seen.local);
    }
    if capped > seen.capped {
        metrics::counter!("sprig_deadlock_detector_cycles_unresolved_total")
            .increment(capped - seen.capped);
    }
    seen.local = local;
    seen.capped = capped;
}

fn run(engine: &Engine, node: Option<u64>) {
    let locks = engine.txn_shared().locks().clone();
    let mut seen = Seen::default();
    let Some(node) = node else {
        // One node: the metrics only, once a second.
        loop {
            std::thread::sleep(Duration::from_secs(1));
            export(&locks, &mut seen);
        }
    };
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(error = %e, "deadlock detector across nodes: no runtime");
            return;
        }
    };
    // Epochs rise across this process's restarts too.
    let boot = now_ms();
    let mut seq: u64 = 0;
    let mut last: HashSet<u64> = HashSet::new();
    loop {
        std::thread::sleep(PERIOD);
        seq += 1;
        if seq.is_multiple_of(20) {
            export(&locks, &mut seen);
        }
        let epoch = boot.saturating_mul(4_096).saturating_add(seq);
        let edges = locks.remote_edges(PERIOD);
        let mut by_tenant: HashMap<u64, Vec<WaitEdge>> = HashMap::new();
        for e in edges {
            let tenant = node_engine::tenant_of_unit(sprig_engine::unit_of_key(&e.key).0);
            by_tenant.entry(tenant).or_default().push(e);
        }
        let now: HashSet<u64> = by_tenant.keys().copied().collect();
        for t in &last {
            by_tenant.entry(*t).or_default();
        }
        last = now;
        let idle = by_tenant.is_empty() && lock_detectors().is_empty();
        if idle {
            continue;
        }
        rt.block_on(async {
            for (tenant, edges) in by_tenant {
                report(node, tenant, epoch, edges).await;
            }
            resolve_all(node, &locks).await;
        });
    }
}

/// Sends `node`'s edges for `tenant` to the tenant's home.
async fn report(node: u64, tenant: u64, epoch: u64, edges: Vec<WaitEdge>) {
    match node_engine::unit_leader(tenant) {
        UnitLeader::Here | UnitLeader::Any => {
            local_report(tenant, node, epoch, edges);
        }
        UnitLeader::Node(home) => {
            let req = DeadlockReportRequest {
                tenant_id: tenant,
                node,
                epoch,
                edges: edges.iter().map(edge_to_wire).collect(),
            };
            if let Some(mut c) = client(home).await {
                let mut r = tonic::Request::new(req);
                r.set_timeout(CALL_TIMEOUT);
                if c.report(r).await.is_err() {
                    metrics::counter!("sprig_deadlock_reports_lost_total").increment(1);
                }
            }
        }
        // No home known (an election): the next period's report heals it.
        UnitLeader::Unknown => {}
    }
}

async fn client(node: u64) -> Option<DeadlockPeerClient<tonic::transport::Channel>> {
    let host = crate::forward::host()?;
    let addr = crate::forward::peer_addr(host, node).await.ok()?;
    let ch = crate::forward::channel(host, &addr).ok()?;
    Some(DeadlockPeerClient::new(ch))
}

/// Whether `e`'s node says its waiter still waits for its holder (a lost
/// or failed call says no).
async fn confirm(
    me: u64,
    tenant: u64,
    e: &CycleEdge,
    locks: &sprig_engine::locks::LockTable,
) -> bool {
    if e.node == me {
        return locks.confirm_wait(&e.waiter, &e.holder);
    }
    let Some(mut c) = client(e.node).await else {
        return false;
    };
    let mut r = tonic::Request::new(DeadlockConfirmRequest {
        tenant_id: tenant,
        waiter: Some(to_wire(&e.waiter)),
        holder: Some(to_wire(&e.holder)),
    });
    r.set_timeout(CALL_TIMEOUT);
    c.confirm(r).await.is_ok_and(|r| r.into_inner().waiting)
}

/// Sends the abort of `c`'s victim to its coordinator and to where it waits.
async fn abort(me: u64, tenant: u64, c: &Candidate, locks: &sprig_engine::locks::LockTable) {
    for n in c.abort_nodes() {
        if n == me {
            count_abort(locks.abort_cross_node(&c.victim));
            continue;
        }
        let Some(mut cl) = client(n).await else {
            continue;
        };
        let mut r = tonic::Request::new(DeadlockAbortRequest {
            tenant_id: tenant,
            victim: Some(to_wire(&c.victim)),
        });
        r.set_timeout(CALL_TIMEOUT);
        // A lost abort: the victim stays in the cycle, which is found again
        // once the detector stops leaving it out.
        let _ = cl.abort(r).await;
    }
}

fn count_abort(a: CrossAbort) {
    if matches!(a, CrossAbort::WaitEnded | CrossAbort::Doomed) {
        metrics::counter!("sprig_deadlocks_total", "scope" => "cross_node").increment(1);
    }
}

/// One period of every detector on this node.
async fn resolve_all(me: u64, locks: &sprig_engine::locks::LockTable) {
    let now = now_ms();
    let mut work: Vec<(u64, Vec<Candidate>)> = Vec::new();
    {
        let mut d = lock_detectors();
        // A tenant whose home moved away: its detector goes (the new home
        // starts empty and fills within one period).
        d.retain(|t, _| home_here(*t));
        for (t, det) in d.iter_mut() {
            det.expire(now);
            let c = det.candidates(now);
            if !c.is_empty() {
                work.push((*t, c));
            }
        }
        d.retain(|_, det| !det.is_idle());
    }
    for (tenant, cands) in work {
        for c in cands {
            let mut all = true;
            for e in &c.cycle {
                if !confirm(me, tenant, e, locks).await {
                    all = false;
                    break;
                }
            }
            if !all {
                metrics::counter!("sprig_deadlock_unconfirmed_total").increment(1);
                continue;
            }
            if let Some(det) = lock_detectors().get_mut(&tenant) {
                det.aborted(c.victim, now);
            }
            // From the cycle's oldest wait to the abort (the waits' starts
            // are their nodes' clocks: within the cluster's clock bound).
            if let Some(first) = c.cycle.iter().map(|e| e.since_ms).min() {
                let ms = now.saturating_sub(first);
                #[allow(clippy::cast_precision_loss)]
                metrics::histogram!("sprig_deadlock_detect_seconds").record(ms as f64 / 1_000.0);
            }
            tracing::info!(
                tenant,
                victim_node = c.victim.node,
                victim = c.victim.id,
                members = c.cycle.len(),
                "deadlock across nodes: aborting the youngest member"
            );
            abort(me, tenant, &c, locks).await;
        }
    }
}

/// `DeadlockPeer` on the peer listener.
#[derive(Debug, Default)]
pub struct DeadlockService;

impl DeadlockService {
    /// The tonic server for the peer listener.
    #[must_use]
    pub fn server() -> DeadlockPeerServer<Self> {
        DeadlockPeerServer::new(Self)
    }
}

fn locks() -> Option<std::sync::Arc<sprig_engine::locks::LockTable>> {
    node_engine::engine()
        .ok()
        .map(|e| e.txn_shared().locks().clone())
}

#[tonic::async_trait]
impl DeadlockPeer for DeadlockService {
    async fn report(
        &self,
        request: tonic::Request<DeadlockReportRequest>,
    ) -> std::result::Result<tonic::Response<DeadlockReportReply>, tonic::Status> {
        let r = request.into_inner();
        let edges: Vec<WaitEdge> = r.edges.iter().filter_map(edge_from_wire).collect();
        let accepted = local_report(r.tenant_id, r.node, r.epoch, edges);
        Ok(tonic::Response::new(DeadlockReportReply { accepted }))
    }

    async fn confirm(
        &self,
        request: tonic::Request<DeadlockConfirmRequest>,
    ) -> std::result::Result<tonic::Response<DeadlockConfirmReply>, tonic::Status> {
        let r = request.into_inner();
        let waiting = match (
            from_wire(r.waiter.as_ref()),
            from_wire(r.holder.as_ref()),
            locks(),
        ) {
            (Some(w), Some(h), Some(l)) => l.confirm_wait(&w, &h),
            _ => false,
        };
        Ok(tonic::Response::new(DeadlockConfirmReply { waiting }))
    }

    async fn abort(
        &self,
        request: tonic::Request<DeadlockAbortRequest>,
    ) -> std::result::Result<tonic::Response<DeadlockAbortReply>, tonic::Status> {
        let r = request.into_inner();
        let outcome = match (from_wire(r.victim.as_ref()), locks()) {
            (Some(v), Some(l)) => {
                let a = l.abort_cross_node(&v);
                count_abort(a);
                match a {
                    CrossAbort::WaitEnded => "wait_ended",
                    CrossAbort::Doomed => "doomed",
                    CrossAbort::NotHere => "not_here",
                }
            }
            _ => "not_here",
        };
        Ok(tonic::Response::new(DeadlockAbortReply {
            outcome: outcome.to_owned(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identities_and_edges_round_trip_the_wire() {
        let g = GlobalTxn {
            node: 3,
            id: 77,
            start: Ts(123_456),
        };
        assert_eq!(from_wire(Some(&to_wire(&g))), Some(g));
        assert_eq!(from_wire(None), None);
        let e = WaitEdge {
            waiter: g,
            holder: GlobalTxn {
                node: 1,
                id: 2,
                start: Ts(9),
            },
            key: bytes::Bytes::from_static(b"\x00\x01k"),
            insert: true,
            since_ms: 42,
        };
        assert_eq!(edge_from_wire(&edge_to_wire(&e)), Some(e));
        // An edge missing a side is dropped, not guessed.
        let mut w = edge_to_wire(&e_with_holder(g));
        w.holder = None;
        assert_eq!(edge_from_wire(&w), None);
    }

    fn e_with_holder(g: GlobalTxn) -> WaitEdge {
        WaitEdge {
            waiter: g,
            holder: g,
            key: bytes::Bytes::new(),
            insert: false,
            since_ms: 0,
        }
    }
}
