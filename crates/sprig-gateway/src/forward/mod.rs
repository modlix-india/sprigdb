//! Whole-connection forwarding: any node accepts any client connection.
//!
//! A tenant's sessions run on the node that leads its unit, so `KILL`,
//! `SHOW PROCESSLIST`, locks, temporary tables and prepared statements keep
//! one server's behaviour. Each front end serves a connection where it was
//! accepted until it has read the client's login message, which names the
//! tenant. Before answering it, the front end asks [`route`] where the
//! tenant is served; when that is another node it hands the connection over
//! with [`splice`]: the bytes read from the login message on, and a small
//! JSON of what it had already established with the client (its "resume"),
//! go to that node over the peer listener (`NodeForward.Splice`, mutual
//! TLS), whose front end continues from the login message as if the client
//! had connected there and checks the password itself. From then on this
//! node only copies bytes both ways.
//!
//! The receiving side is [`service`]: it serves the connection unless it
//! knows another node leads the tenant's unit, in which case it answers with
//! that node and the sender tries it (at most [`MAX_HOPS`] times).

pub mod io;
pub mod service;
pub mod watch;

#[cfg(test)]
mod chan_tests;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_api::proto::internal::node_forward_client::NodeForwardClient;
use sprig_api::proto::internal::{
    SpliceDown, SpliceMoved, SpliceOpen, SpliceTls, SpliceUp, splice_down, splice_up,
};
use sprig_common::{Result, SprigCode, SprigError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use crate::frontend::{Protocol, TlsInfo};
use crate::listener::ListenerManager;
use crate::node_engine::{self, UnitLeader};
use crate::peer::{PeerTls, Peers};
use crate::registry::GatewayRecord;

/// How many times a connection may be sent on to another node before the
/// node it reaches serves it whatever it knows.
pub const MAX_HOPS: u32 = 3;

/// How long a login waits for an election to name a leader before it goes
/// to the unit's home node.
const LEADER_WAIT: Duration = Duration::from_secs(2);

/// How long node addresses read from the registry are reused.
const ADDR_TTL: Duration = Duration::from_secs(2);

/// Bytes read from the client per up frame.
const CHUNK: usize = 32 * 1024;

/// How often a splice to a unit's leader checks, on a node holding a
/// replica, whether the leadership moved (SE1840): as often as the serving
/// node's own watcher ([`watch`]), which a stopped node can't run.
const LEADER_CHECK: Duration = Duration::from_millis(200);

/// HTTP/2 pings on the splice channels (SE1841): a node that answers none
/// for 2 s (stopped, or its host frozen) loses the connection, and every
/// splice on it ends, within about an election timeout (1–2 s, SE35) plus
/// this. The kernel keeps a stopped process's TCP connections open, so
/// nothing else notices. A false alarm only makes clients reconnect.
const SPLICE_PINGS: (Duration, Duration) = (Duration::from_secs(1), Duration::from_secs(2));

/// The looser pings of the shared RPC channels (remote reads, stream
/// appends, triggers, deadlock probes): one late answer on a busy node
/// fails every call in flight on the channel, so they allow 5 s; a
/// stopped node still fails them in about 7 s instead of 30.
const RPC_PINGS: (Duration, Duration) = (Duration::from_secs(2), Duration::from_secs(5));

/// HTTP/2 connections per peer node that splices spread over (SE2053):
/// each new splice takes the next. Every stream of one HTTP/2 connection
/// shares that connection's stream store and its lock, on both nodes, so
/// with one connection per node every session handed to a node waited on
/// one lock: when its holder was held up (the connection task behind
/// another on a busy node), every forwarded session stopped at once
/// (SE2051's stalls of 250–460 ms).
const SPLICE_CONNS: usize = 8;

/// The next splice connection to use, of [`SPLICE_CONNS`].
static SPLICE_NEXT: AtomicUsize = AtomicUsize::new(0);

/// How long a node whose splice broke or that didn't answer a hand-off is
/// tried last (SE1842): its tenants' leaders have likely moved, and a
/// stopped node accepts TCP connections it never serves.
const SUSPECT_TTL: Duration = Duration::from_secs(5);

/// How long a node that accepted a forwarded connection of a tenant this
/// node holds no replica of is tried first for the tenant's next ones.
const LEARNED_TTL: Duration = Duration::from_secs(10);

/// Per tenant: the node that last accepted a forwarded connection of it
/// when that wasn't the node first tried (the unit's leader moved away
/// from its home), and when.
fn learned() -> &'static Mutex<HashMap<u64, (u64, Instant)>> {
    static L: OnceLock<Mutex<HashMap<u64, (u64, Instant)>>> = OnceLock::new();
    L.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The node `tenant`'s connections went to last, while that is recent.
fn learned_leader(tenant: u64) -> Option<u64> {
    let mut m = learned().lock().unwrap_or_else(PoisonError::into_inner);
    match m.get(&tenant) {
        Some((n, at)) if at.elapsed() < LEARNED_TTL => Some(*n),
        Some(_) => {
            m.remove(&tenant);
            None
        }
        None => None,
    }
}

fn learn_leader(tenant: u64, node: Option<u64>) {
    let mut m = learned().lock().unwrap_or_else(PoisonError::into_inner);
    match node {
        Some(n) => {
            m.insert(tenant, (n, Instant::now()));
        }
        None => {
            m.remove(&tenant);
        }
    }
}

/// Nodes that stopped answering a splice or a hand-off, and when
/// (SE1842).
fn suspects() -> &'static Mutex<HashMap<u64, Instant>> {
    static S: OnceLock<Mutex<HashMap<u64, Instant>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Notes that `node` stopped answering (`true`) or answered (`false`).
fn suspect(node: u64, gone: bool) {
    let mut m = suspects().lock().unwrap_or_else(PoisonError::into_inner);
    if gone {
        m.insert(node, Instant::now());
    } else {
        m.remove(&node);
    }
}

/// Whether `node` stopped answering a short while ago.
fn is_suspect(node: u64) -> bool {
    let mut m = suspects().lock().unwrap_or_else(PoisonError::into_inner);
    match m.get(&node) {
        Some(at) if at.elapsed() < SUSPECT_TTL => true,
        Some(_) => {
            m.remove(&node);
            false
        }
        None => false,
    }
}

/// What forwarding needs from the running node.
pub struct Host {
    /// The client listeners: a forwarded connection is served by the
    /// listener of the same name here.
    pub listeners: Arc<ListenerManager>,
    /// The other nodes' registration records (address, peer port, Raft id).
    pub peers: Arc<Peers>,
    /// The peer service's mutual TLS identity (`[tls]`); `None` in
    /// development on loopback.
    pub tls: Option<PeerTls>,
}

static HOST: OnceLock<Host> = OnceLock::new();

/// Sets the node's forwarding host, once, after its listeners exist.
pub fn init(host: Host) {
    let _ = HOST.set(host);
}

pub(crate) fn host() -> Option<&'static Host> {
    HOST.get()
}

/// Connection ids this node greeted and handed to another node, with that
/// node: `KILL` of such an id is relayed there (the serving node's session
/// has the same id).
static HANDED: OnceLock<Mutex<HashMap<u32, u64>>> = OnceLock::new();

fn handed() -> &'static Mutex<HashMap<u32, u64>> {
    HANDED.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Records a connection id as handed to node `to` until dropped.
pub(crate) struct HandedOff(u32);

impl HandedOff {
    pub(crate) fn new(id: u32, to: u64) -> Self {
        handed()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, to);
        Self(id)
    }
}

impl Drop for HandedOff {
    fn drop(&mut self) {
        handed()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}

/// `KILL [QUERY] id` of a connection this node handed to another node:
/// relayed to that node, whose session has the same id. `None` when `id`
/// wasn't handed away.
pub(crate) async fn kill_handed(
    id: sprig_common::ids::ConnId,
    query_only: bool,
    tenant: Option<sprig_common::ids::TenantId>,
    user: &str,
) -> Option<Result<crate::peer::KillOutcome>> {
    let node = handed()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&id.0)
        .copied()?;
    let host = HOST.get()?;
    Some(
        host.peers
            .kill_on_node(node, id, query_only, tenant, user)
            .await,
    )
}

/// Whether forwarded bytes that are ready together travel together (one
/// down frame, one flush to the client): `SPRIGDB_FORWARD_COALESCE`,
/// default on; `off` sends each write as it comes (for comparisons).
pub(crate) fn coalesce() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        !std::env::var("SPRIGDB_FORWARD_COALESCE").is_ok_and(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "off" | "false" | "0"
            )
        })
    })
}

/// Where a tenant's sessions are served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// On this node.
    Here,
    /// On another node, by Raft id.
    Node(u64),
}

/// Whether this node holds a replica of `tenant`'s unit but knows no leader
/// of it: cut off from the other replicas (its Raft links down), or an
/// election is running.
#[must_use]
pub(crate) fn leaderless_here(tenant: u64) -> bool {
    let unit = sprig_engine::Engine::unit_of_tenant(tenant).0;
    node_engine::engine_raft()
        .and_then(|r| r.node().status(unit))
        .is_some_and(|st| !st.is_leader && st.leader.is_none())
}

/// Whether this process forwards at all: a replicated engine node with the
/// peer service's host set.
#[must_use]
pub fn enabled() -> bool {
    HOST.get().is_some() && node_engine::raft_id_from_env().is_some()
}

/// Whether a `protocol` session of `tenant` stays on this node, as its
/// coordinator, rather than going to the node leading the tenant's own unit
/// (N2P-10, SE1628): `replication.sessions_anywhere` and
/// `replication.remote_participant` are on, the protocol is SQL (MySQL,
/// MariaDB, native), this node holds a replica of the tenant's unit (its
/// catalog and shard maps), and the units of the tenant held here are led
/// on more than one node. Other tenants, and other protocols, keep M7's
/// rule.
#[must_use]
pub fn anywhere(tenant: u64, protocol: Protocol) -> bool {
    if tenant == 0
        || !matches!(
            protocol,
            Protocol::MySql84 | Protocol::MariaDb | Protocol::Native
        )
    {
        return false;
    }
    let Ok(eng) = node_engine::engine() else {
        return false;
    };
    if !eng.sessions_anywhere() || !holds_replica(tenant) {
        return false;
    }
    spread_units(&eng, tenant)
}

/// Whether the units of `tenant` this node holds (its own and its shards')
/// are led on more than one node, as this node knows.
fn spread_units(eng: &sprig_engine::Engine, tenant: u64) -> bool {
    let me = node_engine::raft_id_from_env().unwrap_or(0);
    let own = sprig_engine::Engine::unit_of_tenant(tenant);
    let mut first: Option<u64> = None;
    for (u, _) in eng.units() {
        let ours =
            u == own || sprig_engine::shards::shard_of_unit(u).is_some_and(|(t, _)| t == tenant);
        if !ours {
            continue;
        }
        let at = match node_engine::unit_leader(u.0) {
            UnitLeader::Here => me,
            UnitLeader::Node(n) => n,
            UnitLeader::Any | UnitLeader::Unknown => continue,
        };
        match first {
            None => first = Some(at),
            Some(f) if f != at => return true,
            Some(_) => {}
        }
    }
    false
}

/// Whether a Kafka connection of the tenant whose unit descriptor is `d`
/// is served on node `me`: where units aren't placed per tenant (no
/// descriptor), on a voter of the tenant's unit, and on a read copy (a
/// learner) whose replica can serve now (`ready`: the reader logins'
/// [`crate::reader::replica_ready`]), which holds the tenant's catalog and
/// may lead its partition groups (SE2187). A read copy still catching up
/// hands the connection on, as a node with no copy does.
fn kafka_here(
    d: Option<&sprig_catalog::units::UnitDescriptor>,
    me: u64,
    ready: impl FnOnce() -> bool,
) -> bool {
    d.is_none_or(|d| d.voters.contains(&me) || (d.learners.contains(&me) && ready()))
}

/// Where `tenant`'s sessions for `protocol` are served, as this node knows
/// now: the node leading its unit. During an election this waits up to 2 s
/// for a leader, then names the unit's home node. Kafka connections are
/// served by any node that holds a replica of the tenant, a read copy once
/// it can serve ([`kafka_here`]; Metadata sends clients on to each
/// partition's leader); only other nodes forward them.
pub async fn route(tenant: u64, protocol: Protocol) -> Route {
    if !enabled() || tenant == 0 || anywhere(tenant, protocol) {
        return Route::Here;
    }
    let Some(me) = node_engine::raft_id_from_env() else {
        return Route::Here;
    };
    let descriptor = node_engine::unit_directory().and_then(|d| d.get(tenant));
    if protocol == Protocol::Kafka
        && kafka_here(descriptor.as_ref(), me, || {
            crate::reader::replica_ready(tenant)
        })
    {
        return Route::Here;
    }
    // A node without a replica knows the tenant's leader only from the
    // unit's descriptor (its home): one that recently took a connection
    // the home didn't goes first.
    if !holds_replica(tenant)
        && let Some(n) = learned_leader(tenant)
        && n != me
        && !is_suspect(n)
    {
        return Route::Node(n);
    }
    let deadline = Instant::now() + LEADER_WAIT;
    loop {
        match node_engine::tenant_leader(tenant) {
            UnitLeader::Here | UnitLeader::Any => return Route::Here,
            UnitLeader::Node(n) if n == me => return Route::Here,
            UnitLeader::Node(n) => return Route::Node(n),
            UnitLeader::Unknown if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            UnitLeader::Unknown => {
                return match descriptor
                    .or_else(|| node_engine::unit_directory().and_then(|d| d.get(tenant)))
                {
                    Some(d) if d.home != me => Route::Node(d.home),
                    // The home is this node, which knows no leader (cut off
                    // from the other replicas, or electing): another voter
                    // may know one; the hand-off tries them in turn.
                    Some(d) if leaderless_here(tenant) => d
                        .voters
                        .iter()
                        .copied()
                        .find(|v| *v != me)
                        .map_or(Route::Here, Route::Node),
                    _ => Route::Here,
                };
            }
        }
    }
}

/// Whether this node holds a replica (a voter or a learner) of
/// `tenant`'s unit: where a reader session may be served. True where units
/// aren't placed per tenant (every node holds every unit) and on a node
/// that doesn't replicate.
#[must_use]
pub fn holds_replica(tenant: u64) -> bool {
    let Some(me) = node_engine::raft_id_from_env() else {
        return true;
    };
    match node_engine::unit_directory().and_then(|d| d.get(tenant)) {
        Some(d) => d.voters.contains(&me) || d.learners.contains(&me),
        // A tenant homed in another DC: held here as a standby (SE2103).
        None => node_engine::unit_directory().is_none() || crate::reader::standby_here(tenant),
    }
}

/// Where a reader session of `tenant` (one that reads from copies:
/// [`crate::reader`]) is served: here when this node holds a replica of
/// the tenant's unit; otherwise a replica that doesn't lead it, chosen by
/// `pick` (the client's port, so connections spread over the copies), or
/// the leader when it is the only replica known. A node that serves
/// nothing because of its clock sends them on the same way (SE1820); with
/// no other node to send them to, the login stays and its statements are
/// refused with 38702.
pub async fn route_reader(tenant: u64, protocol: Protocol, pick: u64) -> Route {
    if !enabled() || tenant == 0 {
        return Route::Here;
    }
    // A copy still catching up (a learner that just joined) sends reader
    // logins on.
    if serves_readers(tenant) {
        return Route::Here;
    }
    match reader_target(tenant, pick) {
        Some(n) => Route::Node(n),
        None => route(tenant, protocol).await,
    }
}

/// A replica of `tenant`'s unit other than its leader (learners first),
/// chosen by `pick`; `None` when no such replica is known.
#[must_use]
pub fn reader_target(tenant: u64, pick: u64) -> Option<u64> {
    let me = node_engine::raft_id_from_env()?;
    let Some(d) = node_engine::unit_directory()?.get(tenant) else {
        // Homed in another DC: a standby of it in this DC (`nearest`,
        // SE2103), else none known here.
        let s = node_engine::standby_directory()?.get(tenant)?;
        let here = crate::ops::dcs::here()?;
        return nearest_standby(&s, &here, me, pick);
    };
    let leader = match node_engine::tenant_leader(tenant) {
        UnitLeader::Node(n) => Some(n),
        UnitLeader::Here => Some(me),
        UnitLeader::Any | UnitLeader::Unknown => None,
    };
    let copies: Vec<u64> = d
        .learners
        .iter()
        .chain(d.voters.iter())
        .copied()
        .filter(|n| Some(*n) != leader && *n != me)
        .collect();
    if copies.is_empty() {
        return None;
    }
    let i = usize::try_from(pick % copies.len() as u64).unwrap_or(0);
    Some(copies[i])
}

/// A standby of `d` in DC `here` other than `me`, chosen by `pick`.
fn nearest_standby(
    d: &sprig_catalog::units::UnitDescriptor,
    here: &str,
    me: u64,
    pick: u64,
) -> Option<u64> {
    let copies: Vec<u64> = d
        .standby
        .iter()
        .filter(|s| s.dc == here && s.node != me)
        .map(|s| s.node)
        .collect();
    if copies.is_empty() {
        return None;
    }
    let i = usize::try_from(pick % copies.len() as u64).unwrap_or(0);
    Some(copies[i])
}

/// Whether reader sessions of `tenant` are served here: this node holds a
/// replica that has caught up, and serves at all (not stopped by its clock,
/// SE1610, SE1820).
#[must_use]
pub fn serves_readers(tenant: u64) -> bool {
    holds_replica(tenant)
        && crate::reader::replica_ready(tenant)
        && !crate::ops::clock::not_serving()
}

/// A connection to hand over.
#[derive(Debug)]
pub struct Handoff {
    /// The listener the client connected to.
    pub listener: &'static str,
    /// Its protocol (metrics).
    pub protocol: Protocol,
    /// The client address.
    pub peer: SocketAddr,
    /// The client's TLS here.
    pub tls: Option<TlsInfo>,
    /// The tenant the login names.
    pub tenant: u64,
    /// The protocol's resume JSON.
    pub resume: String,
    /// The client's bytes from its login message on.
    pub prelude: Bytes,
    /// The first node to try.
    pub to: u64,
}

fn failed(msg: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::ForwardFailed, msg)
}

/// Peer-service channels: the shared RPC channels, one HTTP/2 connection
/// per node; the splices', no per-call timeout (a splice lasts as long as
/// its connection), [`SPLICE_CONNS`] HTTP/2 connections per node.
struct Channels {
    addrs: Mutex<(Option<Instant>, HashMap<u64, String>)>,
    /// Per node: the peer address and incarnation its record named when
    /// last read (SE2044), kept while the record is gone (the node down).
    seen: Mutex<HashMap<u64, (String, u64)>>,
    /// The shared RPC channels (remote reads, appends, probes).
    rpc: Mutex<HashMap<String, Channel>>,
    /// The splices' own channels, with tighter pings (SE1841), keyed
    /// `<uri>#<n>` for each of [`SPLICE_CONNS`] (SE2053).
    splices: Mutex<HashMap<String, Channel>>,
}

static CHANNELS: OnceLock<Channels> = OnceLock::new();

fn channels() -> &'static Channels {
    CHANNELS.get_or_init(|| Channels {
        addrs: Mutex::new((None, HashMap::new())),
        seen: Mutex::new(HashMap::new()),
        rpc: Mutex::new(HashMap::new()),
        splices: Mutex::new(HashMap::new()),
    })
}

/// The peer address (`host:port`) of the node with Raft id `node`.
pub(crate) async fn peer_addr(host: &Host, node: u64) -> Result<String> {
    let c = channels();
    {
        let a = c.addrs.lock().unwrap_or_else(PoisonError::into_inner);
        if a.0.is_some_and(|t| t.elapsed() < ADDR_TTL)
            && let Some(s) = a.1.get(&node)
        {
            return Ok(s.clone());
        }
    }
    let recs = host.peers.gateways().await?;
    let (map, restarted) = learn(&recs);
    for a in &restarted {
        host.peers.forget_channel(a);
    }
    let found = map.get(&node).cloned();
    *c.addrs.lock().unwrap_or_else(PoisonError::into_inner) = (Some(Instant::now()), map);
    found.ok_or_else(|| failed(format!("node {node} has no peer listener registered")))
}

/// The peer addresses by Raft id in `recs`, the gateways' records. A node
/// whose record names another incarnation (it restarted) or another
/// address than when last read has its channels dropped here, before its
/// address is handed out (SE2044): the first call to the new process dials
/// it, instead of queueing on a channel to the old one. Returns the map and
/// the addresses whose channels were dropped.
fn learn(recs: &[GatewayRecord]) -> (HashMap<u64, String>, Vec<String>) {
    let mut map = HashMap::new();
    let mut restarted = Vec::new();
    let mut seen = channels()
        .seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    for r in recs {
        let (Some(node), Some(port)) = (r.raft_node, r.listeners.get("peer")) else {
            continue;
        };
        let addr = format!("{}:{port}", r.addr);
        // Incarnation 0: a build that doesn't say; not a restart.
        if let Some((old, inc)) = seen.insert(node, (addr.clone(), r.incarnation))
            && (old != addr || (r.incarnation != 0 && inc != r.incarnation))
        {
            forget_node(&old);
            restarted.push(old);
        }
        map.insert(node, addr);
    }
    (map, restarted)
}

/// The shared peer channel to `addr` for RPCs (remote reads, stream
/// appends, triggers, deadlock probes, `UnitPeer`).
pub(crate) fn channel(host: &Host, addr: &str) -> Result<Channel> {
    rpc_channel(host.tls.as_ref(), addr)
}

fn rpc_channel(tls: Option<&PeerTls>, addr: &str) -> Result<Channel> {
    open_channel(tls, addr, "", &channels().rpc, RPC_PINGS, true)
}

/// The peer channel to `addr` for the next splice: one of
/// [`SPLICE_CONNS`] HTTP/2 connections in turn (SE2053), with pings that
/// notice a stopped node in about 3 s (SE1841).
fn splice_channel(host: &Host, addr: &str) -> Result<Channel> {
    splice_channel_tls(host.tls.as_ref(), addr)
}

fn splice_channel_tls(tls: Option<&PeerTls>, addr: &str) -> Result<Channel> {
    let n = SPLICE_NEXT.fetch_add(1, Ordering::Relaxed) % SPLICE_CONNS;
    open_channel(
        tls,
        addr,
        &format!("#{n}"),
        &channels().splices,
        SPLICE_PINGS,
        false,
    )
}

/// `own_runtime`: the channel's tasks run on the process's peer channel
/// runtime ([`sprig_common::peer_io`], SE2044: the shared RPC channels);
/// otherwise on the caller's runtime (splices, opened only from client
/// connections' tasks on the main runtime). `slot` tells apart the cached
/// connections to one address (`""`: the only one).
fn open_channel(
    tls: Option<&PeerTls>,
    addr: &str,
    slot: &str,
    cache: &Mutex<HashMap<String, Channel>>,
    (every, timeout): (Duration, Duration),
    own_runtime: bool,
) -> Result<Channel> {
    let scheme = if tls.is_some() { "https" } else { "http" };
    let uri = format!("{scheme}://{addr}");
    let key = format!("{uri}{slot}");
    let mut chans = cache.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(ch) = chans.get(&key) {
        return Ok(ch.clone());
    }
    let mut ep = Endpoint::from_shared(uri.clone())
        .map_err(|e| failed(format!("peer address {addr}: {e}")))?
        .connect_timeout(Duration::from_secs(2))
        .tcp_nodelay(true)
        .http2_keep_alive_interval(every)
        .keep_alive_timeout(timeout)
        .keep_alive_while_idle(true);
    if own_runtime {
        ep = ep.executor(sprig_common::peer_io::PeerExec);
    }
    if let Some(t) = tls {
        let domain = addr.rsplit_once(':').map_or(addr, |(h, _)| h).to_owned();
        let cfg = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&t.ca_pem))
            .identity(Identity::from_pem(&t.cert_pem, &t.key_pem))
            .domain_name(domain);
        ep = ep
            .tls_config(cfg)
            .map_err(|e| failed(format!("peer TLS: {e}")))?;
    }
    // A test cluster's link delay file delays this peer's calls (SE2109).
    let ch = match sprig_common::link_delay::connector() {
        Some(c) => ep.connect_with_connector_lazy(c),
        None => ep.connect_lazy(),
    };
    chans.insert(key, ch.clone());
    Ok(ch)
}

pub(crate) fn forget_channel(addr: &str) {
    forget_node(addr);
    channels()
        .addrs
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .0 = None;
}

/// Drops every cached channel (RPC and splice) to the peer address `addr`:
/// the next call opens a new one.
fn forget_node(addr: &str) {
    let c = channels();
    for cache in [&c.rpc, &c.splices] {
        cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|k, _| key_addr(k) != Some(addr));
    }
}

/// The peer address of a channel cache key (`<scheme>://<addr>[#<n>]`).
fn key_addr(k: &str) -> Option<&str> {
    let (_, a) = k.split_once("://")?;
    Some(a.split_once('#').map_or(a, |(a, _)| a))
}

/// Whether an RPC channel to `addr` is cached (tests).
#[cfg(test)]
fn cached(addr: &str) -> bool {
    channels()
        .rpc
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .any(|k| key_addr(k) == Some(addr))
}

/// How many splice channels to `addr` are cached (tests).
#[cfg(test)]
fn splices_cached(addr: &str) -> usize {
    channels()
        .splices
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .filter(|k| key_addr(k) == Some(addr))
        .count()
}

fn splice_tls(t: &TlsInfo) -> SpliceTls {
    let (subject, issuer) = t
        .client_dn
        .as_ref()
        .map(|d| (d.subject.clone(), d.issuer.clone()))
        .unwrap_or_default();
    SpliceTls {
        version: t.version.to_owned(),
        cipher: t.cipher.to_owned(),
        sni: t.sni.clone().unwrap_or_default(),
        client_cert: t.client_cert,
        client_subject: subject,
        client_issuer: issuer,
    }
}

/// Counts a hand-off's outcome.
fn count(protocol: Protocol, result: &'static str) {
    metrics::counter!("sprig_node_forwarded_connections_total", "protocol" => protocol.as_str(), "result" => result)
        .increment(1);
}

/// Counts a connection served on this node that came straight from a
/// client (the other half of `sprig_node_forwarded_ratio`).
pub fn count_direct(protocol: Protocol) {
    metrics::counter!("sprig_node_direct_connections_total", "protocol" => protocol.as_str())
        .increment(1);
}

type Opened = (
    mpsc::Sender<SpliceUp>,
    tonic::Streaming<sprig_api::proto::internal::SpliceDown>,
);

/// Opens the splice for `h`: from `h.to`, and when that node can't be
/// reached (it died; this node's idea of the leader is stale) or holds a
/// replica but knows no leader (it is cut off from the other replicas, or
/// an election runs), from each other voter of the tenant's unit in turn,
/// any of which redirects to the leader it knows. Nodes that knew no
/// leader are asked again, every 100 ms for up to 2 s (an election ends);
/// unreachable ones aren't.
async fn dial(host: &Host, h: &Handoff) -> Result<(Opened, u64)> {
    let me = node_engine::raft_id_from_env().unwrap_or(0);
    let voters = node_engine::unit_directory()
        .and_then(|d| d.get(h.tenant))
        .map(|d| d.voters)
        .unwrap_or_default();
    let mut order = vec![h.to];
    order.extend(voters.iter().copied().filter(|v| *v != me && *v != h.to));
    // A node that just stopped answering goes last: another voter
    // redirects to the leader it knows (SE1842).
    order.sort_by_key(|n| is_suspect(*n));
    let deadline = Instant::now() + LEADER_WAIT;
    let mut unreachable: Vec<u64> = Vec::new();
    let mut first: Option<SprigError> = None;
    loop {
        let mut leaderless = false;
        let round: Vec<u64> = order
            .iter()
            .copied()
            .filter(|n| !unreachable.contains(n))
            .collect();
        for to in round {
            match dial_from(host, h, to).await {
                Ok((o, at)) => {
                    // Not where the descriptor pointed: the next
                    // connections of a tenant this node holds no replica
                    // of go straight there.
                    if !holds_replica(h.tenant) {
                        let hinted = learned_leader(h.tenant).is_some();
                        learn_leader(h.tenant, (at != h.to || hinted).then_some(at));
                    }
                    suspect(at, false);
                    return Ok((o, at));
                }
                Err(e) if e.code() == Some(SprigCode::ShardMoved) => {
                    metrics::counter!("sprig_node_locator_corrections_total", "reason" => "no_leader")
                        .increment(1);
                    tracing::debug!(tenant = h.tenant, node = to, error = %e,
                        "forwarding: the node knows no leader; trying another voter");
                    leaderless = true;
                    first.get_or_insert(e);
                }
                Err(e) if e.code() == Some(SprigCode::ForwardFailed) => {
                    tracing::debug!(tenant = h.tenant, node = to, error = %e,
                        "forwarding: node unreachable; trying another voter");
                    suspect(to, true);
                    unreachable.push(to);
                    first.get_or_insert(e);
                }
                Err(e) => return Err(e),
            }
        }
        if !leaderless || Instant::now() >= deadline {
            let e = first.unwrap_or_else(|| failed("no node accepted the connection"));
            return Err(if e.code() == Some(SprigCode::ShardMoved) {
                failed(format!(
                    "no replica of the tenant's unit knows its leader yet; retry ({})",
                    e.message
                ))
            } else {
                e
            });
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Opens the splice for `h` at node `start`, following redirects: the up
/// sender and the down stream once a node accepted, and that node.
async fn dial_from(host: &Host, h: &Handoff, start: u64) -> Result<(Opened, u64)> {
    let me = node_engine::raft_id_from_env().unwrap_or(0);
    let mut to = start;
    let mut hops = 0;
    loop {
        let addr = match peer_addr(host, to).await {
            Ok(a) => a,
            Err(e) => {
                count(h.protocol, "unreachable");
                return Err(e);
            }
        };
        let (tx, rx) = mpsc::channel::<SpliceUp>(8);
        let open = SpliceUp {
            msg: Some(splice_up::Msg::Open(SpliceOpen {
                listener: h.listener.to_owned(),
                client_addr: h.peer.to_string(),
                tls: h.tls.as_ref().map(splice_tls),
                tenant_id: h.tenant,
                hops,
                from_node: me,
                resume_json: h.resume.clone(),
                prelude: h.prelude.to_vec(),
                can_move: true,
            })),
        };
        let _ = tx.send(open).await;
        let mut client_rpc = NodeForwardClient::new(splice_channel(host, &addr)?)
            .max_decoding_message_size(64 << 20)
            .max_encoding_message_size(64 << 20);
        let req =
            futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|m| (m, rx)) });
        let resp = match tokio::time::timeout(Duration::from_secs(5), client_rpc.splice(req)).await
        {
            Ok(Ok(r)) => r.into_inner(),
            Ok(Err(e)) => {
                forget_channel(&addr);
                count(h.protocol, "unreachable");
                return Err(failed(format!("node {to} ({addr}): {}", e.message())));
            }
            Err(_) => {
                forget_channel(&addr);
                count(h.protocol, "unreachable");
                return Err(failed(format!("node {to} ({addr}) didn't answer in 5 s")));
            }
        };
        let mut resp = resp;
        let first = match tokio::time::timeout(Duration::from_secs(5), resp.message()).await {
            Ok(Ok(Some(m))) => m,
            Ok(Ok(None)) => {
                count(h.protocol, "unreachable");
                return Err(failed(format!("node {to} ended the hand-off")));
            }
            Ok(Err(e)) => {
                count(h.protocol, "unreachable");
                return Err(failed(format!("node {to}: {}", e.message())));
            }
            Err(_) => {
                count(h.protocol, "unreachable");
                return Err(failed(format!("node {to} didn't accept in 5 s")));
            }
        };
        match first.msg {
            Some(splice_down::Msg::Accepted(_)) => return Ok(((tx, resp), to)),
            Some(splice_down::Msg::Redirect(n)) if hops + 1 < MAX_HOPS && n != me => {
                metrics::counter!("sprig_node_locator_corrections_total", "reason" => "not_leader")
                    .increment(1);
                tracing::debug!(
                    tenant = h.tenant,
                    from = to,
                    to = n,
                    "forwarded connection redirected"
                );
                to = n;
                hops += 1;
            }
            Some(splice_down::Msg::Redirect(n)) => {
                count(h.protocol, "redirect_loop");
                return Err(failed(format!(
                    "the nodes disagree about who serves this tenant (last: node {n}); retry"
                )));
            }
            Some(splice_down::Msg::Refused(r)) => {
                count(h.protocol, "refused");
                let code = u16::try_from(r.code)
                    .ok()
                    .and_then(SprigCode::from_number)
                    .unwrap_or(SprigCode::ForwardFailed);
                return Err(SprigError::new(code, r.message));
            }
            _ => {
                count(h.protocol, "unreachable");
                return Err(failed(format!(
                    "node {to} answered the hand-off out of turn"
                )));
            }
        }
    }
}

/// Hands `client` over as `h` says and copies bytes both ways until either
/// side ends. Nothing has been written to the client by then on failure, so
/// the caller can answer in its protocol.
///
/// # Errors
/// 39788 (retryable) when no node accepted the connection; the receiving
/// node's refusal (its code) otherwise. Errors after the hand-off end the
/// connection and are returned only for the log.
pub async fn splice<S>(client: S, h: Handoff) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let host = HOST
        .get()
        .ok_or_else(|| failed("forwarding is not set up on this node"))?;
    let (mut opened, mut at) = dial(host, &h).await?;
    count(h.protocol, "ok");
    tracing::debug!(tenant = h.tenant, to = h.to, listener = h.listener, peer = %h.peer, "connection forwarded");
    let (mut rd, mut wr) = tokio::io::split(client);
    let mut h = h;
    loop {
        let follow = follows_leader(&h, at);
        // Only the Redis front end moves sessions (SE1537): no other
        // protocol's closing waits for one.
        let grace = if h.protocol == Protocol::Redis {
            MOVE_GRACE
        } else {
            Duration::ZERO
        };
        let (up_tx, down) = opened;
        let Some((moved, unread)) = relay(
            &mut rd,
            &mut wr,
            (up_tx, down),
            (h.tenant, at, follow, grace),
        )
        .await
        else {
            break;
        };
        count(h.protocol, "moved");
        h.to = moved.leader;
        h.resume = moved.resume_json;
        h.prelude = unread;
        match dial(host, &h).await {
            Ok((o, n)) => {
                tracing::debug!(tenant = h.tenant, to = n, peer = %h.peer,
                    "forwarding: a session moved to the tenant's new leader");
                opened = o;
                at = n;
            }
            Err(e) => {
                tracing::info!(tenant = h.tenant, to = h.to, peer = %h.peer, error = %e,
                    "forwarding: a moved session found no node to go on; its connection closes");
                break;
            }
        }
    }
    let _ = wr.shutdown().await;
    Ok(())
}

/// How long a moving session's serving node may take to hand back the
/// bytes it had not run (`unread`) once the up stream ended.
const UNREAD_WAIT: Duration = Duration::from_secs(6);

/// How long this node, having seen the tenant's leadership move, waits for
/// the serving node to move a Redis session itself (SE1537) before closing
/// the client's connection (SE1840): the serving node's own watcher looks
/// every 200 ms and a move took 20 ms in M10's 3 GB run; a stopped node
/// never answers, so this adds to a paused leader's failover (SE1872).
const MOVE_GRACE: Duration = Duration::from_secs(1);

/// What one down frame means for the relay.
enum Down {
    Go,
    End,
    Moved(SpliceMoved, Bytes),
}

/// How the down half of a relay ended.
enum DownEnd {
    /// The serving node ended its stream; `broke`: not cleanly (its
    /// connection dropped, or it stopped answering pings, SE1841).
    Ended { broke: bool },
    /// The serving node moved the session (SE1537).
    Moved(SpliceMoved, Bytes),
}

/// Copies bytes both ways over one opened splice (`opened`) until either
/// side ends, or until the serving node moves the session (SE1537): then
/// the move and the client bytes it hadn't run. `(tenant, at, follow,
/// grace)`: the tenant, the serving node, whether this node watches the
/// tenant's leadership for it (SE1840), and how long it then waits for the
/// serving node to move the session ([`MOVE_GRACE`] or none).
#[allow(clippy::too_many_lines)] // the two halves and their three endings
async fn relay<R, W>(
    rd: &mut R,
    wr: &mut W,
    (up_tx, mut down): Opened,
    (tenant, at, follow, grace): (u64, u64, bool, Duration),
) -> Option<(SpliceMoved, Bytes)>
where
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
{
    let stop_up = sprig_common::CancellationToken::new();
    let stopping = stop_up.clone();
    let upward = async move {
        let mut buf = vec![0u8; CHUNK];
        loop {
            // Only the read is cut short by a move: bytes read always go
            // up (the serving node hands back what it didn't run).
            let n = tokio::select! {
                biased;
                () = stopping.cancelled() => break,
                r = rd.read(&mut buf) => match r {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                },
            };
            let m = SpliceUp {
                msg: Some(splice_up::Msg::Data(buf[..n].to_vec())),
            };
            if up_tx.send(m).await.is_err() {
                break;
            }
        }
        // Dropping the sender ends the up stream: the home node sees the
        // client's end of file (or, moving, that no more bytes come).
    };
    let downward = async {
        let mut moved: Option<SpliceMoved> = None;
        let mut take = async |m: SpliceDown, wr: &mut W| -> Down {
            match m.msg {
                Some(splice_down::Msg::Data(d)) => {
                    if wr.write_all(&d).await.is_err() {
                        return Down::End;
                    }
                    Down::Go
                }
                Some(splice_down::Msg::Moved(mv)) => {
                    // No more client bytes go to this node.
                    stop_up.cancel();
                    moved = Some(mv);
                    Down::Go
                }
                Some(splice_down::Msg::Unread(u)) => match moved.take() {
                    Some(mv) => Down::Moved(mv, Bytes::from(u)),
                    None => Down::End,
                },
                _ => Down::Go,
            }
        };
        let mut broke = false;
        'down: loop {
            let m = match down.message().await {
                Ok(Some(m)) => m,
                Ok(None) => break,
                Err(_) => {
                    broke = true;
                    break;
                }
            };
            match take(m, wr).await {
                Down::Go => {}
                Down::End => break,
                Down::Moved(mv, u) => {
                    let _ = wr.flush().await;
                    return DownEnd::Moved(mv, u);
                }
            }
            // Frames already here go out with this one: one flush (one TLS
            // record) for a result set the serving node wrote in pieces.
            while coalesce() {
                match futures::FutureExt::now_or_never(down.message()) {
                    Some(Ok(Some(m))) => match take(m, wr).await {
                        Down::Go => {}
                        Down::End => break 'down,
                        Down::Moved(mv, u) => {
                            let _ = wr.flush().await;
                            return DownEnd::Moved(mv, u);
                        }
                    },
                    Some(Ok(None)) => break 'down,
                    Some(Err(_)) => {
                        broke = true;
                        break 'down;
                    }
                    None => break,
                }
            }
            if wr.flush().await.is_err() {
                break;
            }
        }
        let _ = wr.flush().await;
        DownEnd::Ended { broke }
    };
    let mut upward = std::pin::pin!(upward);
    let mut downward = std::pin::pin!(downward);
    let ended = |e: DownEnd| match e {
        DownEnd::Moved(mv, u) => Some((mv, u)),
        DownEnd::Ended { broke } => {
            if broke {
                suspect(at, true);
                tracing::info!(
                    tenant,
                    node = at,
                    "a forwarded connection's serving node stopped answering: the client reconnects"
                );
            }
            None
        }
    };
    tokio::select! {
        () = &mut upward => {
            // The client stopped sending (let the home node's last answer
            // and its close through, briefly), or the session is moving
            // (its unread bytes come next).
            tokio::time::timeout(UNREAD_WAIT, &mut downward).await.ok().and_then(ended)
        }
        e = &mut downward => {
            let r = ended(e);
            if r.is_some() {
                // Moving: the up stream already ended (the serving node
                // sends `unread` only after that).
                upward.await;
            }
            r
        }
        () = moved(tenant, at), if follow => {
            // The serving node moves an idle session itself (SE1537) and
            // closes a busy one; a stopped node does neither, so after a
            // grace the client's end closes and it reconnects, through any
            // node, to the new leader (SE1840). A statement in flight on
            // the old one then ends as a lost connection: its outcome is
            // unknown to the client, as after a crash.
            if !grace.is_zero() {
                // The up half keeps running meanwhile: a `moved` stops it,
                // and only its end lets the serving node send `unread`.
                let mut up_done = false;
                let waited = tokio::time::timeout(grace, async {
                    loop {
                        tokio::select! {
                            () = &mut upward, if !up_done => up_done = true,
                            e = &mut downward => return e,
                        }
                    }
                })
                .await;
                if let Ok(e) = waited
                    && let Some(r) = ended(e)
                {
                    if !up_done {
                        upward.await;
                    }
                    return Some(r);
                }
            }
            metrics::counter!("sprig_node_sessions_moved_total").increment(1);
            tracing::info!(tenant, node = at, "the tenant's unit is led elsewhere now: its forwarded connection here closes");
            None
        }
    }
}

/// Whether the splice of `h`, accepted by node `at`, follows the tenant's
/// leadership (SE1840): a session sent to the unit's leader, from a node
/// that holds a replica and so sees elections. Reader sessions (served by
/// a copy), Kafka and AMQP connections (which don't move with the leader,
/// as on the serving node: [`watch`]) and nodes without a replica (which
/// rely on the pings, SE1841) don't.
fn follows_leader(h: &Handoff, at: u64) -> bool {
    !matches!(h.protocol, Protocol::Kafka | Protocol::Amqp)
        && holds_replica(h.tenant)
        && !leaderless_here(h.tenant)
        && matches!(node_engine::tenant_leader(h.tenant), UnitLeader::Node(n) if n == at)
}

/// Resolves once this node knows a leader of `tenant`'s unit other than
/// `at`: this node, or another replica. An election in progress doesn't
/// count. The serving node closes its sessions when it learns the same
/// ([`watch`]), but a stopped node can't (SE1840).
async fn moved(tenant: u64, at: u64) {
    loop {
        tokio::time::sleep(LEADER_CHECK).await;
        match node_engine::tenant_leader(tenant) {
            UnitLeader::Here => return,
            UnitLeader::Node(n) if n != at => return,
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reader_in_the_standby_dc_goes_to_a_standby_there() {
        let d = sprig_catalog::units::UnitDescriptor {
            tenant: 7,
            unit: 7,
            voters: vec![1, 2, 3],
            home: 1,
            standby: vec![
                sprig_catalog::units::ReplicaDc {
                    node: 4,
                    dc: "dc-b".into(),
                },
                sprig_catalog::units::ReplicaDc {
                    node: 7,
                    dc: "dc-c".into(),
                },
                sprig_catalog::units::ReplicaDc {
                    node: 5,
                    dc: "dc-b".into(),
                },
            ],
            ..sprig_catalog::units::UnitDescriptor::default()
        };
        // In dc-b: one of dc-b's standbys, spread by the pick, never a voter
        // of the home or another DC's standby.
        let picks: Vec<_> = (0..4).map(|p| nearest_standby(&d, "dc-b", 6, p)).collect();
        assert_eq!(picks, vec![Some(4), Some(5), Some(4), Some(5)]);
        // Never itself: the other one.
        assert_eq!(nearest_standby(&d, "dc-b", 4, 0), Some(5));
        assert_eq!(nearest_standby(&d, "dc-c", 9, 3), Some(7));
        // A DC with no standby of it: none known here.
        assert_eq!(nearest_standby(&d, "dc-w", 9, 0), None);
        assert_eq!(nearest_standby(&d, "dc-c", 7, 0), None);
    }

    #[test]
    fn a_node_that_stopped_answering_is_tried_last_for_a_while() {
        suspect(9_001, true);
        assert!(is_suspect(9_001));
        let mut order = vec![9_001, 9_002];
        order.sort_by_key(|n| is_suspect(*n));
        assert_eq!(order, vec![9_002, 9_001]);
        suspect(9_001, false);
        assert!(!is_suspect(9_001));
    }

    #[test]
    fn handed_off_ids_are_known_while_the_splice_lasts() {
        let at = |id| {
            handed()
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&id)
                .copied()
        };
        {
            let _h = HandedOff::new(0x0010_0077, 3);
            assert_eq!(at(0x0010_0077), Some(3));
        }
        assert_eq!(at(0x0010_0077), None);
    }

    /// SE2187: a Kafka connection is served on a voter of the tenant's
    /// unit, and on a read copy (a learner) once its replica can serve
    /// (the reader logins' check); a read copy still catching up hands it
    /// on, as a node with no copy does. Before, only voters served it, so a
    /// partition group led on a read copy's node never took a produce
    /// there (SE2182).
    #[test]
    fn kafka_is_served_on_voters_and_on_ready_read_copies() {
        let d: sprig_catalog::units::UnitDescriptor = serde_json::from_value(serde_json::json!({
            "tenant": 7, "unit": 7, "voters": [1, 2, 3], "learners": [4], "home": 1,
            "generation": 2,
        }))
        .unwrap();
        let ready = || true;
        let not_ready = || false;
        assert!(kafka_here(Some(&d), 2, not_ready), "a voter");
        assert!(kafka_here(Some(&d), 4, ready), "a ready read copy");
        assert!(
            !kafka_here(Some(&d), 4, not_ready),
            "a read copy catching up"
        );
        assert!(!kafka_here(Some(&d), 5, ready), "no copy here");
        assert!(
            kafka_here(None, 5, not_ready),
            "units not placed per tenant"
        );
    }
}
