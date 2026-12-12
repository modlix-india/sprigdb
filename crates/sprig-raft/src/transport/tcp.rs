//! Frames over TCP, optionally with mutual TLS, and with node identity:
//! each node's certificate names it (`node-<id>`), dialled peers must be
//! the node asked for, and accepted peers may send only as themselves.
//!
//! Each node keeps one outgoing connection per peer node and accepts the
//! peers' connections on its listener. A connection carries length-prefixed
//! frames (`u32` little-endian length, then the frame). The writer drains
//! every frame queued for the peer into one write, so the frames of several
//! driver turns travel together under load. A full queue (a peer that is
//! down) drops new frames: Raft resends what matters.
//!
//! Each peer has two queues (SE1528): Raft's frames, and bulk frames (a
//! snapshot transfer's, [`Transport::send_bulk`]). The writer takes a bulk
//! frame only when no Raft frame waits, so a heartbeat or an append waits
//! behind at most one chunk being written, never behind a transfer's
//! queue. The bulk bytes queued per peer are counted
//! ([`Transport::bulk_queued`]): the snapshot sender keeps them within its
//! window.
//!
//! Certificates change without a restart: [`TcpTransport::set_tls`] puts
//! a new configuration in place, and every outgoing connection reconnects
//! with it after its current write (frames queued meanwhile go on the new
//! connection). [`TcpTransport::set_revoked`] lists revoked certificates
//! by serial number: a peer presenting one is refused, and every live
//! connection to or from it is closed at once.
//!
//! The listener may be shared with other protocols (the gateway's peer
//! listener): a Raft connection offers the ALPN protocol [`ALPN`] over TLS,
//! or writes [`PREFACE`] first in plaintext ([`TcpTransport::set_preface`]),
//! and the shared listener hands it over with [`TcpTransport::serve_tls`]
//! or [`TcpTransport::serve_plain`]. The bytes after that are the same.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

use crate::NodeId;
use crate::node::Node;
use crate::transport::{FrameBytes, Transport};

/// The ALPN protocol a Raft connection offers over TLS.
pub const ALPN: &[u8] = b"sprig-raft/1";
/// What a plaintext Raft connection to a shared listener writes first.
pub const PREFACE: &[u8] = b"SPRIG-RAFT/1\n";

/// The largest frame accepted. A unit snapshot travels as one message in
/// one frame, so this bounds the unit a new or lagging replica can be sent
/// (until snapshots are streamed in chunks).
pub const MAX_FRAME: usize = 1 << 30;
/// Frames queued per peer before new ones are dropped.
const QUEUE: usize = 4096;
/// Bytes gathered into one write.
const WRITE_CHUNK: usize = 1 << 20;
/// A frame that waited this long in its peer's queue before its write
/// began is logged (at most every [`LATE_LOG_EVERY`] per peer): longer
/// than a heartbeat interval or two, it is time a quorum check or a
/// follower's election timer counts (SE1160).
const LATE_FRAME: Duration = Duration::from_millis(300);
/// How often a peer's late or dropped frames are logged at most.
const LATE_LOG_EVERY: Duration = Duration::from_secs(5);

/// A frame and when it was queued.
type Queued = (std::time::Instant, FrameBytes);

/// One peer's queues: Raft's frames, and bulk frames that go only when no
/// Raft frame waits, with the bulk bytes queued and not yet written.
#[derive(Clone)]
struct Lanes {
    raft: mpsc::Sender<Queued>,
    bulk: mpsc::Sender<Queued>,
    bulk_bytes: Arc<std::sync::atomic::AtomicUsize>,
}

/// Mutual TLS for the transport: the client side presents this node's
/// certificate, the server side requires the peer's (the configs say how
/// certificates are checked).
#[derive(Clone)]
pub struct TlsConfig {
    /// For outgoing connections.
    pub client: Arc<rustls::ClientConfig>,
    /// For the listener.
    pub server: Arc<rustls::ServerConfig>,
    /// The name every peer's certificate is checked against (unless
    /// `node_names`).
    pub server_name: ServerName<'static>,
    /// Node identity: every node's certificate names it (a subjectAltName
    /// `node-<id>`, [`cert_node_id`]). An outgoing connection checks the
    /// peer's certificate names the node it dials; the listener takes a
    /// peer's id from its certificate and drops every frame that claims
    /// another sender, so a node can't speak for another.
    pub node_names: bool,
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsConfig")
            .field("server_name", &self.server_name)
            .field("node_names", &self.node_names)
            .finish_non_exhaustive()
    }
}

/// The name node `id`'s certificate carries.
#[must_use]
pub fn node_name(id: NodeId) -> String {
    format!("node-{id}")
}

impl TlsConfig {
    /// Mutual TLS with node identity from PEM: `ca` the internal CA that
    /// signs every node's certificate, `chain` and `key` this node's
    /// (whose certificate must name node `me`).
    ///
    /// # Errors
    /// The PEM doesn't parse, or the certificate doesn't name `me`.
    pub fn node_identity(me: NodeId, ca: &[u8], chain: &[u8], key: &[u8]) -> io::Result<Self> {
        use rustls::pki_types::pem::PemObject as _;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};
        let bad = |what: &str, e: &dyn std::fmt::Display| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("raft TLS: {what}: {e}"),
            )
        };
        let mut roots = rustls::RootCertStore::empty();
        for c in CertificateDer::pem_slice_iter(ca) {
            roots
                .add(c.map_err(|e| bad("the CA", &e))?)
                .map_err(|e| bad("the CA", &e))?;
        }
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(chain)
            .collect::<Result<_, _>>()
            .map_err(|e| bad("the certificate", &e))?;
        let Some(first) = certs.first() else {
            return Err(bad("the certificate", &"none in the file"));
        };
        if cert_node_id(first) != Some(me) {
            return Err(bad(
                "the certificate",
                &format!("it doesn't name this node ({})", node_name(me)),
            ));
        }
        let key = || PrivateKeyDer::from_pem_slice(key).map_err(|e| bad("the key", &e));
        let roots = Arc::new(roots);
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::clone(&roots),
            Arc::clone(&provider),
        )
        .build()
        .map_err(|e| bad("the client verifier", &e))?;
        let mut server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| bad("the server config", &e))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs.clone(), key()?)
            .map_err(|e| bad("the server config", &e))?;
        server.alpn_protocols = vec![ALPN.to_vec()];
        let mut client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| bad("the client config", &e))?
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key()?)
            .map_err(|e| bad("the client config", &e))?;
        // A shared listener tells Raft connections apart by it.
        client.alpn_protocols = vec![ALPN.to_vec()];
        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
            server_name: ServerName::try_from(node_name(me))
                .map_err(|e| bad("the node name", &e))?,
            node_names: true,
        })
    }
}

/// One DER element: its tag, its contents and what follows.
fn tlv(b: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = b.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let n = usize::from(first & 0x7f);
        if n == 0 || n > 4 || rest.len() < n {
            return None;
        }
        let len = rest[..n]
            .iter()
            .fold(0usize, |a, x| (a << 8) | usize::from(*x));
        (len, &rest[n..])
    };
    if rest.len() < len {
        return None;
    }
    Some((tag, &rest[..len], &rest[len..]))
}

/// The node id a DER certificate names: a subjectAltName DNS name
/// `node-<id>`, or `node-<id>.<domain>`. `None` when it names none.
#[must_use]
pub fn cert_node_id(der: &[u8]) -> Option<NodeId> {
    const SAN: &[u8] = &[0x55, 0x1d, 0x11];
    let (_, cert, _) = tlv(der)?;
    let (_, mut tbs, _) = tlv(cert)?;
    // The TBS fields up to the extensions ([3]).
    let exts = loop {
        let (tag, body, rest) = tlv(tbs)?;
        if tag == 0xa3 {
            break body;
        }
        tbs = rest;
    };
    let (_, mut list, _) = tlv(exts)?;
    while !list.is_empty() {
        let (_, ext, rest) = tlv(list)?;
        list = rest;
        let (tag, oid, mut fields) = tlv(ext)?;
        if tag != 0x06 || oid != SAN {
            continue;
        }
        // critical BOOLEAN, optional; then the OCTET STRING.
        let (mut t, mut v, mut after) = tlv(fields)?;
        if t == 0x01 {
            fields = after;
            (t, v, after) = tlv(fields)?;
        }
        let _ = after;
        if t != 0x04 {
            return None;
        }
        let (_, mut names, _) = tlv(v)?;
        while !names.is_empty() {
            let (t, name, rest) = tlv(names)?;
            names = rest;
            if t != 0x82 {
                continue;
            }
            let name = std::str::from_utf8(name).ok()?;
            let id = name.strip_prefix("node-")?;
            let id = id.split_once('.').map_or(id, |(i, _)| i);
            if let Ok(id) = id.parse::<NodeId>() {
                return Some(id);
            }
        }
    }
    None
}

/// The serial number of a DER certificate: its TBS's INTEGER contents.
#[must_use]
pub fn cert_serial(der: &[u8]) -> Option<Vec<u8>> {
    let (_, cert, _) = tlv(der)?;
    let (_, tbs, _) = tlv(cert)?;
    let (mut tag, mut body, rest) = tlv(tbs)?;
    if tag == 0xa0 {
        (tag, body, _) = tlv(rest)?;
    }
    (tag == 0x02).then(|| body.to_vec())
}

/// What live connections must follow: the TLS configuration's generation
/// (a connection made under an older one reconnects) and the revoked
/// certificates' serial numbers.
#[derive(Debug, Clone, Default)]
struct Policy {
    generation: u64,
    revoked: Arc<BTreeSet<Vec<u8>>>,
}

/// Resolves once `serial` is revoked (never for a connection without a
/// certificate).
async fn revoked(mut rx: watch::Receiver<Policy>, serial: Option<Vec<u8>>) {
    stale(&mut rx, None, serial.as_deref()).await;
}

/// Resolves once the TLS configuration is no longer generation `generation`
/// (when given) or `serial` is revoked.
async fn stale(rx: &mut watch::Receiver<Policy>, generation: Option<u64>, serial: Option<&[u8]>) {
    loop {
        {
            let p = rx.borrow_and_update();
            if generation.is_some_and(|g| g != p.generation)
                || serial.is_some_and(|s| p.revoked.contains(s))
            {
                return;
            }
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// The TCP transport of one node.
pub struct TcpTransport {
    me: NodeId,
    handle: tokio::runtime::Handle,
    tls: Arc<RwLock<Option<TlsConfig>>>,
    policy: watch::Sender<Policy>,
    peers: Mutex<BTreeMap<NodeId, SocketAddr>>,
    queues: Mutex<BTreeMap<NodeId, Lanes>>,
    /// Frames dropped because their peer's queue was full, and when that
    /// was last logged.
    dropped: std::sync::atomic::AtomicU64,
    dropped_logged: Mutex<Option<std::time::Instant>>,
    /// Peers cut off (a test's network partition): frames to them and
    /// from them are dropped.
    cut: Arc<RwLock<BTreeSet<NodeId>>>,
    /// Plaintext connections start with [`PREFACE`] (peers listen on a
    /// shared listener).
    preface: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for TcpTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpTransport")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl TcpTransport {
    /// A transport for node `me` whose connections run on `handle`.
    #[must_use]
    pub fn new(me: NodeId, handle: tokio::runtime::Handle, tls: Option<TlsConfig>) -> Arc<Self> {
        Arc::new(Self {
            me,
            handle,
            tls: Arc::new(RwLock::new(tls)),
            policy: watch::Sender::new(Policy::default()),
            peers: Mutex::new(BTreeMap::new()),
            queues: Mutex::new(BTreeMap::new()),
            dropped: std::sync::atomic::AtomicU64::new(0),
            dropped_logged: Mutex::new(None),
            cut: Arc::new(RwLock::new(BTreeSet::new())),
            preface: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Peers listen on a listener shared with other protocols: plaintext
    /// connections start with [`PREFACE`] (TLS ones offer [`ALPN`]
    /// anyway). Set before the first frame is sent.
    pub fn set_preface(&self, on: bool) {
        self.preface.store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// The TLS server configuration in place, for a shared listener to
    /// finish the handshake of a connection that offered [`ALPN`]; `None`
    /// without TLS.
    #[must_use]
    pub fn server_config(&self) -> Option<Arc<rustls::ServerConfig>> {
        self.tls
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|t| Arc::clone(&t.server))
    }

    /// Whether the transport runs with TLS.
    #[must_use]
    pub fn has_tls(&self) -> bool {
        self.tls
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Serves a Raft connection a shared listener accepted over TLS (its
    /// handshake finished with [`Self::server_config`]): frames go to
    /// `node` until the connection ends or its certificate is revoked.
    pub async fn serve_tls<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        s: tokio_rustls::server::TlsStream<S>,
        node: &Node,
    ) {
        let node_names = self
            .tls
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|t| t.node_names);
        serve_accepted(s, node, node_names, self.policy.subscribe(), &self.cut).await;
    }

    /// Serves a plaintext Raft connection a shared listener accepted: it
    /// must start with [`PREFACE`]; refused when this transport runs with
    /// TLS.
    pub async fn serve_plain<S: AsyncRead + Unpin>(&self, mut s: S, node: &Node) {
        if self.has_tls() {
            tracing::warn!(
                node = node.id(),
                "raft: a plaintext connection to a node that runs Raft over TLS; refused"
            );
            return;
        }
        let mut pre = [0u8; PREFACE.len()];
        if s.read_exact(&mut pre).await.is_err() || pre != PREFACE {
            return;
        }
        read_frames(s, node, None, &self.cut, std::future::pending()).await;
    }

    /// Puts new certificates in place (renewed ones): new connections use
    /// them, and every outgoing connection reconnects with them after its
    /// current write.
    ///
    /// # Errors
    /// The transport was started without TLS.
    pub fn set_tls(&self, t: TlsConfig) -> io::Result<()> {
        {
            let mut cur = self.tls.write().unwrap_or_else(PoisonError::into_inner);
            if cur.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "raft tcp: the transport runs without TLS",
                ));
            }
            *cur = Some(t);
        }
        self.policy.send_modify(|p| p.generation += 1);
        Ok(())
    }

    /// How many times [`Self::set_tls`] has replaced the configuration.
    #[must_use]
    pub fn tls_generation(&self) -> u64 {
        self.policy.borrow().generation
    }

    /// Revoked certificates by serial number ([`cert_serial`]): peers
    /// presenting one are refused, and live connections to or from them
    /// close at once. Replaces the previous list.
    pub fn set_revoked(&self, serials: BTreeSet<Vec<u8>>) {
        self.policy.send_if_modified(|p| {
            if *p.revoked == serials {
                return false;
            }
            p.revoked = Arc::new(serials);
            true
        });
    }

    /// Cuts this node off from `peers` (and heals every other link): from
    /// now on frames to them aren't sent and frames from them are dropped,
    /// as a network partition would, while connections stay open. For
    /// fault tests; an empty set heals everything.
    pub fn set_cut(&self, peers: BTreeSet<NodeId>) {
        *self.cut.write().unwrap_or_else(PoisonError::into_inner) = peers;
    }

    /// The peers this node is cut off from ([`TcpTransport::set_cut`]).
    #[must_use]
    pub fn cut(&self) -> BTreeSet<NodeId> {
        self.cut
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Where peer `id` listens. A peer that moved (a restarted pod with a
    /// new address): its writer keeps dialling the old address, so its
    /// queue is dropped here, the next frame starts a writer to the new
    /// one and the old writer ends.
    pub fn set_peer(&self, id: NodeId, addr: SocketAddr) {
        let moved = self
            .peers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, addr)
            .is_some_and(|old| old != addr);
        if moved {
            self.queues
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&id);
        }
    }

    /// Listens on `addr` and hands every frame received to `node`. Returns
    /// the bound address.
    ///
    /// # Errors
    /// The address could not be bound.
    pub async fn listen(self: &Arc<Self>, addr: SocketAddr, node: Node) -> io::Result<SocketAddr> {
        let l = TcpListener::bind(addr).await?;
        let bound = l.local_addr()?;
        let tls = Arc::clone(&self.tls);
        let policy = self.policy.clone();
        let cut = Arc::clone(&self.cut);
        self.handle.spawn(async move {
            loop {
                let Ok((s, _)) = l.accept().await else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let _ = s.set_nodelay(true);
                let node = node.clone();
                // The configuration in place now (certificates are renewed
                // while the node runs).
                let tls = tls.read().unwrap_or_else(PoisonError::into_inner).clone();
                let policy = policy.subscribe();
                let cut = Arc::clone(&cut);
                tokio::spawn(async move {
                    match tls {
                        Some(t) => {
                            let acc = tokio_rustls::TlsAcceptor::from(Arc::clone(&t.server));
                            let Ok(s) = acc.accept(s).await else {
                                return;
                            };
                            serve_accepted(s, &node, t.node_names, policy, &cut).await;
                        }
                        None => {
                            read_frames(s, &node, None, &cut, std::future::pending()).await;
                        }
                    }
                });
            }
        });
        Ok(bound)
    }

    /// Frames dropped so far because a peer's queue was full.
    #[must_use]
    pub fn dropped_frames(&self) -> u64 {
        self.dropped.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn queue(&self, to: NodeId) -> Option<Lanes> {
        let preface = self.preface.load(std::sync::atomic::Ordering::Relaxed);
        let mut qs = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(q) = qs.get(&to)
            && !q.raft.is_closed()
        {
            return Some(q.clone());
        }
        let addr = *self
            .peers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&to)?;
        let (tx, rx) = mpsc::channel(QUEUE);
        let (btx, brx) = mpsc::channel(QUEUE);
        let lanes = Lanes {
            raft: tx,
            bulk: btx,
            bulk_bytes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        qs.insert(to, lanes.clone());
        self.handle.spawn(write_frames(
            addr,
            Arc::clone(&self.tls),
            self.policy.subscribe(),
            (rx, brx, Arc::clone(&lanes.bulk_bytes)),
            (self.me, to, preface),
        ));
        Some(lanes)
    }

    /// Counts a frame to `to` dropped because its queue was full, and logs
    /// it at most every [`LATE_LOG_EVERY`].
    fn note_dropped(&self, to: NodeId, bulk: bool) {
        let n = self
            .dropped
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let mut last = self
            .dropped_logged
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last.is_none_or(|t| t.elapsed() >= LATE_LOG_EVERY) {
            *last = Some(std::time::Instant::now());
            tracing::warn!(
                node = self.me,
                peer = to,
                dropped = n,
                queued = QUEUE,
                bulk,
                "raft tcp: a peer's queue is full; frames to it are dropped"
            );
        }
    }

    fn is_cut(&self, to: NodeId) -> bool {
        self.cut
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&to)
    }
}

impl Transport for TcpTransport {
    fn send(&self, to: NodeId, frame: Vec<u8>) {
        self.send_frame(to, FrameBytes::from_vec(frame));
    }

    fn send_frame(&self, to: NodeId, frame: FrameBytes) {
        if self.is_cut(to) {
            return;
        }
        if let Some(q) = self.queue(to)
            && let Err(mpsc::error::TrySendError::Full(_)) =
                q.raft.try_send((std::time::Instant::now(), frame))
        {
            self.note_dropped(to, false);
        }
    }

    fn send_bulk(&self, to: NodeId, frame: FrameBytes) {
        if self.is_cut(to) {
            return;
        }
        let Some(q) = self.queue(to) else {
            return;
        };
        let n = frame.len();
        q.bulk_bytes
            .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        if let Err(e) = q.bulk.try_send((std::time::Instant::now(), frame)) {
            q.bulk_bytes
                .fetch_sub(n, std::sync::atomic::Ordering::Relaxed);
            if matches!(e, mpsc::error::TrySendError::Full(_)) {
                self.note_dropped(to, true);
            }
        }
    }

    fn bulk_queued(&self, to: NodeId) -> usize {
        self.queues
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&to)
            .map_or(0, |q| {
                q.bulk_bytes.load(std::sync::atomic::Ordering::Relaxed)
            })
    }
}

/// An accepted TLS connection: refused when its certificate is revoked or,
/// with node identity, names no node; otherwise its frames go to `node`.
async fn serve_accepted<S: AsyncRead + AsyncWrite + Unpin>(
    s: tokio_rustls::server::TlsStream<S>,
    node: &Node,
    node_names: bool,
    policy: watch::Receiver<Policy>,
    cut: &RwLock<BTreeSet<NodeId>>,
) {
    let leaf = s
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|c| c.first())
        .map(|c| c.to_vec());
    let serial = leaf.as_deref().and_then(cert_serial);
    if let Some(sn) = &serial
        && policy.borrow().revoked.contains(sn)
    {
        tracing::warn!(node = node.id(), peer = ?leaf.as_deref().and_then(cert_node_id),
            "raft tcp: a peer's certificate is revoked; connection refused");
        return;
    }
    // With node identity, the peer is the node its certificate names, and
    // only that node.
    let peer = if node_names {
        let Some(id) = leaf.as_deref().and_then(cert_node_id) else {
            tracing::warn!(
                node = node.id(),
                "raft tcp: a peer's certificate names no node; connection refused"
            );
            return;
        };
        Some(id)
    } else {
        None
    };
    read_frames(s, node, peer, cut, revoked(policy, serial)).await;
}

/// The sender a frame claims (its header's `from`).
fn frame_sender(frame: &[u8]) -> Option<NodeId> {
    let b: [u8; 8] = frame.get(2..10)?.try_into().ok()?;
    Some(NodeId::from_le_bytes(b))
}

/// Reads frames until the connection ends or `gone` resolves (its
/// certificate was revoked).
async fn read_frames<S: AsyncRead + Unpin>(
    mut s: S,
    node: &Node,
    peer: Option<NodeId>,
    cut: &RwLock<BTreeSet<NodeId>>,
    gone: impl Future<Output = ()>,
) {
    tokio::pin!(gone);
    let mut len = [0u8; 4];
    loop {
        tokio::select! {
            r = s.read_exact(&mut len) => if r.is_err() { return },
            () = &mut gone => {
                tracing::warn!(node = node.id(), ?peer, "raft tcp: a peer's certificate was revoked; connection closed");
                return;
            }
        }
        let n = u32::from_le_bytes(len) as usize;
        if n > MAX_FRAME {
            // A frame this large (a snapshot of a big unit) can't be taken:
            // the sender's retries end the same way, so say so.
            tracing::warn!(
                node = node.id(),
                ?peer,
                bytes = n,
                max = MAX_FRAME,
                "raft tcp: a frame over the size limit; connection closed"
            );
            return;
        }
        let mut buf = vec![0u8; n];
        tokio::select! {
            r = s.read_exact(&mut buf) => if r.is_err() { return },
            () = &mut gone => return,
        }
        if let Some(p) = peer
            && frame_sender(&buf) != Some(p)
        {
            tracing::warn!(node = node.id(), peer = p, claimed = ?frame_sender(&buf),
                "raft tcp: a frame claiming another sender than its certificate names; connection closed");
            return;
        }
        if frame_sender(&buf).is_some_and(|f| {
            cut.read()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&f)
        }) {
            continue;
        }
        // Snapshot chunks the node's receive thread hasn't written yet fill
        // its queue: this connection waits (the sender, paced or not, is held
        // back by TCP), not the node's driver (SE1136).
        let held = std::time::Instant::now();
        while node.snapshot_chunks_backlogged() {
            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
                () = &mut gone => return,
            }
        }
        let held = held.elapsed();
        if held >= LATE_FRAME {
            tracing::warn!(
                node = node.id(),
                ?peer,
                held_ms = u64::try_from(held.as_millis()).unwrap_or(u64::MAX),
                "raft tcp: a connection's frames waited for snapshot chunks to be written"
            );
        }
        node.deliver(buf);
    }
}

async fn connect(
    addr: SocketAddr,
    tls: Option<&TlsConfig>,
    to: NodeId,
    preface: bool,
) -> io::Result<Conn> {
    let mut s = TcpStream::connect(addr).await?;
    s.set_nodelay(true)?;
    if preface && tls.is_none() {
        s.write_all(PREFACE).await?;
    }
    Ok(match tls {
        Some(t) => {
            let c = tokio_rustls::TlsConnector::from(Arc::clone(&t.client));
            // With node identity, the peer must be the node dialled.
            let name = if t.node_names {
                ServerName::try_from(node_name(to))
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?
            } else {
                t.server_name.clone()
            };
            Conn::Tls(Box::new(c.connect(name, s).await?))
        }
        None => Conn::Plain(s),
    })
}

enum Conn {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl Conn {
    /// The serial number of the peer's certificate.
    fn peer_serial(&self) -> Option<Vec<u8>> {
        match self {
            Conn::Plain(_) => None,
            Conn::Tls(s) => s
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|c| c.first())
                .and_then(|c| cert_serial(c)),
        }
    }

    async fn write_all(&mut self, b: &[u8]) -> io::Result<()> {
        match self {
            Conn::Plain(s) => s.write_all(b).await,
            Conn::Tls(s) => s.write_all(b).await,
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        match self {
            Conn::Plain(s) => s.flush().await,
            Conn::Tls(s) => s.flush().await,
        }
    }
}

/// A peer's two queues as its writer sees them: Raft's frames, bulk frames,
/// and the bulk bytes queued and not yet written.
type LaneRx = (
    mpsc::Receiver<Queued>,
    mpsc::Receiver<Queued>,
    Arc<std::sync::atomic::AtomicUsize>,
);

/// Writes queued frames: small pieces gathered in `buf`, a large piece (a
/// large entry's data, shared with the node's log) written where it lies
/// (SE1750). Frames gathered after the first come from Raft's queue first,
/// then the bulk queue; `bulk` adds up the bulk frames' bytes taken (the
/// caller counts them written once the batch ends). Returns the bytes
/// written.
async fn write_batch(
    conn: &mut Conn,
    buf: &mut Vec<u8>,
    first: FrameBytes,
    lanes: &mut LaneRx,
    bulk: &mut usize,
) -> io::Result<usize> {
    let mut sent = 0;
    let mut next = Some(first);
    while let Some(f) = next.take() {
        buf.extend_from_slice(&u32::try_from(f.len()).unwrap_or(u32::MAX).to_le_bytes());
        for p in f.parts() {
            if p.len() < FrameBytes::SHARE_MIN {
                buf.extend_from_slice(p);
                continue;
            }
            if !buf.is_empty() {
                conn.write_all(buf).await?;
                sent += buf.len();
                buf.clear();
            }
            conn.write_all(p).await?;
            sent += p.len();
        }
        if sent + buf.len() < WRITE_CHUNK {
            if let Ok((_, f)) = lanes.0.try_recv() {
                next = Some(f);
            } else if let Ok((_, f)) = lanes.1.try_recv() {
                *bulk += f.len();
                next = Some(f);
            }
        }
    }
    if !buf.is_empty() {
        conn.write_all(buf).await?;
        sent += buf.len();
    }
    conn.flush().await?;
    Ok(sent)
}

async fn write_frames(
    addr: SocketAddr,
    tls: Arc<RwLock<Option<TlsConfig>>>,
    mut policy: watch::Receiver<Policy>,
    mut lanes: LaneRx,
    (me, to, preface): (NodeId, NodeId, bool),
) {
    let mut backoff = Duration::from_millis(50);
    let mut buf = Vec::with_capacity(64 << 10);
    let mut late_logged: Option<std::time::Instant> = None;
    loop {
        let generation = policy.borrow_and_update().generation;
        let t = tls.read().unwrap_or_else(PoisonError::into_inner).clone();
        let connected = connect(addr, t.as_ref(), to, preface).await.and_then(|c| {
            let serial = c.peer_serial();
            if serial
                .as_ref()
                .is_some_and(|s| policy.borrow().revoked.contains(s))
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "the peer's certificate is revoked",
                ));
            }
            Ok((c, serial))
        });
        let (mut conn, serial) = match connected {
            Ok(c) => {
                backoff = Duration::from_millis(50);
                c
            }
            Err(e) => {
                tracing::debug!(node = me, peer = to, error = %e, "raft tcp: connect failed");
                // Frames queued while the peer is unreachable are stale. No
                // queue any more: the peer moved (`set_peer`), stop.
                loop {
                    match lanes.0.try_recv() {
                        Ok(_) => {}
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => return,
                    }
                }
                while let Ok((_, f)) = lanes.1.try_recv() {
                    lanes
                        .2
                        .fetch_sub(f.len(), std::sync::atomic::Ordering::Relaxed);
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(1));
                continue;
            }
        };
        // Renewed certificates (reconnect with them) or the peer's revoked.
        let mut watch = policy.clone();
        let renewed = stale(&mut watch, Some(generation), serial.as_deref());
        tokio::pin!(renewed);
        loop {
            // Raft's frames first; a bulk frame only when none waits.
            let f = tokio::select! {
                biased;
                () = &mut renewed => break,
                f = lanes.0.recv() => f.map(|f| (f, false)),
                f = lanes.1.recv() => f.map(|f| (f, true)),
            };
            let Some(((queued, f), is_bulk)) = f else {
                return;
            };
            let mut bulk = if is_bulk { f.len() } else { 0 };
            let waited = queued.elapsed();
            // A bulk frame waits for its turn by design: only Raft's are
            // logged late.
            if !is_bulk
                && waited >= LATE_FRAME
                && late_logged.is_none_or(|t| t.elapsed() >= LATE_LOG_EVERY)
            {
                late_logged = Some(std::time::Instant::now());
                tracing::warn!(
                    node = me,
                    peer = to,
                    waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
                    behind = lanes.0.len(),
                    "raft tcp: a frame waited long in its peer's queue (a slow write or a busy runtime)"
                );
            }
            buf.clear();
            let began = std::time::Instant::now();
            let written = write_batch(&mut conn, &mut buf, f, &mut lanes, &mut bulk).await;
            lanes
                .2
                .fetch_sub(bulk, std::sync::atomic::Ordering::Relaxed);
            // A burst of frames gathered past the chunk: don't keep its
            // buffer for good.
            if buf.capacity() > 4 * WRITE_CHUNK {
                buf = Vec::with_capacity(64 << 10);
            }
            let Ok(written) = written else {
                break;
            };
            let took = began.elapsed();
            if took >= LATE_FRAME && late_logged.is_none_or(|t| t.elapsed() >= LATE_LOG_EVERY) {
                late_logged = Some(std::time::Instant::now());
                tracing::warn!(
                    node = me,
                    peer = to,
                    took_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX),
                    bytes = written,
                    "raft tcp: a write to a peer took long (the peer reads slowly)"
                );
            }
        }
    }
}
