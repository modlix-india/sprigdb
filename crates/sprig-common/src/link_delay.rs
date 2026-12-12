//! A test cluster's WAN delay without root or netem (N3P-12, SE2109):
//! `SPRIGDB_TEST_LINK_DELAY_FILE` names a file of one-way delays per peer,
//! which this node adds to what it sends.
//!
//! - **Test clusters only.** The file is honoured only with
//!   `SPRIGDB_ENGINE_INSECURE_CLUSTER=true`, as the Raft cut file and the
//!   test clock are; otherwise it is ignored with a warning. Real WAN tests
//!   (the OCI windows) use `tc netem`.
//! - **What it delays.** Raft frames to a peer (by Raft id, wrapped around
//!   the transport where the node starts Raft) and peer gRPC calls (by the
//!   peer's address, through [`connector`]): each byte a call sends waits
//!   the delay on its way out, and each byte of the answer on its way back,
//!   so a call's round trip grows by twice the delay. Delays add latency,
//!   not a rate limit: what is sent together arrives together, later.
//! - **The file**, re-read every [`RELOAD_EVERY`] (as the cut file is), one
//!   peer per line: `<raft id> <ms>` or `<host>:<port> <ms>` (also with
//!   `=` or `,` between), `#` starting a comment. An empty or missing file
//!   delays nothing. `tools/live/stack.sh up --dcs ... --wan a-b=30` writes
//!   one per gateway from round trips between DCs, half each way.
//! - **Unset costs nothing:** [`active`] is a cached `Option` read once per
//!   Raft start and once per peer channel; unset, the transport isn't
//!   wrapped and channels connect as before.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, OnceLock, PoisonError, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{mpsc, oneshot};

/// The variable naming the delay file.
pub const LINK_DELAY_FILE_VAR: &str = "SPRIGDB_TEST_LINK_DELAY_FILE";
/// The test-cluster switch the file needs (the gateway's
/// `SPRIGDB_ENGINE_INSECURE_CLUSTER`).
pub const INSECURE_CLUSTER_VAR: &str = "SPRIGDB_ENGINE_INSECURE_CLUSTER";
/// How often the file is read again.
pub const RELOAD_EVERY: Duration = Duration::from_millis(100);

/// One-way delays per peer, as a delay file lists them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Delays {
    raft: BTreeMap<u64, Duration>,
    addrs: BTreeMap<String, Duration>,
}

impl Delays {
    /// The delays a file's text lists; lines that don't parse are skipped.
    #[must_use]
    pub fn parse(text: &str) -> Self {
        let mut d = Self::default();
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or_default();
            let mut it = line
                .split(|c: char| c.is_whitespace() || c == '=' || c == ',')
                .filter(|t| !t.is_empty());
            let (Some(peer), Some(ms), None) = (it.next(), it.next(), it.next()) else {
                continue;
            };
            let Ok(ms) = ms.parse::<u64>() else {
                continue;
            };
            let delay = Duration::from_millis(ms);
            if let Ok(id) = peer.parse::<u64>() {
                d.raft.insert(id, delay);
            } else if peer.contains(':') {
                d.addrs.insert(peer.to_owned(), delay);
            }
        }
        d
    }

    /// The delay to Raft node `id`.
    #[must_use]
    pub fn raft(&self, id: u64) -> Duration {
        self.raft.get(&id).copied().unwrap_or_default()
    }

    /// The delay to the peer at `host_port`.
    #[must_use]
    pub fn addr(&self, host_port: &str) -> Duration {
        self.addrs.get(host_port).copied().unwrap_or_default()
    }

    /// Whether nothing is delayed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.raft.is_empty() && self.addrs.is_empty()
    }
}

/// A delay file followed while the process runs.
#[derive(Debug, Default)]
pub struct LinkDelays {
    current: RwLock<Arc<Delays>>,
}

impl LinkDelays {
    /// Delays that change only through [`LinkDelays::set`] (tests).
    #[must_use]
    pub fn fixed(d: Delays) -> Arc<Self> {
        Arc::new(Self {
            current: RwLock::new(Arc::new(d)),
        })
    }

    /// Follows the file at `path`: read now, then every [`RELOAD_EVERY`]
    /// on a thread of its own.
    #[must_use]
    pub fn follow(path: PathBuf) -> Arc<Self> {
        let read = |p: &PathBuf| {
            std::fs::read_to_string(p)
                .map(|t| Delays::parse(&t))
                .unwrap_or_default()
        };
        let me = Self::fixed(read(&path));
        tracing::warn!(file = %path.display(), delays = ?*me.now(), "test cluster: link delays from {LINK_DELAY_FILE_VAR}");
        let w = Arc::downgrade(&me);
        let spawned = std::thread::Builder::new()
            .name("sprig-link-delay".into())
            .spawn(move || {
                while let Some(me) = w.upgrade() {
                    let want = read(&path);
                    if *me.now() != want {
                        tracing::warn!(delays = ?want, "test cluster: link delays changed");
                        me.set(want);
                    }
                    drop(me);
                    std::thread::sleep(RELOAD_EVERY);
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(error = %e, "the link delay file isn't followed");
        }
        me
    }

    /// The delays now.
    #[must_use]
    pub fn now(&self) -> Arc<Delays> {
        Arc::clone(&self.current.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Replaces the delays.
    pub fn set(&self, d: Delays) {
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(d);
    }

    /// The delay to Raft node `id` now.
    #[must_use]
    pub fn raft(&self, id: u64) -> Duration {
        self.now().raft(id)
    }

    /// The delay to the peer at the first of `keys` the file lists.
    #[must_use]
    pub fn addr(&self, keys: &[String]) -> Duration {
        let d = self.now();
        keys.iter()
            .map(|k| d.addr(k))
            .find(|d| !d.is_zero())
            .unwrap_or_default()
    }
}

/// The delay file `get` (the environment) configures: `None` when unset,
/// or when the cluster isn't a test cluster (then with a warning).
#[must_use]
pub fn configured(get: impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    let path = get(LINK_DELAY_FILE_VAR)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())?;
    if !get(INSECURE_CLUSTER_VAR).is_some_and(|v| v.trim().eq_ignore_ascii_case("true")) {
        tracing::warn!(
            "{LINK_DELAY_FILE_VAR} ignored: test clusters only ({INSECURE_CLUSTER_VAR}=true)"
        );
        return None;
    }
    Some(PathBuf::from(path))
}

/// This process's link delays: `Some` only on a test cluster with
/// [`LINK_DELAY_FILE_VAR`] set (read once; the file is followed from
/// then on).
#[must_use]
pub fn active() -> Option<&'static Arc<LinkDelays>> {
    static ACTIVE: OnceLock<Option<Arc<LinkDelays>>> = OnceLock::new();
    ACTIVE
        .get_or_init(|| configured(|k| std::env::var(k).ok()).map(LinkDelays::follow))
        .as_ref()
}

/// A connector for a peer gRPC channel that delays its bytes
/// (`Endpoint::connect_with_connector_lazy`); `None` unless [`active`].
/// Use it as:
///
/// ```ignore
/// let ch = match sprig_common::link_delay::connector() {
///     Some(c) => ep.connect_with_connector_lazy(c),
///     None => ep.connect_lazy(),
/// };
/// ```
#[must_use]
pub fn connector() -> Option<DelayConnector> {
    active().map(|d| DelayConnector {
        delays: Arc::clone(d),
    })
}

/// The runtime the delayed connections' relays run on (one per process,
/// started on first use): their sockets live there, whoever's runtime
/// opened the channel.
fn relay_runtime() -> io::Result<&'static tokio::runtime::Runtime> {
    static RT: OnceLock<Option<tokio::runtime::Runtime>> = OnceLock::new();
    RT.get_or_init(|| {
        match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("sprig-link-delay-io")
            .enable_all()
            .build()
        {
            Ok(rt) => Some(rt),
            Err(e) => {
                tracing::error!(error = %e, "the link delay runtime didn't start");
                None
            }
        }
    })
    .as_ref()
    .ok_or_else(|| io::Error::other("the link delay runtime didn't start"))
}

/// Connects peer channels through a relay that delays each direction by
/// the delay file's entry for the peer ([`connector`]).
#[derive(Debug, Clone)]
pub struct DelayConnector {
    delays: Arc<LinkDelays>,
}

impl DelayConnector {
    /// A connector over `delays` (tests; products use [`connector`]).
    #[must_use]
    pub fn new(delays: Arc<LinkDelays>) -> Self {
        Self { delays }
    }
}

type Chunk = (tokio::time::Instant, Bytes);

impl tower_service::Service<hyper::Uri> for DelayConnector {
    type Response = DelayedIo;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<DelayedIo>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: hyper::Uri) -> Self::Future {
        let delays = Arc::clone(&self.delays);
        Box::pin(async move {
            let host = uri
                .host()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "a URI with no host"))?
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_owned();
            let port = uri
                .port_u16()
                .unwrap_or(if uri.scheme_str() == Some("https") {
                    443
                } else {
                    80
                });
            let rt = relay_runtime()?;
            let (tx, rx) = oneshot::channel();
            rt.spawn(async move {
                let s = match tokio::net::TcpStream::connect((host.as_str(), port)).await {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        return;
                    }
                };
                let _ = s.set_nodelay(true);
                let mut keys = vec![format!("{host}:{port}")];
                if let Ok(a) = s.peer_addr() {
                    keys.push(a.to_string());
                }
                let (out_tx, out_rx) = mpsc::unbounded_channel();
                let (in_tx, in_rx) = mpsc::unbounded_channel();
                let io = DelayedIo {
                    out: Some(out_tx),
                    inbound: in_rx,
                    pending: Bytes::new(),
                };
                if tx.send(Ok(io)).is_err() {
                    return;
                }
                let (r, w) = s.into_split();
                let keys = Arc::new(keys);
                let (d1, k1) = (Arc::clone(&delays), Arc::clone(&keys));
                tokio::join!(
                    send_delayed(out_rx, w, move || d1.addr(&k1)),
                    receive_delayed(r, in_tx, move || delays.addr(&keys)),
                );
            });
            rx.await
                .map_err(|_| io::Error::other("the link delay relay stopped"))?
        })
    }
}

/// Writes what the channel sent to the socket, each chunk `delay()` after
/// it was sent; shuts the socket's sending side when the channel closes.
async fn send_delayed(
    mut rx: mpsc::UnboundedReceiver<Chunk>,
    mut w: tokio::net::tcp::OwnedWriteHalf,
    delay: impl Fn() -> Duration,
) {
    while let Some((at, mut b)) = rx.recv().await {
        tokio::time::sleep_until(at + delay()).await;
        while !b.is_empty() {
            match std::future::poll_fn(|cx| Pin::new(&mut w).poll_write(cx, &b)).await {
                Ok(0) | Err(_) => return,
                Ok(n) => b.advance(n),
            }
        }
    }
    let _ = std::future::poll_fn(|cx| Pin::new(&mut w).poll_shutdown(cx)).await;
}

/// Reads the socket and hands each chunk to the channel `delay()` after it
/// arrived, in order; ends at the socket's end.
async fn receive_delayed(
    mut r: tokio::net::tcp::OwnedReadHalf,
    tx: mpsc::UnboundedSender<Bytes>,
    delay: impl Fn() -> Duration,
) {
    let (held_tx, mut held_rx) = mpsc::unbounded_channel::<Chunk>();
    let read = async move {
        let mut buf = vec![0u8; 64 << 10];
        loop {
            let mut rb = ReadBuf::new(&mut buf);
            match std::future::poll_fn(|cx| Pin::new(&mut r).poll_read(cx, &mut rb)).await {
                Ok(()) if !rb.filled().is_empty() => {
                    let chunk = Bytes::copy_from_slice(rb.filled());
                    if held_tx.send((tokio::time::Instant::now(), chunk)).is_err() {
                        return;
                    }
                }
                _ => return,
            }
        }
    };
    let hand = async move {
        while let Some((at, b)) = held_rx.recv().await {
            tokio::time::sleep_until(at + delay()).await;
            if tx.send(b).is_err() {
                return;
            }
        }
    };
    tokio::join!(read, hand);
}

/// A delayed peer connection as the channel sees it ([`DelayConnector`]).
#[derive(Debug)]
pub struct DelayedIo {
    out: Option<mpsc::UnboundedSender<Chunk>>,
    inbound: mpsc::UnboundedReceiver<Bytes>,
    pending: Bytes,
}

impl hyper::rt::Read for DelayedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pending.is_empty() {
            match self.inbound.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                // The socket ended: end of stream.
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Ready(Some(b)) => self.pending = b,
            }
        }
        let n = self.pending.len().min(buf.remaining());
        buf.put_slice(&self.pending[..n]);
        self.pending.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl hyper::rt::Write for DelayedIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let sent = self.out.as_ref().is_some_and(|tx| {
            tx.send((tokio::time::Instant::now(), Bytes::copy_from_slice(buf)))
                .is_ok()
        });
        Poll::Ready(if sent {
            Ok(buf.len())
        } else {
            Err(io::ErrorKind::BrokenPipe.into())
        })
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.out = None;
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_lists_raft_ids_and_addresses() {
        let d = Delays::parse(
            "# DC a to DC b\n2 15\n3=30, \n127.0.0.1:45203 15\nlocalhost:9 7 # x\nbad line here\n4 x\n",
        );
        assert_eq!(d.raft(2), Duration::from_millis(15));
        assert_eq!(d.raft(3), Duration::from_millis(30));
        assert_eq!(d.raft(4), Duration::ZERO);
        assert_eq!(d.addr("127.0.0.1:45203"), Duration::from_millis(15));
        assert_eq!(d.addr("localhost:9"), Duration::from_millis(7));
        assert!(Delays::parse("").is_empty());
    }

    #[test]
    fn only_test_clusters_take_the_file() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                pairs
                    .iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| (*v).to_owned())
            }
        };
        assert_eq!(configured(env(&[])), None);
        assert_eq!(configured(env(&[(LINK_DELAY_FILE_VAR, "/tmp/d")])), None);
        assert_eq!(
            configured(env(&[
                (LINK_DELAY_FILE_VAR, "/tmp/d"),
                (INSECURE_CLUSTER_VAR, "false")
            ])),
            None
        );
        assert_eq!(
            configured(env(&[
                (LINK_DELAY_FILE_VAR, " /tmp/d "),
                (INSECURE_CLUSTER_VAR, "TRUE")
            ])),
            Some(PathBuf::from("/tmp/d"))
        );
        assert_eq!(
            configured(env(&[
                (LINK_DELAY_FILE_VAR, " "),
                (INSECURE_CLUSTER_VAR, "true")
            ])),
            None
        );
    }

    /// Writes `ping` and reads the echo back; the round trip's time.
    async fn ping(io: &mut DelayedIo) -> Duration {
        use hyper::rt::{Read as _, Write as _};
        let t0 = std::time::Instant::now();
        std::future::poll_fn(|cx| Pin::new(&mut *io).poll_write(cx, b"ping"))
            .await
            .unwrap();
        let mut got = Vec::new();
        while got.len() < 4 {
            let mut raw = [std::mem::MaybeUninit::<u8>::uninit(); 16];
            let mut rb = hyper::rt::ReadBuf::uninit(&mut raw);
            std::future::poll_fn(|cx| Pin::new(&mut *io).poll_read(cx, rb.unfilled()))
                .await
                .unwrap();
            got.extend_from_slice(rb.filled());
        }
        assert_eq!(got, b"ping");
        t0.elapsed()
    }

    /// A round trip through the connector grows by twice the delay, and
    /// changing the delay takes effect on a live connection.
    #[test]
    fn the_connector_delays_both_ways() {
        use tower_service::Service as _;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // An echo server.
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut s, _) = l.accept().await.unwrap();
                let mut buf = [0u8; 64];
                loop {
                    let mut rb = ReadBuf::new(&mut buf);
                    if std::future::poll_fn(|cx| Pin::new(&mut s).poll_read(cx, &mut rb))
                        .await
                        .is_err()
                        || rb.filled().is_empty()
                    {
                        return;
                    }
                    let n = rb.filled().len();
                    let data = buf[..n].to_vec();
                    let _ = std::future::poll_fn(|cx| Pin::new(&mut s).poll_write(cx, &data)).await;
                }
            });
            let mut ds = Delays::default();
            ds.addrs.insert(addr.to_string(), Duration::from_millis(40));
            let delays = LinkDelays::fixed(ds);
            let mut c = DelayConnector::new(Arc::clone(&delays));
            let uri: hyper::Uri = format!("http://{addr}").parse().unwrap();
            let mut io = c.call(uri).await.unwrap();
            let rtt = ping(&mut io).await;
            assert!(rtt >= Duration::from_millis(80), "{rtt:?}");
            delays.set(Delays::default());
            let rtt = ping(&mut io).await;
            assert!(rtt < Duration::from_millis(40), "{rtt:?}");
        });
    }
}
