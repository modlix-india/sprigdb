//! The shared peer RPC channels across a peer's restart and across the
//! runtimes that use them (SE2044), against in-process peer servers (the
//! deadlock service, which answers `Confirm` without an engine).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sprig_api::proto::internal::DeadlockConfirmRequest;
use sprig_api::proto::internal::deadlock_peer_client::DeadlockPeerClient;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use super::{SPLICE_CONNS, cached, learn, rpc_channel, splice_channel_tls, splices_cached};
use crate::registry::{GatewayRecord, GatewayState, Load};

/// What a call after the peer is back may take: well under any call's
/// bound (SE2043: a lock call's is its lock wait plus 15 s).
const SOON: Duration = Duration::from_secs(2);

/// A peer server: the deadlock service over hyper's HTTP/2, as the peer
/// listener serves it (`peer::serve`).
struct Peer {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
    /// TCP connections accepted.
    accepted: Arc<AtomicUsize>,
}

impl Peer {
    fn serve(listener: TcpListener) -> Peer {
        let routes =
            tonic::service::Routes::new(crate::deadlock::DeadlockService::server()).prepare();
        let stop = CancellationToken::new();
        let s = stop.clone();
        let accepted = Arc::new(AtomicUsize::new(0));
        let n = Arc::clone(&accepted);
        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                let sock = tokio::select! {
                    () = s.cancelled() => break,
                    r = listener.accept() => match r {
                        Ok((sock, _)) => sock,
                        Err(_) => continue,
                    },
                };
                n.fetch_add(1, Ordering::SeqCst);
                let svc = hyper_util::service::TowerToHyperService::new(routes.clone());
                conns.spawn(async move {
                    let _ = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .http2_only()
                    .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                    .await;
                });
            }
            // As kill -9: the listener and every connection close at once.
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        });
        Peer {
            stop,
            task,
            accepted,
        }
    }

    async fn kill(self) {
        self.stop.cancel();
        let _ = self.task.await;
    }
}

/// Binds `addr` again (its old connections may hold it for a moment).
async fn rebind(addr: SocketAddr) -> TcpListener {
    let t0 = Instant::now();
    loop {
        match TcpListener::bind(addr).await {
            Ok(l) => return l,
            Err(e) => {
                assert!(t0.elapsed() < Duration::from_secs(10), "rebind {addr}: {e}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

/// One `Confirm` on `ch`, within `limit`: `Ok` when the peer answered.
async fn confirm(ch: tonic::transport::Channel, limit: Duration) -> Result<(), String> {
    let mut c = DeadlockPeerClient::new(ch);
    let mut req = tonic::Request::new(DeadlockConfirmRequest::default());
    req.set_timeout(limit);
    match tokio::time::timeout(limit, c.confirm(req)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(s)) => Err(format!("status {s}")),
        Err(_) => Err(format!("no answer within {limit:?}")),
    }
}

/// The peer's readiness probe: a call on a channel of its own answers.
async fn ready(addr: SocketAddr) {
    let t0 = Instant::now();
    loop {
        let ch = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        if confirm(ch, Duration::from_secs(1)).await.is_ok() {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "{addr} never answered"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn record(node: u64, addr: SocketAddr, incarnation: u64) -> GatewayRecord {
    GatewayRecord {
        gateway_id: format!("gw-{node}"),
        slot: 0,
        version: "test".into(),
        addr: addr.ip().to_string(),
        listeners: std::iter::once(("peer".to_owned(), addr.port())).collect(),
        state: GatewayState::Ready,
        catalog_formats: vec![],
        authorizers: vec![],
        load: Load::default(),
        kafka_host: None,
        degraded: std::collections::BTreeMap::new(),
        raft_node: Some(node),
        incarnation,
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// SE2044's cause: the deadlock detector opens peer channels on a
/// current-thread runtime it drives only inside `block_on`, once a period
/// and not at all while idle. A channel it opened first used to run its
/// request queue and connection there, so a call from any other runtime
/// waited, unseen by the peer, until the detector ran again: for good when
/// it was idle.
#[test]
fn a_channel_first_opened_on_a_runtime_that_stops_running_still_answers() {
    let rt = runtime();
    let (addr, peer) = rt.block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        (l.local_addr().unwrap(), Peer::serve(l))
    });
    let a = addr.to_string();
    // The detector's way: opened, and called once, inside block_on.
    let side = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    side.block_on(async {
        confirm(rpc_channel(None, &a).unwrap(), SOON).await.unwrap();
    });
    // `side` stays alive and idle; the cached channel serves other calls.
    assert!(cached(&a));
    rt.block_on(async {
        for i in 0..3 {
            let t0 = Instant::now();
            let r = confirm(rpc_channel(None, &a).unwrap(), SOON).await;
            assert!(r.is_ok(), "call {i} after the opener went idle: {r:?}");
            assert!(t0.elapsed() < SOON);
        }
    });
    drop(side);
    rt.block_on(peer.kill());
}

/// A peer killed and started again on the same port: the cached channel
/// (opened before the kill, never dropped) answers the first call after
/// the peer's readiness probe within [`SOON`] (tonic re-dials a lazy
/// channel whose connection closed); and the peer's record naming a new
/// incarnation drops its channels before its address is handed out.
#[test]
fn a_peer_killed_and_restarted_on_its_port_answers_the_first_call_soon() {
    const NODE: u64 = 9_044;
    let rt = runtime();
    rt.block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let a = addr.to_string();
        let mut peer = Peer::serve(l);
        let (map, restarted) = learn(&[record(NODE, addr, 1)]);
        assert_eq!(map.get(&NODE), Some(&a));
        assert!(restarted.is_empty());
        confirm(rpc_channel(None, &a).unwrap(), SOON).await.unwrap();
        for round in 0..3 {
            peer.kill().await;
            if round == 0 {
                // While it is down a call fails at once (refused), and
                // doesn't wait.
                let t0 = Instant::now();
                let r = confirm(rpc_channel(None, &a).unwrap(), SOON).await;
                assert!(r.is_err(), "a call to a stopped peer answered");
                assert!(
                    t0.elapsed() < SOON,
                    "a call to a stopped peer waited: {r:?}"
                );
            }
            peer = Peer::serve(rebind(addr).await);
            ready(addr).await;
            let t0 = Instant::now();
            let r = confirm(rpc_channel(None, &a).unwrap(), SOON).await;
            assert!(
                r.is_ok(),
                "round {round}: the first call after the restart: {r:?}"
            );
            assert!(t0.elapsed() < SOON);
        }
        // The same incarnation again: nothing dropped.
        let (_, restarted) = learn(&[record(NODE, addr, 1)]);
        assert!(restarted.is_empty());
        assert!(cached(&a));
        // A new incarnation: its channels go before learn returns.
        let (map, restarted) = learn(&[record(NODE, addr, 2)]);
        assert_eq!(restarted, vec![a.clone()]);
        assert!(!cached(&a), "the restarted node's channel is still cached");
        assert_eq!(map.get(&NODE), Some(&a));
        let t0 = Instant::now();
        confirm(rpc_channel(None, &a).unwrap(), SOON).await.unwrap();
        assert!(t0.elapsed() < SOON);
        // A record without an incarnation (an older build) isn't a restart;
        // a record at another address is.
        let (_, restarted) = learn(&[record(NODE, addr, 0)]);
        assert!(restarted.is_empty());
        let other: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let (_, restarted) = learn(&[record(NODE, other, 0)]);
        assert_eq!(restarted, vec![a.clone()]);
        peer.kill().await;
    });
}

/// SE2051's cause: every session handed to a node went over one HTTP/2
/// connection, whose stream store is behind one lock on both nodes, so a
/// hold-up of that connection stopped every forwarded session at once.
/// Splices now take [`SPLICE_CONNS`] connections in turn (SE2053).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn splices_to_one_node_spread_over_several_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = Peer::serve(listener);
    ready(addr).await;
    let before = peer.accepted.load(Ordering::SeqCst);
    let a = addr.to_string();
    let chans: Vec<_> = (0..2 * SPLICE_CONNS)
        .map(|_| splice_channel_tls(None, &a).unwrap())
        .collect();
    for ch in chans {
        confirm(ch, SOON).await.unwrap();
    }
    assert_eq!(splices_cached(&a), SPLICE_CONNS, "cached splice channels");
    assert_eq!(
        peer.accepted.load(Ordering::SeqCst) - before,
        SPLICE_CONNS,
        "TCP connections the splices opened"
    );
    peer.kill().await;
}
