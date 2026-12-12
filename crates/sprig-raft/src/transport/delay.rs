//! A transport that holds each frame to a peer for a delay before handing
//! it to the transport underneath: a test cluster's WAN latency between
//! nodes on one machine (`SPRIGDB_TEST_LINK_DELAY_FILE`, SE2109).
//!
//! Only test clusters build one: without the delay file the node's
//! transport isn't wrapped, so nothing here is on a production send path.
//! A frame to a peer whose delay is zero goes on at once; others wait in
//! that peer's queue, in order, until their own send time plus the delay
//! (read when sent, so a changed delay applies to the next frame). Frames
//! sent together leave together: latency, not a rate limit. Bulk frames
//! held count in [`Transport::bulk_queued`], so a snapshot sender's window
//! still holds.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::mpsc;

use crate::NodeId;
use crate::transport::{FrameBytes, Transport};

/// A held frame: when it may go, the frame, whether it is bulk.
type Held = (tokio::time::Instant, FrameBytes, bool);

/// The delay to a peer, per Raft id.
pub type DelayFn = dyn Fn(NodeId) -> Duration + Send + Sync;

struct Peer {
    queue: mpsc::UnboundedSender<Held>,
    held_bulk: Arc<AtomicUsize>,
}

/// See the module docs.
pub struct DelayTransport {
    inner: Arc<dyn Transport>,
    delay: Arc<DelayFn>,
    handle: tokio::runtime::Handle,
    peers: Mutex<BTreeMap<NodeId, Peer>>,
}

impl std::fmt::Debug for DelayTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DelayTransport").finish_non_exhaustive()
    }
}

impl DelayTransport {
    /// Wraps `inner`: frames to peer `p` wait `delay(p)`, on tasks of
    /// `handle`'s runtime.
    pub fn new(
        inner: Arc<dyn Transport>,
        handle: tokio::runtime::Handle,
        delay: impl Fn(NodeId) -> Duration + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            delay: Arc::new(delay),
            handle,
            peers: Mutex::new(BTreeMap::new()),
        })
    }

    fn hold(&self, to: NodeId, frame: FrameBytes, bulk: bool) {
        let d = (self.delay)(to);
        if d.is_zero() {
            if bulk {
                self.inner.send_bulk(to, frame);
            } else {
                self.inner.send_frame(to, frame);
            }
            return;
        }
        let at = tokio::time::Instant::now() + d;
        let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        let p = peers.entry(to).or_insert_with(|| {
            let (tx, mut rx) = mpsc::unbounded_channel::<Held>();
            let held_bulk = Arc::new(AtomicUsize::new(0));
            let (inner, held) = (Arc::clone(&self.inner), Arc::clone(&held_bulk));
            self.handle.spawn(async move {
                while let Some((at, frame, bulk)) = rx.recv().await {
                    tokio::time::sleep_until(at).await;
                    if bulk {
                        held.fetch_sub(frame.len(), Ordering::Relaxed);
                        inner.send_bulk(to, frame);
                    } else {
                        inner.send_frame(to, frame);
                    }
                }
            });
            Peer {
                queue: tx,
                held_bulk,
            }
        });
        if bulk {
            p.held_bulk.fetch_add(frame.len(), Ordering::Relaxed);
        }
        let n = frame.len();
        if p.queue.send((at, frame, bulk)).is_err() && bulk {
            p.held_bulk.fetch_sub(n, Ordering::Relaxed);
        }
    }
}

impl Transport for DelayTransport {
    fn send(&self, to: NodeId, frame: Vec<u8>) {
        self.hold(to, FrameBytes::from_vec(frame), false);
    }

    fn send_frame(&self, to: NodeId, frame: FrameBytes) {
        self.hold(to, frame, false);
    }

    fn send_bulk(&self, to: NodeId, frame: FrameBytes) {
        self.hold(to, frame, true);
    }

    fn bulk_queued(&self, to: NodeId) -> usize {
        let held = self
            .peers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&to)
            .map_or(0, |p| p.held_bulk.load(Ordering::Relaxed));
        self.inner.bulk_queued(to) + held
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records when each frame arrived, and its first byte.
    #[derive(Default)]
    struct Recorder(Mutex<Vec<(NodeId, u8, tokio::time::Instant, bool)>>);

    impl Transport for Recorder {
        fn send(&self, to: NodeId, frame: Vec<u8>) {
            self.0
                .lock()
                .unwrap()
                .push((to, frame[0], tokio::time::Instant::now(), false));
        }

        fn send_bulk(&self, to: NodeId, frame: FrameBytes) {
            self.0.lock().unwrap().push((
                to,
                frame.into_vec()[0],
                tokio::time::Instant::now(),
                true,
            ));
        }
    }

    #[test]
    fn frames_wait_their_peers_delay_in_order() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let rec = Arc::new(Recorder::default());
            let t = DelayTransport::new(
                Arc::clone(&rec) as Arc<dyn Transport>,
                tokio::runtime::Handle::current(),
                |to| Duration::from_millis(if to == 2 { 15 } else { 0 }),
            );
            let t0 = tokio::time::Instant::now();
            t.send(3, vec![1]);
            t.send(2, vec![2]);
            t.send_bulk(2, FrameBytes::from_vec(vec![3; 10]));
            assert_eq!(t.bulk_queued(2), 10);
            // The undelayed peer's frame went at once.
            assert_eq!(rec.0.lock().unwrap().len(), 1);
            tokio::time::sleep(Duration::from_millis(5)).await;
            t.send(2, vec![4]);
            tokio::time::sleep(Duration::from_millis(50)).await;
            let got = rec.0.lock().unwrap().clone();
            let seen: Vec<(NodeId, u8, Duration, bool)> = got
                .into_iter()
                .map(|(to, b, at, bulk)| (to, b, at.duration_since(t0), bulk))
                .collect();
            let ms = Duration::from_millis;
            assert_eq!(
                seen,
                vec![
                    (3, 1, ms(0), false),
                    (2, 2, ms(15), false),
                    (2, 3, ms(15), true),
                    (2, 4, ms(20), false),
                ]
            );
            assert_eq!(t.bulk_queued(2), 0);
        });
    }
}
