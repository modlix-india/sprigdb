//! Frames between nodes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::NodeId;
use crate::node::Node;

pub mod delay;
pub mod tcp;

/// Sends a node's frames. Best effort: a frame may be lost, and Raft
/// retries.
pub trait Transport: Send + Sync {
    /// Sends `frame` to `to` without blocking.
    fn send(&self, to: NodeId, frame: Vec<u8>);

    /// Sends a frame given in pieces ([`FrameBytes`]): a large log entry's
    /// bytes are the node's own, shared by every peer's frame. By default
    /// the pieces are joined into one buffer for [`Transport::send`]; the
    /// TCP transport writes them as they are (SE1750).
    fn send_frame(&self, to: NodeId, frame: FrameBytes) {
        self.send(to, frame.into_vec());
    }

    /// Sends a frame of a snapshot transfer (its offers, chunks and
    /// message): bulk data, which must never hold up the group's Raft
    /// messages. Bulk frames to a peer keep their order among themselves;
    /// a frame sent with [`Transport::send_frame`] may overtake them
    /// (SE1528). By default the same as [`Transport::send_frame`].
    fn send_bulk(&self, to: NodeId, frame: FrameBytes) {
        self.send_frame(to, frame);
    }

    /// Bulk bytes queued for `to` and not yet written to it (0 for a
    /// transport that hands frames over at once): a snapshot sender keeps
    /// it within its window (SE1528).
    fn bulk_queued(&self, _to: NodeId) -> usize {
        0
    }
}

/// An encoded frame as pieces sent one after another. A log entry's data
/// of [`FrameBytes::SHARE_MIN`] bytes or more is a piece of its own that
/// shares the entry's bytes (a reference count, not a copy): a large
/// commit's entry is not copied once for each follower (SE1750).
#[derive(Debug, Clone, Default)]
pub struct FrameBytes {
    parts: Vec<bytes::Bytes>,
    len: usize,
}

impl FrameBytes {
    /// Entry data at least this long is shared, not copied, into a frame.
    pub const SHARE_MIN: usize = 64 << 10;

    /// A frame of one piece.
    #[must_use]
    pub fn from_vec(b: Vec<u8>) -> Self {
        let len = b.len();
        Self {
            parts: if len == 0 { Vec::new() } else { vec![b.into()] },
            len,
        }
    }

    /// The frame's length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the frame has no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The pieces, in order.
    #[must_use]
    pub fn parts(&self) -> &[bytes::Bytes] {
        &self.parts
    }

    /// The frame in one buffer (the pieces copied, unless there is one).
    #[must_use]
    pub fn into_vec(mut self) -> Vec<u8> {
        if self.parts.len() == 1 {
            return Vec::from(self.parts.swap_remove(0));
        }
        let mut v = Vec::with_capacity(self.len);
        for p in &self.parts {
            v.extend_from_slice(p);
        }
        v
    }

    /// Appends `b`, copied.
    pub(crate) fn put(&mut self, b: Vec<u8>) {
        if !b.is_empty() {
            self.len += b.len();
            self.parts.push(b.into());
        }
    }

    /// Appends `b`, shared.
    pub(crate) fn share(&mut self, b: bytes::Bytes) {
        if !b.is_empty() {
            self.len += b.len();
            self.parts.push(b);
        }
    }
}

/// Nodes in one process, connected directly. Links can be cut for tests.
#[derive(Debug, Default)]
pub struct MemNetwork {
    nodes: RwLock<BTreeMap<NodeId, Node>>,
    cut: Mutex<BTreeSet<(NodeId, NodeId)>>,
    /// Frames larger than this are dropped (0: no limit), as the TCP
    /// transport refuses frames over its limit.
    max_frame: std::sync::atomic::AtomicUsize,
    /// Frames dropped for their size.
    oversized: std::sync::atomic::AtomicU64,
}

impl MemNetwork {
    /// An empty network.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Adds (or replaces, after a restart) `node`.
    pub fn register(&self, node: &Node) {
        self.nodes
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(node.id(), node.clone());
    }

    /// Removes a node: frames to it are lost.
    pub fn unregister(&self, id: NodeId) {
        self.nodes
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
    }

    /// Drops frames larger than `bytes` from now on (0: no limit).
    pub fn set_max_frame(&self, bytes: usize) {
        self.max_frame
            .store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// Frames dropped so far for being larger than [`MemNetwork::set_max_frame`].
    #[must_use]
    pub fn oversized(&self) -> u64 {
        self.oversized.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Cuts (`true`) or restores frames from `from` to `to`.
    pub fn set_cut(&self, from: NodeId, to: NodeId, cut: bool) {
        let mut c = self.cut.lock().unwrap_or_else(PoisonError::into_inner);
        if cut {
            c.insert((from, to));
        } else {
            c.remove(&(from, to));
        }
    }

    /// Cuts or restores every link to and from `id`.
    pub fn isolate(&self, id: NodeId, cut: bool) {
        let ids: Vec<NodeId> = self
            .nodes
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .copied()
            .collect();
        for o in ids {
            if o != id {
                self.set_cut(id, o, cut);
                self.set_cut(o, id, cut);
            }
        }
    }

    /// A transport for `from`.
    #[must_use]
    pub fn transport(self: &Arc<Self>, from: NodeId) -> Arc<MemTransport> {
        Arc::new(MemTransport {
            net: Arc::clone(self),
            from,
        })
    }
}

/// One node's side of a [`MemNetwork`].
#[derive(Debug)]
pub struct MemTransport {
    net: Arc<MemNetwork>,
    from: NodeId,
}

impl Transport for MemTransport {
    fn send(&self, to: NodeId, frame: Vec<u8>) {
        let max = self
            .net
            .max_frame
            .load(std::sync::atomic::Ordering::Relaxed);
        if max > 0 && frame.len() > max {
            self.net
                .oversized
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return;
        }
        if self
            .net
            .cut
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&(self.from, to))
        {
            return;
        }
        let n = self
            .net
            .nodes
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&to)
            .cloned();
        if let Some(n) = n {
            n.deliver(frame);
        }
    }
}
