//! Transactions as the whole cluster names them, and the wait-for edges a
//! lock table reports for deadlocks across nodes (N2 M14, SE43).
//!
//! A [`TxnId`] is one node's: two nodes may both have a transaction 7. A
//! deadlock that runs through more than one node is found by a per-tenant
//! detector on the tenant's home node, from the edges every node reports,
//! so each transaction in an edge carries a [`GlobalTxn`]: the node that
//! coordinates it, its id there, and when it took its first lock.
//!
//! "Youngest" across nodes is the largest `start` (SE43, N2P-6); ties go to
//! the larger node and then the larger id, so every detector picks the same
//! transaction from the same cycle. Cycles inside one lock table keep the
//! local rule (smallest weight, `InnoDB`'s), found at once on the wait.

use bytes::Bytes;

use super::TxnId;
use crate::keys::Ts;

/// A transaction as the whole cluster names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GlobalTxn {
    /// The node that coordinates it (its session's node).
    pub node: u64,
    /// Its id on that node.
    pub id: TxnId,
    /// The hybrid clock's time when it took its first lock.
    pub start: Ts,
}

impl GlobalTxn {
    /// The encoded length.
    pub const LEN: usize = 24;

    /// The order "youngest" uses: by `start`, then node, then id.
    #[must_use]
    pub fn age_key(&self) -> (Ts, u64, TxnId) {
        (self.start, self.node, self.id)
    }

    /// Whether `self` is younger than `other` (it loses a cross-node
    /// deadlock against it).
    #[must_use]
    pub fn younger_than(&self, other: &GlobalTxn) -> bool {
        self.age_key() > other.age_key()
    }

    /// Fixed 24 bytes: node, id, start, each big-endian.
    #[must_use]
    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[..8].copy_from_slice(&self.node.to_be_bytes());
        out[8..16].copy_from_slice(&self.id.to_be_bytes());
        out[16..].copy_from_slice(&self.start.0.to_be_bytes());
        out
    }

    /// The inverse of [`GlobalTxn::encode`]; `None` for any other length.
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<GlobalTxn> {
        if b.len() != Self::LEN {
            return None;
        }
        let word = |i: usize| {
            let mut w = [0u8; 8];
            w.copy_from_slice(&b[i..i + 8]);
            u64::from_be_bytes(w)
        };
        Some(GlobalTxn {
            node: word(0),
            id: word(8),
            start: Ts(word(16)),
        })
    }
}

/// The youngest of `members` (the victim of a cross-node cycle).
#[must_use]
pub fn youngest(members: &[GlobalTxn]) -> Option<GlobalTxn> {
    members.iter().copied().max_by_key(GlobalTxn::age_key)
}

/// One wait-for edge a lock table reports: `waiter` waits for `holder`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitEdge {
    /// The waiting transaction.
    pub waiter: GlobalTxn,
    /// A transaction it waits for (a holder, or an earlier waiter whose
    /// request conflicts with its own).
    pub holder: GlobalTxn,
    /// The physical key waited on.
    pub key: Bytes,
    /// An insert waiting for the holder's gap lock (insert intention).
    pub insert: bool,
    /// When the wait began, in the lock table's clock's milliseconds.
    pub since_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(node: u64, id: TxnId, start: u64) -> GlobalTxn {
        GlobalTxn {
            node,
            id,
            start: Ts(start),
        }
    }

    #[test]
    fn youngest_is_the_latest_start_then_node_then_id() {
        assert!(g(1, 1, 20).younger_than(&g(2, 9, 10)));
        assert!(g(2, 1, 10).younger_than(&g(1, 9, 10)));
        assert!(g(1, 9, 10).younger_than(&g(1, 1, 10)));
        assert_eq!(
            youngest(&[g(3, 5, 7), g(1, 2, 9), g(2, 8, 9)]),
            Some(g(2, 8, 9))
        );
        assert_eq!(youngest(&[]), None);
    }

    #[test]
    fn encodes_and_decodes() {
        let x = g(u64::MAX, 42, Ts::from_parts(1_795_000_000_000, 7).0);
        let e = x.encode();
        assert_eq!(GlobalTxn::decode(&e), Some(x));
        assert_eq!(GlobalTxn::decode(&e[..23]), None);
        // Encoded order of the start field follows the timestamp's.
        assert!(g(0, 0, 5).encode()[16..] < g(0, 0, 6).encode()[16..]);
    }
}
