//! Leader leases on monotonic clocks.
//!
//! A leader records, per follower, the send time of each recent frame that
//! carried one of this group's messages. When the follower's next frame
//! acknowledges one of those frames and carries a response of this group in
//! the leader's term, the follower accepted the leader after that send, so
//! it refuses other candidates for an election timeout from a moment no
//! earlier than the send. The lease starts at the send time a quorum of
//! voters supports (the leader counts as now) and is used for the lease
//! minus the margin.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use raft::prelude::ConfState;

use crate::NodeId;

/// Sends remembered per follower.
const KEEP: usize = 8;

#[derive(Debug, Default)]
pub(crate) struct Lease {
    term: u64,
    /// Leader transfers started in this term, by target: the leader's last
    /// index when each started. A target that got the transfer's
    /// `MsgTimeoutNow` campaigns at once and wins votes despite their
    /// leases, so the lease is off while a transfer runs, and after one
    /// that didn't move the leadership until its target has accepted, in
    /// this term, an entry appended after it ([`Lease::settle_transfers`],
    /// SE1990).
    transfers: Vec<(NodeId, u64)>,
    /// Per follower: (frame seq, send time) of recent frames carrying this
    /// group's messages.
    sent: Vec<(NodeId, VecDeque<(u64, Instant)>)>,
    /// Per follower: the latest send time it accepted.
    support: Vec<(NodeId, Instant)>,
}

impl Lease {
    /// Starts over for a new term (as leader) or drops everything.
    pub(crate) fn reset(&mut self, term: u64) {
        *self = Lease {
            term,
            ..Lease::default()
        };
    }

    pub(crate) fn term(&self) -> u64 {
        self.term
    }

    /// A leader transfer to `to` started, or sent its `MsgTimeoutNow` again,
    /// with the leader's log ending at `last`. Proposals are refused while
    /// it runs, but raft-rs still appends its auto-leave of a joint
    /// configuration, so the fence only ever moves up (SE2134).
    pub(crate) fn transfer_started(&mut self, to: NodeId, last: u64) {
        match self.transfers.iter_mut().find(|(n, _)| *n == to) {
            Some((_, l)) => *l = (*l).max(last),
            None => self.transfers.push((to, last)),
        }
    }

    /// Whether a transfer of this term may still hold the lease back.
    pub(crate) fn transfers_pending(&self) -> bool {
        !self.transfers.is_empty()
    }

    /// Once no transfer runs: forgets the transfers that can no longer
    /// elect their target, and returns the newest last index of those
    /// left. A target can't be elected once it accepted, in this term, an
    /// entry appended after its transfer (`matched`: its match index in
    /// this term; `None`: no longer a member). It didn't act on the
    /// transfer's `MsgTimeoutNow` before (it would have campaigned in a
    /// newer term), and drops it should it come later (older than the
    /// frame it came after, SE1991). When the last one goes, the lease
    /// starts over from frames sent after now.
    pub(crate) fn settle_transfers(
        &mut self,
        matched: impl Fn(NodeId) -> Option<u64>,
    ) -> Option<u64> {
        if self.transfers.is_empty() {
            return None;
        }
        self.transfers
            .retain(|(n, last)| matched(*n).is_some_and(|m| m <= *last));
        if self.transfers.is_empty() {
            self.sent.clear();
            self.support.clear();
        }
        self.transfers.iter().map(|(_, l)| *l).max()
    }

    /// A frame with seq `seq` carrying this group's message went to `to`.
    pub(crate) fn on_send(&mut self, to: NodeId, seq: u64, now: Instant) {
        let i = if let Some(i) = self.sent.iter().position(|(n, _)| *n == to) {
            i
        } else {
            self.sent.push((to, VecDeque::new()));
            self.sent.len() - 1
        };
        let q = &mut self.sent[i].1;
        if q.len() == KEEP {
            q.pop_front();
        }
        q.push_back((seq, now));
    }

    /// `from` acknowledged frames `acks` in a frame that also carried its
    /// response in this term.
    pub(crate) fn on_ack(&mut self, from: NodeId, acks: &[u64]) {
        let Some(i) = self.sent.iter().position(|(n, _)| *n == from) else {
            return;
        };
        let q = &mut self.sent[i].1;
        let mut best: Option<Instant> = None;
        for (seq, t) in q.iter() {
            if acks.contains(seq) && best.is_none_or(|b| *t > b) {
                best = Some(*t);
            }
        }
        let Some(t) = best else {
            return;
        };
        q.retain(|(_, st)| *st > t);
        match self.support.iter_mut().find(|(n, _)| *n == from) {
            Some((_, s)) => {
                if t > *s {
                    *s = t;
                }
            }
            None => self.support.push((from, t)),
        }
    }

    fn support_of(&self, n: NodeId) -> Option<Instant> {
        self.support.iter().find(|(m, _)| *m == n).map(|(_, t)| *t)
    }

    /// The send time a majority of `voters` supports (`me` as `now`).
    fn quorum_start(&self, voters: &[u64], me: NodeId, now: Instant) -> Option<Instant> {
        if voters.is_empty() {
            return Some(now);
        }
        let mut times: Vec<Option<Instant>> = voters
            .iter()
            .map(|v| {
                if *v == me {
                    Some(now)
                } else {
                    self.support_of(*v)
                }
            })
            .collect();
        // Newest first; `None` (no support) sorts last.
        times.sort_by(|a, b| b.cmp(a));
        let q = voters.len() / 2 + 1;
        times.get(q - 1).copied().flatten()
    }

    /// When the lease ends, if it holds now: both halves of a joint
    /// configuration must support it. Transfers are checked apart
    /// ([`Lease::transfers_pending`]).
    pub(crate) fn valid_until(
        &self,
        cs: &ConfState,
        me: NodeId,
        now: Instant,
        usable: Duration,
    ) -> Option<(Instant, Instant)> {
        let a = self.quorum_start(&cs.voters, me, now)?;
        let b = self.quorum_start(&cs.voters_outgoing, me, now)?;
        let start = a.min(b);
        let end = start + usable;
        (now < end).then_some((start, end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cs(voters: &[u64]) -> ConfState {
        let mut c = ConfState::default();
        c.voters = voters.to_vec();
        c
    }

    #[test]
    fn a_quorum_of_acks_starts_the_lease() {
        let t0 = Instant::now();
        let usable = Duration::from_millis(800);
        let mut l = Lease::default();
        l.reset(3);
        l.on_send(2, 10, t0);
        l.on_send(3, 20, t0 + Duration::from_millis(5));
        // No acks yet: no lease (the leader alone is not a quorum of 3).
        assert!(
            l.valid_until(&cs(&[1, 2, 3]), 1, t0 + Duration::from_millis(10), usable)
                .is_none()
        );
        // An ack for a frame that didn't carry the group counts for nothing.
        l.on_ack(2, &[9]);
        assert!(
            l.valid_until(&cs(&[1, 2, 3]), 1, t0 + Duration::from_millis(10), usable)
                .is_none()
        );
        l.on_ack(2, &[10]);
        let (start, end) = l
            .valid_until(&cs(&[1, 2, 3]), 1, t0 + Duration::from_millis(10), usable)
            .expect("lease");
        assert_eq!(start, t0);
        assert_eq!(end, t0 + usable);
        // It expires.
        assert!(
            l.valid_until(&cs(&[1, 2, 3]), 1, t0 + usable, usable)
                .is_none()
        );
        // Five voters need two acks besides the leader.
        assert!(
            l.valid_until(&cs(&[1, 2, 3, 4, 5]), 1, t0, usable)
                .is_none()
        );
        // A joint configuration needs both halves.
        let mut j = cs(&[1, 2, 3]);
        j.voters_outgoing = vec![1, 4, 5];
        assert!(l.valid_until(&j, 1, t0, usable).is_none());
    }

    #[test]
    fn a_transfer_holds_the_lease_back_until_its_target_accepts_a_later_entry() {
        let t0 = Instant::now();
        let usable = Duration::from_millis(800);
        let voters = cs(&[1, 2, 3]);
        let mut l = Lease::default();
        l.reset(3);
        l.on_send(2, 1, t0);
        l.on_ack(2, &[1]);
        assert!(l.valid_until(&voters, 1, t0, usable).is_some());
        assert!(!l.transfers_pending());
        assert_eq!(l.settle_transfers(|_| Some(0)), None);
        // Started with the log at 10; ended without moving the leadership:
        // held back until n2 holds an entry past 10 in this term.
        l.transfer_started(2, 10);
        let only2 = |m2: u64| move |n: NodeId| if n == 2 { Some(m2) } else { Some(99) };
        assert_eq!(l.settle_transfers(only2(10)), Some(10));
        assert!(l.transfers_pending());
        assert_eq!(l.settle_transfers(only2(11)), None);
        assert!(!l.transfers_pending());
        // It starts over: the support from before is gone, a frame sent
        // after brings it back.
        assert!(l.valid_until(&voters, 1, t0, usable).is_none());
        l.on_send(3, 2, t0 + Duration::from_millis(5));
        l.on_ack(3, &[2]);
        let (start, _) = l
            .valid_until(&voters, 1, t0 + Duration::from_millis(6), usable)
            .expect("lease");
        assert_eq!(start, t0 + Duration::from_millis(5));
        // Two transfers: each target must pass its own index.
        l.transfer_started(2, 20);
        l.transfer_started(3, 25);
        l.transfer_started(2, 18);
        let both = |a: u64, b: u64| {
            move |n: NodeId| match n {
                2 => Some(a),
                3 => Some(b),
                _ => None,
            }
        };
        assert_eq!(l.settle_transfers(both(20, 25)), Some(25));
        assert_eq!(l.settle_transfers(both(21, 25)), Some(25));
        assert_eq!(l.settle_transfers(both(21, 26)), None);
        // A target no longer in the group can't be elected.
        l.transfer_started(3, 40);
        assert_eq!(l.settle_transfers(|_| None), None);
        // A new term starts clean.
        l.transfer_started(2, 30);
        l.reset(4);
        assert!(!l.transfers_pending());
    }
}
