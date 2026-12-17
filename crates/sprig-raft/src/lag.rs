//! How far a replica that doesn't lead trails its leader, in time, measured
//! on the replica alone (the RPO measure of a standby learner, SE2103).
//!
//! Every Raft message of a group from the leader the replica knows carries
//! the leader's applied index (and an append its commit index). The leader
//! acknowledges a write only after applying it, so every write it
//! acknowledged before building the message sits at or below that index.
//! Each frame also acknowledges the frames of this node's the leader had
//! processed: so the leader built the message after the moment this node
//! sent the newest of those (its send time, by this node's clock). The
//! replica keeps marks `(target, that send time)`; once it has applied a
//! mark's target, it held every write acknowledged before that moment, and
//! its anchor rises to it. The lag is `now - anchor`: it keeps rising when
//! nothing more arrives (the leader's DC gone), with nothing from the
//! leader needed to read it.
//!
//! An idle unit: a leader quiesces a group only with every peer matched
//! to its last index, and tells them. While it stays quiesced it repeats
//! the notice to the group's learners every liveness interval, riding on
//! frames that go to them anyway. Each notice is a mark like a message's:
//! the leader sent it after processing this node's frame, and held nothing
//! past the index. A deposed leader no longer leads, so it stops repeating
//! (the time to learn of it is the deposed-leader error below), and the
//! lag of a learner cut off with it rises (SE2103, 17 Dec: frames of the
//! leader's node alone would have kept it near 0 while a new leader wrote).
//!
//! The anchor never claims more than was proven, however long frames were
//! delayed or queued on the way (a paused node, a slow link): the lag never
//! reads low but under a deposed leader. It reads high by about a round
//! trip plus the gap between this node's frames (responses, node pings)
//! plus apply time. (An anchor at the receive time would read low by the
//! whole time a frame waited: frames queued while a learner was paused all
//! look fresh when it resumes.)

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Marks kept waiting for their target to be applied; more merge.
const MAX_MARKS: usize = 64;

/// A replica's marks and anchor for one group.
#[derive(Debug, Default, Clone)]
pub(crate) struct LeadMarks {
    /// Waiting marks, in receive order, targets rising.
    pending: VecDeque<(u64, Instant)>,
    /// The latest proof time of a mark whose target is applied.
    anchor: Option<Instant>,
    /// The index and term of the leader's last quiesce notice, until the
    /// leader speaks for the group again: a repeat of the notice is a mark
    /// only, whether or not the replica woke the group on its own since.
    quiesced_at: Option<(u64, u64)>,
}

impl LeadMarks {
    /// A leader message built after it processed this node's frame sent
    /// `at` says every write it acknowledged before then sits at or below
    /// `target`.
    pub(crate) fn note(&mut self, target: u64, at: Instant, applied: u64) {
        if target <= applied {
            self.raise(at);
            return;
        }
        match self.pending.back_mut() {
            // The same target, heard again later: a fresher proof.
            Some(last) if last.0 == target => last.1 = last.1.max(at),
            // A lower target than a mark still waiting: nothing new (a
            // message overtaken in flight).
            Some(last) if last.0 > target => {}
            _ => self.pending.push_back((target, at)),
        }
        if self.pending.len() > MAX_MARKS {
            self.merge_closest();
        }
    }

    /// Whether a quiesce notice of `index` in `term` repeats the last one
    /// (the leader stayed quiesced since).
    pub(crate) fn repeats(&self, index: u64, term: u64) -> bool {
        self.quiesced_at == Some((index, term))
    }

    /// The leader of `term`, quiesced at `index`, said so after processing
    /// this node's frame sent `at` (`None`: none known).
    pub(crate) fn quiesced(&mut self, index: u64, term: u64, at: Option<Instant>, applied: u64) {
        if let Some(at) = at {
            self.note(index, at, applied);
        }
        self.quiesced_at = Some((index, term));
    }

    /// The group's leader spoke for it again: the next quiesce notice is a
    /// new one.
    pub(crate) fn spoke(&mut self) {
        self.quiesced_at = None;
    }

    /// The anchor with `applied` applied.
    pub(crate) fn anchor(&mut self, applied: u64) -> Option<Instant> {
        while let Some(&(target, at)) = self.pending.front() {
            if target > applied {
                break;
            }
            self.pending.pop_front();
            self.raise(at);
        }
        self.anchor
    }

    /// How far behind as of `now` (`None`: never caught up yet).
    pub(crate) fn lag(&mut self, applied: u64, now: Instant) -> Option<Duration> {
        self.anchor(applied)
            .map(|a| now.saturating_duration_since(a))
    }

    fn raise(&mut self, at: Instant) {
        if self.anchor.is_none_or(|a| at > a) {
            self.anchor = Some(at);
        }
    }

    /// Merges the two neighbouring marks closest in time into one with the
    /// earlier time and the larger target: the lag can only read higher.
    fn merge_closest(&mut self) {
        let Some(i) = (1..self.pending.len()).min_by_key(|&i| {
            self.pending[i]
                .1
                .saturating_duration_since(self.pending[i - 1].1)
        }) else {
            return;
        };
        let (target, _) = self.pending[i];
        self.pending[i - 1].0 = target;
        self.pending.remove(i);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn nothing_caught_up_means_no_lag_yet() {
        let t0 = Instant::now();
        let mut m = LeadMarks::default();
        assert_eq!(m.lag(0, t0), None);
        m.note(10, t0, 0);
        assert_eq!(m.lag(9, t0 + ms(50)), None);
        assert_eq!(m.lag(10, t0 + ms(50)), Some(ms(50)));
    }

    #[test]
    fn the_anchor_is_the_receive_time_of_the_newest_applied_mark() {
        let t0 = Instant::now();
        let mut m = LeadMarks::default();
        m.note(5, t0, 0);
        m.note(8, t0 + ms(100), 0);
        m.note(12, t0 + ms(200), 0);
        assert_eq!(m.lag(8, t0 + ms(300)), Some(ms(200)));
        // Nothing more arrives: the lag keeps rising.
        assert_eq!(m.lag(12, t0 + ms(1_300)), Some(ms(1_100)));
        // A heartbeat with nothing new raises it at once.
        m.note(12, t0 + ms(1_400), 12);
        assert_eq!(m.lag(12, t0 + ms(1_450)), Some(ms(50)));
    }

    #[test]
    fn a_repeated_target_keeps_the_later_time() {
        let t0 = Instant::now();
        let mut m = LeadMarks::default();
        m.note(7, t0, 0);
        m.note(7, t0 + ms(40), 0);
        assert_eq!(m.pending.len(), 1);
        assert_eq!(m.lag(7, t0 + ms(100)), Some(ms(60)));
    }

    #[test]
    fn an_overtaken_lower_target_adds_nothing() {
        let t0 = Instant::now();
        let mut m = LeadMarks::default();
        m.note(9, t0, 0);
        m.note(6, t0 + ms(10), 0);
        assert_eq!(m.pending.len(), 1);
        assert_eq!(m.lag(6, t0 + ms(20)), None);
    }

    #[test]
    fn too_many_marks_merge_towards_a_higher_lag() {
        let t0 = Instant::now();
        let mut m = LeadMarks::default();
        for i in 1..=200u64 {
            m.note(i, t0 + ms(i), 0);
        }
        assert!(m.pending.len() <= MAX_MARKS);
        // Targets stay rising and times stay in order.
        let v: Vec<_> = m.pending.iter().copied().collect();
        assert!(v.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 <= w[1].1));
        // Applied through 150: the anchor is no later than 150's own mark.
        let a = m.anchor(150).unwrap();
        assert!(a <= t0 + ms(150));
        // Everything applied: the anchor is never later than the newest
        // mark's own time (the merge may have taken the newest pair's
        // earlier time: the lag reads high, never low).
        let a = m.anchor(200).unwrap();
        assert!(a <= t0 + ms(200) && a >= t0 + ms(150), "{a:?}");
    }

    #[test]
    fn quiesce_notices_are_marks_and_their_repeats_keep_the_lag_small() {
        let t0 = Instant::now();
        let mut m = LeadMarks::default();
        m.quiesced(20, 6, Some(t0), 20);
        assert!(m.repeats(20, 6) && !m.repeats(20, 7) && !m.repeats(21, 6));
        // The leader repeats the notice while it stays quiesced.
        m.quiesced(20, 6, Some(t0 + ms(900)), 20);
        assert_eq!(m.lag(20, t0 + ms(1_000)), Some(ms(100)));
        // Not held through the index: a notice proves nothing yet.
        let mut n = LeadMarks::default();
        n.note(3, t0, 3);
        n.quiesced(20, 6, Some(t0 + ms(10)), 3);
        assert_eq!(n.lag(3, t0 + ms(1_000)), Some(ms(1_000)));
        // The leader speaks again: the next notice is a new one.
        m.spoke();
        assert!(!m.repeats(20, 6));
    }

    #[test]
    fn a_learner_left_with_a_deposed_quiesced_leader_reads_its_lag_rising() {
        // 17 Dec (the lead's case): the leader quiesced, then was deposed
        // while the learner heard only its node. A deposed leader stops
        // repeating the notice; whatever its node still sends proves
        // nothing, so the lag rises from the last notice.
        let t0 = Instant::now();
        let mut m = LeadMarks::default();
        m.quiesced(20, 6, Some(t0), 20);
        m.quiesced(20, 6, Some(t0 + ms(300)), 20);
        assert_eq!(m.lag(20, t0 + ms(5_000)), Some(ms(4_700)));
    }
}
