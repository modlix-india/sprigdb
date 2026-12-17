//! How much longer a replica that isn't leading waits for its leader while
//! this node's log syncs are slow (SE2321).
//!
//! An election costs syncs: a candidate's vote requests go out once its
//! own term and vote are durable, and each vote once its voter's is. With
//! syncs near or past the election timeout, a replica that heard of a new
//! term (and of no leader in it) timed out before the election could end,
//! its pre-vote passed (no one knew a leader) and it stood too: elections
//! went on for many terms, and nothing committed meanwhile. So the ticks
//! of a replica that isn't leading count for less while syncs are slow:
//! its election timeout is stretched by [`SYNCS_PER_ELECTION`] times the
//! recent sync time, at most [`MAX_STRETCH`] times. Only ever longer: a
//! leader's lease assumes its followers wait at least the election timeout
//! (SE1580), and they wait more.
//!
//! The sync time is the [`RANK`]-th longest of the syncs in the last
//! [`WINDOW`], so one slow sync doesn't stretch anything, and the stretch
//! ends once the slow syncs are older than the window. Below
//! [`FLOOR_PER_MILLE`] of the election timeout it doesn't count: on a
//! healthy disk the factor is exactly 1.
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Syncs an election waits for, about: the candidate's, then its voters'
/// (in parallel), with a third for the queue each waits in.
pub(crate) const SYNCS_PER_ELECTION: u32 = 3;
/// The longest election timeout, in election timeouts.
pub(crate) const MAX_STRETCH: u64 = 10;
/// How far back syncs count.
pub(crate) const WINDOW: Duration = Duration::from_secs(5);
/// Which of the window's syncs, longest first, counts (1 = the longest).
pub(crate) const RANK: usize = 3;
/// A sync time below this share of the election timeout (per mille)
/// doesn't count.
pub(crate) const FLOOR_PER_MILLE: u64 = 100;
/// Syncs kept (the newest).
const KEPT: usize = 256;

/// The node's recent sync times.
#[derive(Debug, Default)]
pub(crate) struct SyncTimes {
    syncs: VecDeque<(Instant, Duration)>,
}

impl SyncTimes {
    /// A sync that took `took` ended at `at`.
    pub(crate) fn note(&mut self, at: Instant, took: Duration) {
        if self.syncs.len() == KEPT {
            self.syncs.pop_front();
        }
        self.syncs.push_back((at, took));
    }

    /// The [`RANK`]-th longest sync of the [`WINDOW`] before `now`; zero
    /// with fewer syncs than that in it.
    pub(crate) fn recent(&mut self, now: Instant) -> Duration {
        while self
            .syncs
            .front()
            .is_some_and(|(at, _)| now.saturating_duration_since(*at) > WINDOW)
        {
            self.syncs.pop_front();
        }
        if self.syncs.len() < RANK {
            return Duration::ZERO;
        }
        let mut took: Vec<Duration> = self.syncs.iter().map(|(_, d)| *d).collect();
        took.sort_unstable_by(|a, b| b.cmp(a));
        took[RANK - 1]
    }
}

/// The stretch, per mille (1000 = none), for an election timeout of
/// `timeout` and a recent sync time of `sync`.
pub(crate) fn per_mille(timeout: Duration, sync: Duration) -> u64 {
    let t = timeout.as_micros().max(1);
    let s = sync.as_micros();
    if s * 1000 < t * u128::from(FLOOR_PER_MILLE) {
        return 1000;
    }
    let stretched = 1000 * (t + u128::from(SYNCS_PER_ELECTION) * s) / t;
    u64::try_from(stretched)
        .unwrap_or(u64::MAX)
        .min(MAX_STRETCH * 1000)
}

/// Of `ticks` real ticks, the ones a replica that isn't leading counts at
/// a stretch of `per_mille`; `carry` keeps what is left of a tick (in
/// thousandths of a stretched tick) for the next turn. Never more than
/// `ticks`, and exactly `ticks` with no stretch and nothing carried.
pub(crate) fn counted(ticks: u32, per_mille: u64, carry: &mut u64) -> u32 {
    let per_mille = per_mille.max(1000);
    let have = *carry + u64::from(ticks) * 1000;
    let n = have / per_mille;
    *carry = have % per_mille;
    u32::try_from(n).unwrap_or(ticks).min(ticks)
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Duration = Duration::from_secs(1);

    #[test]
    fn a_healthy_disk_stretches_nothing() {
        assert_eq!(per_mille(T, Duration::ZERO), 1000);
        assert_eq!(per_mille(T, Duration::from_millis(5)), 1000);
        assert_eq!(per_mille(T, Duration::from_millis(99)), 1000);
        let mut carry = 0;
        for t in 0..20 {
            assert_eq!(counted(t, 1000, &mut carry), t);
            assert_eq!(carry, 0);
        }
    }

    #[test]
    fn slow_syncs_stretch_up_to_the_cap() {
        assert_eq!(per_mille(T, Duration::from_millis(100)), 1300);
        assert_eq!(per_mille(T, Duration::from_millis(1000)), 4000);
        assert_eq!(per_mille(T, Duration::from_secs(60)), MAX_STRETCH * 1000);
        // 40 real ticks at 4x: 10 counted, never more than the real ones.
        let (mut carry, mut n) = (0, 0);
        for _ in 0..40 {
            let c = counted(1, 4000, &mut carry);
            assert!(c <= 1);
            n += c;
        }
        assert_eq!(n, 10);
        assert_eq!(counted(3, 4000, &mut carry), 0);
        assert_eq!(counted(1, 4000, &mut carry), 1);
    }

    #[test]
    fn one_slow_sync_counts_for_nothing_and_slow_ones_age_out() {
        let t0 = Instant::now();
        let mut s = SyncTimes::default();
        for i in 0..50 {
            s.note(t0 + Duration::from_millis(i * 10), Duration::from_millis(2));
        }
        s.note(t0 + Duration::from_millis(500), Duration::from_millis(900));
        let at = t0 + Duration::from_millis(600);
        assert_eq!(s.recent(at), Duration::from_millis(2));
        assert_eq!(per_mille(T, s.recent(at)), 1000);
        s.note(t0 + Duration::from_millis(700), Duration::from_millis(800));
        s.note(t0 + Duration::from_millis(900), Duration::from_millis(700));
        let at = t0 + Duration::from_millis(1000);
        assert_eq!(s.recent(at), Duration::from_millis(700));
        assert_eq!(per_mille(T, s.recent(at)), 3100);
        // The slow ones age out of the window: back to none.
        let later = t0 + Duration::from_millis(900) + WINDOW + Duration::from_millis(1);
        s.note(later, Duration::from_millis(2));
        assert_eq!(per_mille(T, s.recent(later)), 1000);
    }
}
