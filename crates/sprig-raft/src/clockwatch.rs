//! Noticing that this node's monotonic clock stood still (SE1821, SE1822).
//!
//! Leader leases ([`crate::lease`]) run on the monotonic clock. A VM its
//! host stops and resumes (QEMU `stop`/`cont`, a paused or migrating guest)
//! gets its kvmclock put back, so no POSIX clock of the guest counts the
//! stop: a leader that thaws believes a lease that ran out in true time
//! (parallel 5's SE1843). Two kinds of evidence say the clock lost time:
//!
//! - **Peers** ([`PeerClocks`]): every frame carries its sender's monotonic
//!   time. Per peer, the receiver keeps the smallest recent difference
//!   between its own reading at arrival and the sender's stamp (the
//!   clocks' offset plus the fastest delivery). A frame whose difference
//!   falls below that by more than a bound arrived "earlier" on this clock
//!   than any delivery can explain: this clock lost the time. Slow
//!   deliveries only raise the difference, so they never look like a stop.
//! - **Second clocks** ([`StopWatch`]): time sources that may keep counting
//!   while the monotonic clock stands still
//!   ([`sprig_common::time::Clock::stop_sources`]: the x86 TSC counts a
//!   plain stop and resume of a KVM guest; `CLOCK_BOOTTIME` counts a host's
//!   own suspend), and the wall clock stepped forward (a resync after the
//!   resume). Compared with the monotonic clock at every driver turn and,
//!   for the cheap sources, before every lease read.
//!
//! Either drops every lease of the node at once ([`crate::Node`]'s fence).
//! Neither can see a stop before evidence arrives: a thawed node that hears
//! from no peer and has no counting second clock (arm64, a live migration)
//! may answer lease reads for up to the rest of its lease after the thaw.
//! `replication.lease_reads` off closes that too.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use sprig_common::time::StopSources;

use crate::NodeId;

/// Why a lease was dropped before its end: what showed that this node's
/// clock stood still, or a newer term (SE1823). Labels of
/// `sprig_node_lease_drops_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cause {
    /// A peer's frame arrived earlier than any delivery explains.
    PeerOffset,
    /// A message of a newer term for a group this node led.
    HigherTerm,
    /// The cycle counter ([`StopSources::counter`]) ran ahead.
    Tsc,
    /// `CLOCK_BOOTTIME` ([`StopSources::boot`]) ran ahead.
    Boottime,
    /// The wall clock stepped forward.
    Realtime,
}

impl Cause {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Cause::PeerOffset => "peer_offset",
            Cause::HigherTerm => "higher_term",
            Cause::Tsc => "tsc",
            Cause::Boottime => "boottime",
            Cause::Realtime => "realtime",
        }
    }

    pub(crate) fn index(self) -> usize {
        match self {
            Cause::PeerOffset => 0,
            Cause::HigherTerm => 1,
            Cause::Tsc => 2,
            Cause::Boottime => 3,
            Cause::Realtime => 4,
        }
    }
}

/// The tolerance for a comparison over `span` of local time: `bound` plus
/// the drift two clocks `drift_ppm` apart build up over it (any unit).
fn tolerance(bound: u64, span: u64, drift_ppm: u64) -> u64 {
    bound.saturating_add(span.saturating_mul(drift_ppm) / 1_000_000)
}

/// How long one bucket of a peer's differences spans: the reference is the
/// smallest difference of the current and the previous bucket.
const BUCKET_US: u64 = 5_000_000;
/// How long a peer is heard before its frames can show a stop.
const SETTLE_US: u64 = 1_000_000;

/// One peer's recent differences (local arrival minus its stamp), with
/// when each was seen (local microseconds).
#[derive(Debug, Clone, Copy)]
struct PeerClock {
    epoch: u64,
    /// When this incarnation of the peer was first heard (local us).
    first: u64,
    /// The current bucket: when it started and its smallest difference.
    start: u64,
    cur: i64,
    /// The previous bucket's smallest difference.
    prev: Option<i64>,
    /// The latest difference within half the bound of the smallest of
    /// both buckets (a fast delivery), and when it arrived.
    low: (i64, u64),
}

/// The per-peer side of the evidence (SE1822). A difference is the clocks'
/// offset plus that frame's delivery time, so the smallest difference of
/// the last 5 to 10 s is the offset plus the fastest delivery, and slower
/// deliveries only raise a difference. The reference is the latest fast
/// delivery (within half the bound of that smallest one): a frame whose
/// difference falls below it by more than the bound plus the drift the two
/// clocks may have built up since it arrived came "earlier" on this clock
/// than any delivery can, so this clock lost the time. A link that turns
/// slow sends no fast deliveries meanwhile, so the reference only ages
/// (and the drift allowed grows); a link slow for under 5 s that turns fast
/// again shows nothing. A peer that restarts starts a new incarnation (its
/// stamps restart from 0) and its reference starts over; a peer that was
/// itself frozen stamps behind from then on, which only raises its
/// differences (its smallest catches up within 10 s). Neither can show a
/// stop here. A peer's frames show a stop only once it was heard for a
/// second (after it is first heard or restarts): the first frames may have
/// waited in a queue.
#[derive(Debug, Default)]
pub(crate) struct PeerClocks {
    peers: Mutex<HashMap<NodeId, PeerClock>>,
}

impl PeerClocks {
    /// A frame of `from` (incarnation `epoch`) stamped `peer_us` arrived at
    /// `local_us` (both microseconds on their own node's clock). Returns how
    /// much time this clock lost, when the frame shows more than `bound_us`
    /// plus `drift_ppm` of the reference's age.
    pub(crate) fn observe(
        &self,
        from: NodeId,
        epoch: u64,
        peer_us: u64,
        local_us: u64,
        bound_us: u64,
        drift_ppm: u64,
    ) -> Option<u64> {
        let diff = i64::try_from(local_us)
            .unwrap_or(i64::MAX)
            .saturating_sub(i64::try_from(peer_us).unwrap_or(i64::MAX));
        let mut peers = self
            .peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let fresh = PeerClock {
            epoch,
            first: local_us,
            start: local_us,
            cur: diff,
            prev: None,
            low: (diff, local_us),
        };
        let p = match peers.get_mut(&from) {
            Some(p) if p.epoch == epoch => p,
            _ => {
                peers.insert(from, fresh);
                return None;
            }
        };
        // Only a settled reference shows a stop: one frames over a whole
        // second confirmed. The first frames after a (re)start may have
        // waited (queued behind a pause, a cut that just healed), and each
        // later one would look early against them.
        if local_us.saturating_sub(p.first) >= SETTLE_US {
            let tol = tolerance(bound_us, local_us.saturating_sub(p.low.1), drift_ppm);
            let lost = p.low.0.saturating_sub(diff);
            if lost > i64::try_from(tol).unwrap_or(i64::MAX) {
                // The clock's new offset is the reference from now on.
                *p = PeerClock {
                    first: local_us.saturating_sub(SETTLE_US),
                    ..fresh
                };
                return Some(u64::try_from(lost).unwrap_or(0));
            }
        }
        if local_us.saturating_sub(p.start) >= BUCKET_US {
            p.prev = Some(p.cur);
            p.start = local_us;
            p.cur = diff;
        } else if diff < p.cur {
            p.cur = diff;
        }
        let smallest = p.prev.map_or(p.cur, |v| v.min(p.cur));
        let band = i64::try_from(bound_us / 2).unwrap_or(i64::MAX);
        if diff <= smallest.saturating_add(band) {
            p.low = (diff, local_us);
        }
        None
    }

    /// This node's clock lost `lost_us` (a stop found): every peer's frames
    /// arrive that much "earlier" from now on, so their references move by
    /// as much, except `from`'s (the peer whose frame showed it, already
    /// moved). A peer cut off meanwhile then doesn't show the same stop
    /// again when it is heard next.
    pub(crate) fn shift(&self, lost_us: u64, from: Option<NodeId>) {
        let lost = i64::try_from(lost_us).unwrap_or(i64::MAX);
        let mut peers = self
            .peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (id, p) in peers.iter_mut() {
            if Some(*id) == from {
                continue;
            }
            p.cur = p.cur.saturating_sub(lost);
            p.prev = p.prev.map(|v| v.saturating_sub(lost));
            p.low.0 = p.low.0.saturating_sub(lost);
        }
    }
}

/// The last readings the driver took, for readers to compare against.
#[derive(Debug, Clone, Copy, Default)]
struct Anchor {
    mono_ns: u64,
    boot_ns: Option<u64>,
    counter: Option<u64>,
    /// Counter ticks per nanosecond; 0: not calibrated (yet), or the
    /// counter was found unreliable.
    per_ns: f64,
    /// The rate a stop is looked for with: `per_ns` once calibrated;
    /// before that a first guess, the median of the turn-to-turn rates so
    /// far once there are [`PROBE_RATES`] of them (0: none yet). A stop
    /// while the counter calibrates still shows (SE2133): a node frozen
    /// then, its counter calibrated at the first turn after the thaw,
    /// otherwise took the stop for a calibrated span and answered from
    /// the lease it held before (`sim_raft` seed 347,337,319).
    probe_ns: f64,
}

/// The driver's own state for the counter's calibration.
#[derive(Debug, Default)]
struct Calibration {
    /// Where the current calibration span started (mono ns, counter).
    base: Option<(u64, u64)>,
    per_ns: f64,
    /// The counter went back, ran slow, changed its rate or showed stops
    /// too often: never used again (no fence for it).
    broken: bool,
    /// Stops the counter showed lately (mono ns), for its limit.
    shown: Vec<u64>,
    wall_ns: Option<i128>,
    /// Before the first rate: the last close pair (mono ns, counter) and
    /// the rates turn to turn since (counter ticks per ns, turns at least
    /// 5 ms apart), with the mono span they cover. The first rate is their
    /// median: a stop among them (a turn whose counter ran far ahead) can't
    /// skew it, as it would a rate over the whole span.
    last: Option<(u64, u64)>,
    rates: Vec<f64>,
    rates_span: u64,
}

/// The second-clock side of the evidence. The driver writes an anchor at
/// every turn ([`StopWatch::turn`]); readers compare their own readings
/// with it ([`StopWatch::check`]) without a lock (a sequence lock).
#[derive(Debug, Default)]
pub(crate) struct StopWatch {
    seq: AtomicU64,
    mono_ns: AtomicU64,
    /// `u64::MAX`: none.
    boot_ns: AtomicU64,
    /// `u64::MAX`: none (a real counter takes centuries to get there).
    counter: AtomicU64,
    per_ns: AtomicU64,
    probe_ns: AtomicU64,
    cal: Mutex<Calibration>,
}

/// The shortest calibration span used: with readings bracketed within
/// 50 us, the rate is then known within 400 ppm, inside the drift allowed
/// (it only gets better as the span grows).
const CALIBRATE_NS: u64 = 250_000_000;
/// A calibrated counter whose rate moves by more than this (parts per
/// million, or the drift allowed if larger) over a span of at least ten
/// seconds is not steady.
const RATE_STEADY_PPM: f64 = 5_000.0;
/// Turn-to-turn rates needed before a first guess at the counter's rate
/// looks for stops (their median: one stop among them can't skew it).
const PROBE_RATES: usize = 3;
/// Before calibration a stop must exceed this share of the span on top of
/// the usual tolerance (the first guess may be a few percent off; a stop
/// that ends a lease is seconds).
const PROBE_SLACK_DIV: u64 = 4;
/// A counter that shows more stops than this within [`SHOWN_WINDOW_NS`]
/// is taken as unsteady rather than trusted (a VM stopped that often is
/// still caught by its peers' frames).
const SHOWN_MAX: usize = 10;
const SHOWN_WINDOW_NS: u64 = 600_000_000_000;

impl StopWatch {
    fn load(&self) -> Option<Anchor> {
        for _ in 0..4 {
            let s0 = self.seq.load(Ordering::Acquire);
            if s0 == 0 {
                return None;
            }
            if s0 % 2 == 1 {
                std::hint::spin_loop();
                continue;
            }
            let mono_ns = self.mono_ns.load(Ordering::Acquire);
            let boot = self.boot_ns.load(Ordering::Acquire);
            let counter = self.counter.load(Ordering::Acquire);
            let per_ns = f64::from_bits(self.per_ns.load(Ordering::Acquire));
            let probe_ns = f64::from_bits(self.probe_ns.load(Ordering::Acquire));
            if self.seq.load(Ordering::Acquire) == s0 {
                return Some(Anchor {
                    mono_ns,
                    boot_ns: (boot != u64::MAX).then_some(boot),
                    counter: (counter != u64::MAX).then_some(counter),
                    per_ns,
                    probe_ns,
                });
            }
        }
        None
    }

    fn store(&self, a: &Anchor) {
        self.seq.fetch_add(1, Ordering::AcqRel);
        self.mono_ns.store(a.mono_ns, Ordering::Release);
        self.boot_ns
            .store(a.boot_ns.unwrap_or(u64::MAX), Ordering::Release);
        self.counter
            .store(a.counter.unwrap_or(u64::MAX), Ordering::Release);
        self.per_ns.store(a.per_ns.to_bits(), Ordering::Release);
        self.probe_ns.store(a.probe_ns.to_bits(), Ordering::Release);
        self.seq.fetch_add(1, Ordering::AcqRel);
    }

    /// Whether a calibrated, steady cycle counter watches this clock: a
    /// stop shows at once even with no peer's frame (SE1821). Without one
    /// a shorter lease may apply (`replication.lease_ms_uncounted`).
    pub(crate) fn counting(&self) -> bool {
        self.load()
            .is_some_and(|a| a.counter.is_some() && a.per_ns > 0.0)
    }

    /// Compares `src` (read at `mono_ns`) with `a`: the evidence of a stop,
    /// if any, with the time lost.
    fn compare(
        a: &Anchor,
        mono_ns: u64,
        src: &StopSources,
        bound_ns: u64,
        drift_ppm: u64,
    ) -> Option<(Cause, u64)> {
        let dm = mono_ns.saturating_sub(a.mono_ns);
        let tol = tolerance(bound_ns, dm, drift_ppm);
        if let (Some(b0), Some(b)) = (a.boot_ns, src.boot) {
            let db = u64::try_from(b.as_nanos())
                .unwrap_or(u64::MAX)
                .saturating_sub(b0);
            if db > dm.saturating_add(tol) {
                return Some((Cause::Boottime, db - dm));
            }
        }
        // Calibrated: the rate; before: the first guess, with slack.
        let (rate, slack) = if a.per_ns > 0.0 {
            (a.per_ns, 0)
        } else {
            (a.probe_ns, dm / PROBE_SLACK_DIV)
        };
        if let (Some(c0), Some(c)) = (a.counter, src.counter)
            && rate > 0.0
            && c >= c0
        {
            #[allow(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss
            )]
            let dc = ((c - c0) as f64 / rate) as u64;
            if dc > dm.saturating_add(tol).saturating_add(slack) {
                return Some((Cause::Tsc, dc - dm));
            }
        }
        None
    }

    /// A reader's check before it answers under a lease: its own readings
    /// against the driver's last anchor.
    pub(crate) fn check(
        &self,
        mono_ns: u64,
        src: &StopSources,
        bound_ns: u64,
        drift_ppm: u64,
    ) -> Option<(Cause, u64)> {
        if src.boot.is_none() && src.counter.is_none() {
            return None;
        }
        let a = self.load()?;
        Self::compare(&a, mono_ns, src, bound_ns, drift_ppm)
    }

    /// The driver's turn: compares the readings with the last anchor (the
    /// wall clock too), checks and calibrates the counter, and stores the
    /// new anchor. `src` was read before `mono_ns`, `after` after it: the
    /// comparison takes the earlier reading and the anchor the later one,
    /// so a thread held up between readings never shows a stop; the
    /// calibration takes only pairs read close together.
    #[allow(clippy::cast_precision_loss, clippy::too_many_lines)]
    pub(crate) fn turn(
        &self,
        mono_ns: u64,
        src: &StopSources,
        after: &StopSources,
        wall_ns: i128,
        bound_ns: u64,
        drift_ppm: u64,
    ) -> Option<(Cause, u64)> {
        let mut cal = self
            .cal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let prev = self.load();
        let dm = prev.map_or(0, |a| mono_ns.saturating_sub(a.mono_ns));
        // The counter first: one that went back or fell behind the
        // monotonic clock is unsteady (a stopped VM only ever makes it run
        // ahead): dropped, and what it shows is not taken.
        if let (Some(a), Some(c)) = (prev, after.counter)
            && let Some(c0) = a.counter
            && !cal.broken
        {
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let slow = a.per_ns > 0.0
                && c >= c0
                && ((c - c0) as f64 / a.per_ns) as u64 + tolerance(bound_ns, dm, drift_ppm) < dm;
            if c < c0 || slow {
                cal.broken = true;
                tracing::warn!(
                    "raft: the cycle counter is not steady here (it went back or ran slow); leases no longer check it for a stopped clock"
                );
            }
        }
        let mut found = prev.and_then(|a| {
            let a = if cal.broken {
                Anchor { counter: None, ..a }
            } else {
                a
            };
            Self::compare(&a, mono_ns, src, bound_ns, drift_ppm)
        });
        if let Some((Cause::Tsc, _)) = found {
            cal.shown
                .retain(|t| mono_ns.saturating_sub(*t) < SHOWN_WINDOW_NS);
            cal.shown.push(mono_ns);
            if cal.shown.len() > SHOWN_MAX {
                cal.broken = true;
                found = None;
                tracing::warn!(
                    "raft: the cycle counter showed a stopped clock too often; leases no longer check it (peers' frames still show a stop)"
                );
            }
        }
        if found.is_none()
            && let Some(w0) = cal.wall_ns
        {
            let dw = wall_ns - w0;
            let tol = i128::from(tolerance(bound_ns, dm, drift_ppm));
            if dw > i128::from(dm) + tol {
                found = Some((
                    Cause::Realtime,
                    u64::try_from(dw - i128::from(dm)).unwrap_or(0),
                ));
            }
        }
        cal.wall_ns = Some(wall_ns);
        let counter = if cal.broken { None } else { after.counter };
        // The pair's midpoint calibrates, when the two readings are close
        // (within 50 us; any pair before the first rate is known).
        let close = match (src.counter, after.counter) {
            (Some(c1), Some(c2)) if c2 >= c1 => {
                cal.per_ns <= 0.0 || ((c2 - c1) as f64) < 50_000.0 * cal.per_ns
            }
            _ => false,
        };
        let mid = match (src.counter, after.counter) {
            (Some(c1), Some(c2)) if c2 >= c1 => Some(c1 + (c2 - c1) / 2),
            _ => None,
        };
        if let (Some(_), Some(c)) = (counter, mid)
            && cal.per_ns <= 0.0
        {
            if close {
                if let Some((m0, c0)) = cal.last {
                    let dm_i = mono_ns.saturating_sub(m0);
                    if dm_i >= 5_000_000 && c > c0 && cal.rates.len() < 256 {
                        cal.rates.push((c - c0) as f64 / dm_i as f64);
                        cal.rates_span += dm_i;
                    }
                }
                cal.last = Some((mono_ns, c));
            }
            if cal.rates.len() >= 8 && cal.rates_span >= CALIBRATE_NS {
                let mut r = cal.rates.clone();
                r.sort_by(f64::total_cmp);
                cal.per_ns = r[r.len() / 2];
                cal.base = Some((mono_ns, c));
            }
        } else if let (Some(_), Some(c)) = (counter, mid) {
            if found.is_some() {
                // The span held the stop: calibrate afresh, keeping the
                // last rate meanwhile.
                cal.base = Some((mono_ns, c));
            }
            match cal.base {
                None if close => cal.base = Some((mono_ns, c)),
                Some((m0, c0)) if close => {
                    let span = mono_ns.saturating_sub(m0);
                    if span >= CALIBRATE_NS && c > c0 {
                        let r = (c - c0) as f64 / span as f64;
                        let moved = cal.per_ns > 0.0
                            && span >= 40 * CALIBRATE_NS
                            && ((r / cal.per_ns) - 1.0).abs() * 1e6
                                > RATE_STEADY_PPM.max(drift_ppm as f64);
                        if moved {
                            cal.broken = true;
                            tracing::warn!(
                                "raft: the cycle counter changed its rate; leases no longer check it for a stopped clock"
                            );
                        } else {
                            cal.per_ns = r;
                        }
                    }
                }
                _ => {}
            }
        }
        let counter = if cal.broken { None } else { counter };
        let probe_ns = if cal.per_ns > 0.0 {
            cal.per_ns
        } else if cal.rates.len() >= PROBE_RATES {
            let mut r = cal.rates.clone();
            r.sort_by(f64::total_cmp);
            r[r.len() / 2]
        } else {
            0.0
        };
        self.store(&Anchor {
            mono_ns,
            boot_ns: after
                .boot
                .map(|b| u64::try_from(b.as_nanos()).unwrap_or(u64::MAX)),
            counter,
            per_ns: if counter.is_some() { cal.per_ns } else { 0.0 },
            probe_ns: if counter.is_some() { probe_ns } else { 0.0 },
        });
        found
    }
}

/// `d` in nanoseconds, saturating.
pub(crate) fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000;
    const D: u64 = 40_000;

    #[test]
    fn a_frame_that_arrives_too_early_shows_a_stop() {
        let p = PeerClocks::default();
        let bound = 25 * MS;
        // Offset 1 s, deliveries 1 to 5 ms, 6 s of them: nothing.
        let mut local = 10_000 * MS;
        for i in 0..60u64 {
            let peer = local - 1_000 * MS - (1 + i % 5) * MS;
            assert_eq!(p.observe(2, 7, peer, local, bound, D), None, "{i}");
            local += 100 * MS;
        }
        // A slow delivery (a congested link) is no stop.
        assert_eq!(
            p.observe(2, 7, local - 1_000 * MS - 900 * MS, local, bound, D),
            None
        );
        // This clock stood still 2 s: the peer's stamps run 2 s ahead.
        local += 10 * MS;
        let lost = p.observe(2, 7, local - 1_000 * MS + 2_000 * MS, local, bound, D);
        assert!(lost.is_some_and(|l| l > 1_900 * MS), "{lost:?}");
        // After it, the new offset is the reference.
        local += 100 * MS;
        assert_eq!(
            p.observe(2, 7, local + 1_000 * MS - 2 * MS, local, bound, D),
            None
        );
        // A new incarnation of the peer starts over.
        assert_eq!(p.observe(2, 8, 5, local, bound, D), None);
    }

    /// SE1822: what a healthy node must never take for a stop of its own
    /// clock (production drift, 1,000 ppm): a peer that restarts, a peer
    /// that was itself frozen, a peer whose clock runs fast within the
    /// drift, and a slow link that turns fast again.
    #[test]
    fn peers_restarting_frozen_or_congested_show_no_stop() {
        let p = PeerClocks::default();
        let (bound, drift) = (25 * MS, 1_000);
        let mut local = 5_000 * MS;
        let mut peer = 70_000 * MS;
        let step = |local: &mut u64, peer: &mut u64, ms: u64| {
            *local += ms * MS;
            *peer += ms * MS;
        };
        // A peer first heard after its frames waited (a cut that healed
        // while this node was paused): the queue arrives at once, each frame
        // "earlier" than the one before it.
        for k in 0..5u64 {
            assert_eq!(
                p.observe(4, 1, 1_000 * MS + k * 100 * MS, local, bound, drift),
                None
            );
        }
        for _ in 0..20 {
            step(&mut local, &mut peer, 100);
            assert_eq!(p.observe(3, 1, peer - MS, local, bound, drift), None);
        }
        // The peer restarts: a new incarnation, its stamps from 0.
        step(&mut local, &mut peer, 2_000);
        assert_eq!(p.observe(3, 2, 300 * MS, local, bound, drift), None);
        let mut peer = 300 * MS;
        for _ in 0..20 {
            step(&mut local, &mut peer, 100);
            assert_eq!(p.observe(3, 2, peer - MS, local, bound, drift), None);
        }
        // The peer was frozen 3 s: its clock stood still, it stamps behind.
        local += 3_000 * MS;
        for _ in 0..20 {
            step(&mut local, &mut peer, 100);
            assert_eq!(p.observe(3, 2, peer - MS, local, bound, drift), None);
        }
        // Its clock runs 500 ppm fast for 60 s.
        for _ in 0..600 {
            local += 100 * MS;
            peer += 100 * MS + 50;
            assert_eq!(p.observe(3, 2, peer - MS, local, bound, drift), None);
        }
        // The link slows by 300 ms for 3 s, then turns fast again.
        for _ in 0..30 {
            step(&mut local, &mut peer, 100);
            assert_eq!(p.observe(3, 2, peer - 301 * MS, local, bound, drift), None);
        }
        for _ in 0..20 {
            step(&mut local, &mut peer, 100);
            assert_eq!(p.observe(3, 2, peer - MS, local, bound, drift), None);
        }
        // And this node's own stop of 200 ms shows at the next frame.
        peer += 200 * MS;
        step(&mut local, &mut peer, 100);
        let lost = p.observe(3, 2, peer - MS, local, bound, drift);
        assert!(lost.is_some_and(|l| l > 150 * MS), "{lost:?}");
    }

    /// What the lock-free lease check adds per read (SE1821): the second
    /// clocks read and compared with the driver's anchor, against one
    /// monotonic reading. By hand, on the VM:
    /// `cargo test -p sprig-raft --release --lib reader_check_cost -- --ignored --nocapture`.
    #[test]
    #[ignore = "timing, by hand"]
    fn reader_check_cost() {
        use sprig_common::time::{Clock, SystemClock};
        let c = SystemClock;
        let w = StopWatch::default();
        let base = std::time::Instant::now();
        let mono = || u64::try_from(base.elapsed().as_nanos()).unwrap_or(0);
        w.turn(
            mono(),
            &c.stop_sources(),
            &c.stop_sources(),
            0,
            25_000_000,
            1_000,
        );
        let n = 2_000_000u32;
        let t0 = std::time::Instant::now();
        for _ in 0..n {
            std::hint::black_box(c.now());
        }
        let now_ns = t0.elapsed().as_secs_f64() * 1e9 / f64::from(n);
        let t0 = std::time::Instant::now();
        for _ in 0..n {
            let src = c.stop_sources();
            std::hint::black_box(w.check(mono(), &src, 25_000_000, 1_000));
        }
        let check_ns = t0.elapsed().as_secs_f64() * 1e9 / f64::from(n);
        let src = c.stop_sources();
        eprintln!(
            "reader check: {check_ns:.1} ns per lease read (stop sources {src:?}); one Instant::now: {now_ns:.1} ns"
        );
    }

    /// A stop before the counter's first rate is known (a VM stopped in its
    /// first quarter second) doesn't skew the rate: the later stop shows.
    #[test]
    fn a_stop_before_calibration_does_not_skew_the_rate() {
        let w = StopWatch::default();
        let bound = 25_000_000;
        let src = |c: u64| StopSources {
            boot: None,
            counter: Some(c),
        };
        let (mut mono, mut c) = (0u64, 0u64);
        let mut step = |dm: u64, dc: u64| {
            mono += dm;
            c += dc;
            w.turn(mono, &src(c), &src(c), 0, bound, D)
        };
        step(50_000_000, 50_000_000);
        step(50_000_000, 50_000_000);
        // Stopped 2 s: the counter ran on.
        step(1_000_000, 2_001_000_000);
        for _ in 0..12 {
            assert_eq!(step(50_000_000, 50_000_000), None);
        }
        assert!(w.counting());
        let r = step(1_000_000, 1_001_000_000);
        assert!(
            matches!(r, Some((Cause::Tsc, l)) if l > 900_000_000),
            "{r:?}"
        );
    }

    /// SE2133: a stop while the counter still calibrates shows, to the
    /// driver's turn and to a reader, before the counter counts (`sim_raft`
    /// seed 347,337,319: a leader restarted, frozen 3.4 s before its counter
    /// was calibrated, calibrated it at the first turn after the thaw and
    /// answered from the lease it held before the freeze). Ordinary turns
    /// meanwhile, a little uneven, show nothing.
    #[test]
    fn a_stop_while_the_counter_calibrates_shows() {
        let w = StopWatch::default();
        let bound = 25_000_000;
        let src = |c: u64| StopSources {
            boot: None,
            counter: Some(c),
        };
        let (mut mono, mut c) = (0u64, 0u64);
        for i in 0..5u64 {
            mono += 50_000_000 + i * 3_000_000;
            c += 50_000_000 + i * 3_000_000 + (i % 2) * 200_000;
            assert_eq!(w.turn(mono, &src(c), &src(c), 0, bound, D), None, "{i}");
        }
        assert!(!w.counting(), "still calibrating");
        // Frozen 3.4 s: the monotonic clock moved 1 ms, the counter 3.4 s.
        let r = w.check(mono + 1_000_000, &src(c + 3_401_000_000), bound, D);
        assert!(
            matches!(r, Some((Cause::Tsc, l)) if l > 3_000_000_000),
            "reader: {r:?}"
        );
        let r = w.turn(
            mono + 1_000_000,
            &src(c + 3_401_000_000),
            &src(c + 3_401_000_000),
            0,
            bound,
            D,
        );
        assert!(
            matches!(r, Some((Cause::Tsc, l)) if l > 3_000_000_000),
            "driver: {r:?}"
        );
    }

    #[test]
    fn a_counter_that_runs_ahead_shows_a_stop() {
        let w = StopWatch::default();
        let bound = 25_000_000;
        let src = |c: u64| StopSources {
            boot: None,
            counter: Some(c),
        };
        // A 3 GHz counter, calibrated over 2 s of 100 ms turns.
        let mut mono = 1_000_000_000u64;
        for _ in 0..21 {
            assert_eq!(
                w.turn(mono, &src(mono * 3), &src(mono * 3), 0, bound, D),
                None
            );
            mono += 100_000_000;
        }
        // A reader 50 ms later: nothing.
        assert_eq!(
            w.check(mono - 50_000_000, &src((mono - 50_000_000) * 3), bound, D),
            None
        );
        // The VM stood 2 s: the counter counted it, the monotonic clock not.
        let c = (mono + 2_000_000_000) * 3;
        let r = w.check(mono, &src(c), bound, D);
        assert!(
            matches!(r, Some((Cause::Tsc, l)) if l > 1_900_000_000),
            "{r:?}"
        );
        let r = w.turn(mono, &src(c), &src(c), 0, bound, D);
        assert!(matches!(r, Some((Cause::Tsc, _))), "{r:?}");
        // Then steady again.
        mono += 100_000_000;
        assert_eq!(
            w.turn(
                mono,
                &src(c + 300_000_000),
                &src(c + 300_000_000),
                0,
                bound,
                D
            ),
            None
        );
        // A counter that goes back is never used again.
        mono += 100_000_000;
        assert_eq!(w.turn(mono, &src(5), &src(5), 0, bound, D), None);
        mono += 100_000_000;
        assert_eq!(
            w.turn(
                mono,
                &src(5 + 10_000_000_000),
                &src(5 + 10_000_000_000),
                0,
                bound,
                D
            ),
            None
        );
    }

    #[test]
    fn boot_time_and_wall_steps_show_a_stop() {
        let w = StopWatch::default();
        let bound = 25_000_000;
        let src = |b: u64| StopSources {
            boot: Some(Duration::from_nanos(b)),
            counter: None,
        };
        let mut mono = 0u64;
        for _ in 0..5 {
            assert_eq!(
                w.turn(
                    mono,
                    &src(mono + 7),
                    &src(mono + 7),
                    i128::from(mono),
                    bound,
                    D
                ),
                None
            );
            mono += 100_000_000;
        }
        let r = w.check(mono, &src(mono + 7 + 3_000_000_000), bound, D);
        assert!(matches!(r, Some((Cause::Boottime, _))), "{r:?}");
        // The wall clock stepped 1 s forward (a resync after a resume).
        let r = w.turn(
            mono,
            &src(mono + 7),
            &src(mono + 7),
            i128::from(mono) + 1_000_000_000,
            bound,
            D,
        );
        assert!(matches!(r, Some((Cause::Realtime, _))), "{r:?}");
        // Stepped back: no stop.
        mono += 100_000_000;
        assert_eq!(
            w.turn(mono, &src(mono + 7), &src(mono + 7), 0, bound, D),
            None
        );
    }
}
