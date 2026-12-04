//! Background writers that yield the disk to the Raft log (SE1522, SE1530).
//!
//! A node's foreground writes are its Raft log's syncs: every commit waits
//! for one. A background writer on the same volume (a snapshot build, the
//! backup archive writing its segments to a location on the node's own
//! disk) that writes at the volume's full speed makes those syncs queue
//! behind its I/O: on a 120 MB/s cloud volume a snapshot build stalled the
//! writers for up to 914 ms. So a background writer writes in steps,
//! syncing each, and paces itself like a background transfer (LEDBAT's
//! idea): the log syncs' delay over their quiet baseline steers its rate.
//!
//! - [`LogSyncs`] is the signal: the log's sync writer reports each sync's
//!   start and end. [`log_syncs`] is the process's, which every node's log
//!   reports to as well, for writers that don't belong to a node (the
//!   backup archive).
//! - [`Pacer`] is the controller a background writer runs between its
//!   steps.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// A node's Raft log syncs as a background writer sees them: one running
/// now (since when), and how long the last ones took.
#[derive(Debug)]
pub struct LogSyncs {
    origin: Instant,
    /// Syncs running now.
    running: AtomicU64,
    /// When the oldest running sync began (micros after `origin`, plus 1);
    /// 0: none runs.
    since: AtomicU64,
    /// The last finished sync's duration in micros, and how many finished.
    last_us: AtomicU64,
    done: AtomicU64,
    /// The slowest sync finished since a writer last looked ([`LogSyncs::worst`]).
    worst_us: AtomicU64,
}

impl Default for LogSyncs {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
            running: AtomicU64::new(0),
            since: AtomicU64::new(0),
            last_us: AtomicU64::new(0),
            done: AtomicU64::new(0),
            worst_us: AtomicU64::new(0),
        }
    }
}

impl LogSyncs {
    fn now_us(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_micros()).unwrap_or(u64::MAX - 1)
    }

    /// A sync of the log begins.
    pub fn begin(&self) {
        if self.running.fetch_add(1, Ordering::AcqRel) == 0 {
            self.since.store(self.now_us() + 1, Ordering::Release);
        }
    }

    /// A sync of the log that began `took` ago ended.
    pub fn end(&self, took: Duration) {
        let us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.last_us.store(us, Ordering::Release);
        self.worst_us.fetch_max(us, Ordering::AcqRel);
        self.done.fetch_add(1, Ordering::AcqRel);
        if self.running.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.since.store(0, Ordering::Release);
        }
    }

    /// How long the oldest sync running now has run (`None`: none runs).
    #[must_use]
    pub fn running_for(&self) -> Option<Duration> {
        match self.since.load(Ordering::Acquire) {
            0 => None,
            t => Some(Duration::from_micros(self.now_us().saturating_sub(t - 1))),
        }
    }

    /// The slowest sync finished since the last call (zero: none): a writer
    /// sees every slow sync between its steps, not only the last one.
    pub fn worst(&self) -> Duration {
        Duration::from_micros(self.worst_us.swap(0, Ordering::AcqRel))
    }

    /// Syncs finished so far, and the last one's duration.
    #[must_use]
    pub fn last(&self) -> (u64, Duration) {
        (
            self.done.load(Ordering::Acquire),
            Duration::from_micros(self.last_us.load(Ordering::Acquire)),
        )
    }
}

/// The process's log syncs: every Raft node's log reports to it as well as
/// to its own, for background writers that belong to no node (SE1530).
pub fn log_syncs() -> &'static Arc<LogSyncs> {
    static S: OnceLock<Arc<LogSyncs>> = OnceLock::new();
    S.get_or_init(Arc::default)
}

/// Bytes a paced writer writes between its syncs: its I/O in flight ahead
/// of a log sync is at most this (about 9 ms on a 120 MB/s volume).
pub const STEP: u64 = 1 << 20;

/// The queuing delay a writer lets the Raft log's syncs take on, over their
/// quiet baseline: past it the writer slows down, under it it speeds up.
pub const TARGET_DELAY: Duration = Duration::from_millis(5);

/// A step's own sync slower than this means the disk is saturated whatever
/// the log saw: the writer halves its rate.
pub const SLOW_STEP: Duration = Duration::from_millis(50);

/// A writer with no delay to go by speeds up by the cap over this many
/// steps: from an eighth of 160 MB/s to all of it in about 224 MiB written,
/// so it takes the disk back gradually after a slowdown while a halving
/// acts at once.
pub const RAMP_STEPS: u64 = 256;

/// The slowest a paced writer writes, so it always ends.
pub const MIN_RATE: u64 = 4 << 20;

/// The longest a step waits for the log sync running when it is ready to
/// sync: under steady writes the log syncs back to back, so the step lets
/// one of them finish (a clear disk for it), not all.
const YIELD_MAX: Duration = Duration::from_millis(20);

/// How long one half of the baseline's window lasts: the baseline is the
/// fastest log sync seen in the last one to two of these.
const BASE_WINDOW: Duration = Duration::from_secs(5);

/// A paced writer's controller. The writer calls [`Pacer::wait`] before
/// each write, and around each step's sync (every [`STEP`] bytes)
/// [`Pacer::yield_to_log`] then [`Pacer::stepped`]:
///
/// - a step lets a log sync running when it is ready end first (up to 20
///   ms), so its I/O doesn't queue ahead of it;
/// - with a rate cap the delay of the slowest log sync since the last step
///   over their baseline (the fastest in the last 5-10 s) steers the rate:
///   over [`TARGET_DELAY`] it slows by a quarter (by half past twice the
///   target, or when the step's own sync took [`SLOW_STEP`]); under it, or
///   with no log sync to go by, it speeds up by the cap over [`RAMP_STEPS`]
///   steps. Never under [`MIN_RATE`]. It starts at an eighth of the cap.
#[derive(Debug)]
pub struct Pacer {
    syncs: Arc<LogSyncs>,
    /// The rate cap (bytes a second; 0: unpaced, and not adapted).
    cap: u64,
    rate: u64,
    /// The current rate window: when it began and what was written in it.
    start: Instant,
    sent: u64,
    window_rate: u64,
    seen: u64,
    /// The fastest log sync of this window and of the one before.
    base: [Duration; 2],
    window: Instant,
    /// Time spent waiting for log syncs.
    pub yielded: Duration,
    /// Times the rate went down.
    pub slowed: u64,
    /// The slowest step sync.
    pub slowest_step: Duration,
    /// The highest delay of a log sync over the baseline seen.
    pub worst_delay: Duration,
}

impl Pacer {
    /// A writer on a node whose log syncs are `syncs`, at most `cap` bytes
    /// a second (0: no cap, no pacing; it still yields to running syncs).
    #[must_use]
    pub fn new(syncs: Arc<LogSyncs>, cap: u64) -> Self {
        let seen = syncs.last().0;
        Self {
            syncs,
            cap,
            rate: if cap == 0 {
                0
            } else {
                (cap / 8).max(MIN_RATE.min(cap))
            },
            start: Instant::now(),
            sent: 0,
            window_rate: 0,
            seen,
            base: [Duration::MAX; 2],
            window: Instant::now(),
            yielded: Duration::ZERO,
            slowed: 0,
            slowest_step: Duration::ZERO,
            worst_delay: Duration::ZERO,
        }
    }

    /// The rate it writes at now (0: unpaced).
    #[must_use]
    pub fn rate(&self) -> u64 {
        self.rate
    }

    /// Waits until `n` more bytes may be written at the current rate; a
    /// change of rate starts a new window (idle time isn't saved up).
    pub fn wait(&mut self, n: usize) {
        if self.rate != self.window_rate || self.start.elapsed() > Duration::from_secs(10) {
            self.start = Instant::now();
            self.sent = 0;
            self.window_rate = self.rate;
        }
        self.sent += n as u64;
        if self.rate == 0 {
            return;
        }
        #[allow(clippy::cast_precision_loss)]
        let due = Duration::from_secs_f64(self.sent as f64 / self.rate as f64);
        let elapsed = self.start.elapsed();
        if due > elapsed {
            std::thread::sleep(due.saturating_sub(elapsed));
        }
    }

    /// Before a step's sync: lets a log sync running now end first (at most
    /// 20 ms).
    pub fn yield_to_log(&mut self) {
        let began = Instant::now();
        let done_before = self.syncs.last().0;
        while self.syncs.running_for().is_some()
            && self.syncs.last().0 == done_before
            && began.elapsed() < YIELD_MAX
        {
            std::thread::sleep(Duration::from_micros(250));
        }
        self.yielded += began.elapsed();
    }

    /// After a step's sync, which took `own`: the rate follows the log
    /// syncs' delay since the last step.
    pub fn stepped(&mut self, own: Duration) {
        self.slowest_step = self.slowest_step.max(own);
        if self.cap == 0 {
            return;
        }
        if self.window.elapsed() >= BASE_WINDOW {
            self.base = [Duration::MAX, self.base[0]];
            self.window = Instant::now();
        }
        let (done, last) = self.syncs.last();
        let worst = self.syncs.worst().max(last);
        let fresh = done != self.seen;
        self.seen = done;
        let delay = if fresh {
            self.base[0] = self.base[0].min(last);
            let d = worst.saturating_sub(self.base[0].min(self.base[1]));
            self.worst_delay = self.worst_delay.max(d);
            Some(d)
        } else {
            None
        };
        let floor = MIN_RATE.min(self.cap);
        let slower = if own >= SLOW_STEP {
            Some(2)
        } else {
            match delay {
                Some(d) if d > 2 * TARGET_DELAY => Some(2),
                Some(d) if d > TARGET_DELAY => Some(4),
                _ => None,
            }
        };
        self.rate = match slower {
            Some(2) => (self.rate / 2).max(floor),
            Some(_) => (self.rate - self.rate / 4).max(floor),
            None => (self.rate + (self.cap / RAMP_STEPS).max(1)).min(self.cap),
        };
        self.slowed += u64::from(slower.is_some());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The controller of SE1522's builds: faster with quiet syncs, a
    /// quarter slower past the target delay, half past twice it or a slow
    /// step of its own; a slow sync between steps is still seen; a step
    /// waits up to 20 ms for a running sync.
    #[test]
    fn a_pacer_follows_the_logs_sync_delay() {
        let syncs = Arc::new(LogSyncs::default());
        let mut p = Pacer::new(Arc::clone(&syncs), 1 << 30);
        assert_eq!(p.rate(), (1 << 30) / 8);
        let step = |p: &mut Pacer, log_sync: Duration, own: Duration| {
            syncs.begin();
            syncs.end(log_sync);
            p.stepped(own);
            p.rate()
        };
        let ms = Duration::from_millis;
        let r0 = step(&mut p, ms(1), ms(1));
        let r1 = step(&mut p, ms(1), ms(1));
        assert_eq!(r1, r0 + (1 << 30) / RAMP_STEPS);
        let r2 = step(&mut p, ms(8), ms(1));
        assert_eq!(r2, r1 - r1 / 4);
        let r3 = step(&mut p, ms(30), ms(1));
        assert_eq!(r3, r2 / 2);
        syncs.begin();
        syncs.end(ms(30));
        let r4 = step(&mut p, ms(1), ms(1));
        assert_eq!(r4, r3 / 2);
        let r5 = step(&mut p, ms(1), ms(60));
        assert_eq!(r5, r4 / 2);
        assert_eq!(p.slowed, 4);
        // Never under the floor.
        for _ in 0..64 {
            step(&mut p, ms(40), ms(1));
        }
        assert_eq!(p.rate(), MIN_RATE);
        syncs.begin();
        let before = p.yielded;
        p.yield_to_log();
        let waited = p.yielded.saturating_sub(before);
        assert!(waited >= ms(19) && waited < ms(200), "{waited:?}");
        syncs.end(ms(1));
        // The process's own signal is one value.
        assert!(Arc::ptr_eq(log_syncs(), log_syncs()));
    }
}
