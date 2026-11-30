//! Where a driver turn spends its time.
//!
//! The driver marks each step of a turn ([`TurnWatch::mark`]). A turn that
//! takes longer than [`SLOW_TURN`] is logged at its end with the time of
//! each step, and the node's housekeeping thread ([`TurnWatch::check`])
//! reports a turn still running past [`STUCK_TURN`] with the step it is in,
//! so a driver held up names what held it.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// A turn this long is logged at its end, step by step.
pub(crate) const SLOW_TURN: Duration = Duration::from_millis(250);
/// A turn still running this long is reported while it runs (again at
/// every doubling).
pub(crate) const STUCK_TURN: Duration = Duration::from_millis(500);

/// The steps of a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Step {
    Idle = 0,
    Inbox,
    Persisted,
    Restored,
    Frames,
    Liveness,
    Ticks,
    Collect,
    RestoreFile,
    Apply,
    HandOver,
    WriteOnLoop,
    Finish,
    Flush,
}

const STEPS: usize = Step::Flush as usize + 1;

impl Step {
    fn name(self) -> &'static str {
        match self {
            Step::Idle => "idle",
            Step::Inbox => "inbox",
            Step::Persisted => "persisted",
            Step::Restored => "restored",
            Step::Frames => "frames",
            Step::Liveness => "liveness",
            Step::Ticks => "ticks",
            Step::Collect => "collect",
            Step::RestoreFile => "restore_file",
            Step::Apply => "apply",
            Step::HandOver => "hand_over",
            Step::WriteOnLoop => "write_on_loop",
            Step::Finish => "finish",
            Step::Flush => "flush",
        }
    }

    fn from_u8(v: u8) -> Self {
        const ALL: [Step; STEPS] = [
            Step::Idle,
            Step::Inbox,
            Step::Persisted,
            Step::Restored,
            Step::Frames,
            Step::Liveness,
            Step::Ticks,
            Step::Collect,
            Step::RestoreFile,
            Step::Apply,
            Step::HandOver,
            Step::WriteOnLoop,
            Step::Finish,
            Step::Flush,
        ];
        ALL.get(usize::from(v)).copied().unwrap_or(Step::Idle)
    }
}

/// One node's turn timings. Written by the driver only; read by the
/// housekeeping thread.
pub(crate) struct TurnWatch {
    base: Instant,
    /// When the running turn began (µs since `base`, plus one); 0: none.
    began: AtomicU64,
    /// When the current step began (µs since `base`).
    step_at: AtomicU64,
    step: AtomicU8,
    /// The group the current step works on (0: none).
    group: AtomicU64,
    /// The running turn's time per step (µs).
    laps: [AtomicU64; STEPS],
    /// The most entries and bytes one apply of the running turn handed the
    /// state machine.
    applied: AtomicU64,
    applied_bytes: AtomicU64,
    frames: AtomicU64,
    /// The last stuck report of the running turn (µs of its age).
    reported: AtomicU64,
    /// Slow turns logged at most once a second.
    last_slow: Mutex<Option<Instant>>,
}

fn us(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

impl TurnWatch {
    pub(crate) fn new() -> Self {
        Self {
            base: Instant::now(),
            began: AtomicU64::new(0),
            step_at: AtomicU64::new(0),
            step: AtomicU8::new(0),
            group: AtomicU64::new(0),
            laps: std::array::from_fn(|_| AtomicU64::new(0)),
            applied: AtomicU64::new(0),
            applied_bytes: AtomicU64::new(0),
            frames: AtomicU64::new(0),
            reported: AtomicU64::new(0),
            last_slow: Mutex::new(None),
        }
    }

    fn now_us(&self) -> u64 {
        us(self.base.elapsed())
    }

    /// The driver starts a turn.
    pub(crate) fn begin(&self, frames: usize) {
        for l in &self.laps {
            l.store(0, Ordering::Relaxed);
        }
        self.applied.store(0, Ordering::Relaxed);
        self.applied_bytes.store(0, Ordering::Relaxed);
        self.frames.store(frames as u64, Ordering::Relaxed);
        self.reported.store(0, Ordering::Relaxed);
        let now = self.now_us();
        self.step_at.store(now, Ordering::Relaxed);
        self.step.store(Step::Inbox as u8, Ordering::Relaxed);
        self.group.store(0, Ordering::Relaxed);
        self.began.store(now + 1, Ordering::Release);
    }

    /// The driver moves to `step` (on `group`, 0 for none); the time since
    /// the last mark goes to the step it leaves.
    pub(crate) fn mark(&self, step: Step, group: u64) {
        if self.began.load(Ordering::Relaxed) == 0 {
            return;
        }
        let now = self.now_us();
        let was = Step::from_u8(self.step.load(Ordering::Relaxed));
        let at = self.step_at.swap(now, Ordering::Relaxed);
        self.laps[was as usize].fetch_add(now.saturating_sub(at), Ordering::Relaxed);
        self.step.store(step as u8, Ordering::Relaxed);
        self.group.store(group, Ordering::Relaxed);
    }

    /// One apply handed the state machine `n` entries of `bytes` bytes.
    pub(crate) fn applied(&self, n: usize, bytes: u64) {
        self.applied.fetch_max(n as u64, Ordering::Relaxed);
        self.applied_bytes.fetch_max(bytes, Ordering::Relaxed);
    }

    /// The driver ended its turn: a slow one is logged, step by step.
    pub(crate) fn end(&self, node: u64) {
        self.mark(Step::Idle, 0);
        let began = self.began.swap(0, Ordering::AcqRel);
        if began == 0 {
            return;
        }
        let took = self.now_us().saturating_sub(began - 1);
        if took < us(SLOW_TURN) {
            return;
        }
        {
            let mut last = self
                .last_slow
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if last.is_some_and(|l| l.elapsed() < Duration::from_secs(1)) {
                return;
            }
            *last = Some(Instant::now());
        }
        let steps = self.steps();
        tracing::warn!(
            node,
            took_ms = took / 1000,
            frames = self.frames.load(Ordering::Relaxed),
            max_apply_entries = self.applied.load(Ordering::Relaxed),
            max_apply_bytes = self.applied_bytes.load(Ordering::Relaxed),
            steps = %steps,
            "raft: slow driver turn"
        );
    }

    /// Steps of the running (or last) turn that took 1 ms or more.
    fn steps(&self) -> String {
        let mut s = String::new();
        for (i, l) in self.laps.iter().enumerate() {
            let v = l.load(Ordering::Relaxed);
            if v >= 1000 {
                if !s.is_empty() {
                    s.push(' ');
                }
                s.push_str(Step::from_u8(u8::try_from(i).unwrap_or(0)).name());
                s.push('=');
                s.push_str(&(v / 1000).to_string());
                s.push_str("ms");
            }
        }
        s
    }

    /// The housekeeping thread: reports a turn running past
    /// [`STUCK_TURN`] (again each time its age doubles) with its step.
    pub(crate) fn check(&self, node: u64) {
        let began = self.began.load(Ordering::Acquire);
        if began == 0 {
            return;
        }
        let now = self.now_us();
        let age = now.saturating_sub(began - 1);
        let last = self.reported.load(Ordering::Relaxed);
        let due = if last == 0 { us(STUCK_TURN) } else { last * 2 };
        if age < due {
            return;
        }
        self.reported.store(age, Ordering::Relaxed);
        let step = Step::from_u8(self.step.load(Ordering::Relaxed));
        let in_step = now.saturating_sub(self.step_at.load(Ordering::Relaxed));
        tracing::warn!(
            node,
            running_ms = age / 1000,
            step = step.name(),
            group = self.group.load(Ordering::Relaxed),
            in_step_ms = in_step / 1000,
            steps_so_far = %self.steps(),
            "raft: a driver turn is still running"
        );
    }
}

/// A request thread waited `waited` for a group's lock (held by the driver
/// or another request): logged past [`SLOW_TURN`], at most once a second
/// per process.
pub(crate) fn waited_for_group(node: u64, group: u64, waited: Duration) {
    static LAST: Mutex<Option<Instant>> = Mutex::new(None);
    if waited < SLOW_TURN {
        return;
    }
    {
        let mut last = LAST
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.is_some_and(|l| l.elapsed() < Duration::from_secs(1)) {
            return;
        }
        *last = Some(Instant::now());
    }
    tracing::warn!(
        node,
        group,
        waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
        thread = std::thread::current().name().unwrap_or("?"),
        "raft: a request waited for its group's lock"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_add_up_and_name_the_slow_one() {
        let w = TurnWatch::new();
        w.begin(3);
        w.mark(Step::Apply, 7);
        std::thread::sleep(Duration::from_millis(5));
        w.mark(Step::Flush, 0);
        let s = w.steps();
        assert!(s.contains("apply="), "{s}");
        w.end(1);
        assert_eq!(w.began.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_long_turn_is_reported_while_it_runs() {
        let mut w = TurnWatch::new();
        if let Some(b) = Instant::now().checked_sub(Duration::from_secs(10)) {
            w.base = b;
        }
        w.begin(0);
        w.mark(Step::Apply, 9);
        w.check(1);
        assert_eq!(w.reported.load(Ordering::Relaxed), 0);
        // Pretend the turn began long ago.
        w.began.store(1, Ordering::Release);
        w.check(1);
        assert!(w.reported.load(Ordering::Relaxed) > 0);
    }
}
