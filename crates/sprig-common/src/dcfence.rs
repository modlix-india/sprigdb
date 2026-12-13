//! The DC write fence at the unit (SE2104): what a node's Raft groups and
//! commits check so that a data centre whose DC permit lapsed writes
//! nothing, whatever protocol the write came in on.
//!
//! - **Who sets it.** The node's permit holder (`sprig_meta::permit`)
//!   publishes its permit's end here on every renewal, refusal or drop,
//!   and turns enforcement on only while permits are armed,
//!   `failover.self_fence` is on for its DC and the installation spans data
//!   centres (`SPRIGDB_ENGINE_MULTI_DC`). Off, [`WriteFence::allows`] is
//!   one relaxed load that answers yes: nothing changes.
//! - **Who reads it.** The Raft node refuses proposals and lease reads of a
//!   unit the fence doesn't allow; a commit whose entry became durable
//!   only after the permit lapsed answers 39501 "outcome unknown".
//! - **Two clocks (N3P-8).** A permit holds while both the monotonic clock
//!   and the wall clock are before its end: a VM resumed after a freeze
//!   doesn't count the frozen time on its monotonic clock, but its wall
//!   clock is set forward again (NTP, a guest agent).
//! - **A stopped clock (SE1821).** When anything shows this node's clock
//!   stood still, [`WriteFence::clock_stopped`] ends the permit at once,
//!   and only a renewal sent after the stop installs a new one.
//! - **Zero-loss units** are never fenced by a permit (M19 fences them with
//!   Raft): [`WriteFence::set_exempt`] names them; it is asked only while
//!   the permit is lapsed.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::time::Clock;

/// Which units the fence never stops (zero-loss units).
pub type Exempt = Box<dyn Fn(u64) -> bool + Send + Sync>;

/// A node's write fence (see the module docs).
pub struct WriteFence {
    dc: String,
    clock: Arc<dyn Clock>,
    origin: Instant,
    on: AtomicBool,
    /// The permit's end on the monotonic clock: nanoseconds after
    /// `origin`, 0 for none.
    until: AtomicU64,
    /// Its end on the wall clock: nanoseconds after the Unix epoch.
    wall_until: AtomicU64,
    /// The last time the clock was found to have stood still (nanoseconds
    /// after `origin`; 0: never).
    stopped: AtomicU64,
    exempt: OnceLock<Exempt>,
    proposals_refused: AtomicU64,
    lease_reads_refused: AtomicU64,
    unknown_outcomes: AtomicU64,
    stops: AtomicU64,
}

impl std::fmt::Debug for WriteFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteFence")
            .field("dc", &self.dc)
            .field("on", &self.enforcing())
            .finish_non_exhaustive()
    }
}

fn wall_nanos(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Counts kept by a fence, for the node's metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FenceCounts {
    /// Proposals refused (nothing written).
    pub proposals_refused: u64,
    /// Lease reads refused (they confirmed leadership with a quorum).
    pub lease_reads_refused: u64,
    /// Commits answered "outcome unknown": durable only after the lapse.
    pub unknown_outcomes: u64,
    /// Permits dropped because the clock stood still.
    pub stops: u64,
}

impl WriteFence {
    /// A fence of a node in DC `dc` reading `clock`, not enforcing and with
    /// no permit.
    #[must_use]
    pub fn new(dc: impl Into<String>, clock: Arc<dyn Clock>) -> Self {
        let origin = clock.now();
        Self {
            dc: dc.into(),
            clock,
            origin,
            on: AtomicBool::new(false),
            until: AtomicU64::new(0),
            wall_until: AtomicU64::new(0),
            stopped: AtomicU64::new(0),
            exempt: OnceLock::new(),
            proposals_refused: AtomicU64::new(0),
            lease_reads_refused: AtomicU64::new(0),
            unknown_outcomes: AtomicU64::new(0),
            stops: AtomicU64::new(0),
        }
    }

    /// The DC.
    #[must_use]
    pub fn dc(&self) -> &str {
        &self.dc
    }

    /// The clock the fence reads.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Nanoseconds after `origin`, plus one, so a stamp is never 0 (0 means
    /// "none") and differences between stamps stay exact.
    fn stamp(&self, t: Instant) -> u64 {
        u64::try_from(t.saturating_duration_since(self.origin).as_nanos())
            .unwrap_or(u64::MAX - 1)
            .saturating_add(1)
    }

    /// Turns enforcement on or off (see the module docs).
    pub fn set_enforcing(&self, on: bool) {
        self.on.store(on, Ordering::SeqCst);
    }

    /// Whether the fence is enforced.
    #[must_use]
    pub fn enforcing(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }

    /// Names the units the fence never stops (once; later calls are
    /// ignored).
    pub fn set_exempt(&self, f: Exempt) {
        let _ = self.exempt.set(f);
    }

    /// Whether a renewal sent at `sent` (this fence's clock) came after the
    /// last stopped clock: only such a renewal may install a permit.
    #[must_use]
    pub fn sent_after_stop(&self, sent: Instant) -> bool {
        self.stamp(sent) > self.stopped.load(Ordering::SeqCst)
    }

    /// Publishes the permit: valid until `until` on the monotonic clock and
    /// `wall_until` on the wall clock, granted to a renewal sent at `sent`;
    /// `None` ends it. A renewal sent before the last stopped clock installs
    /// nothing (checked again after the store, so a stop found meanwhile
    /// always wins).
    pub fn publish(&self, granted: Option<(Instant, Instant, SystemTime)>) {
        let Some((sent, until, wall_until)) = granted else {
            self.until.store(0, Ordering::SeqCst);
            return;
        };
        if !self.sent_after_stop(sent) {
            return;
        }
        self.wall_until
            .store(wall_nanos(wall_until), Ordering::SeqCst);
        self.until.store(self.stamp(until), Ordering::SeqCst);
        if !self.sent_after_stop(sent) {
            self.until.store(0, Ordering::SeqCst);
        }
    }

    /// The clock was found to have stood still (a VM stopped and resumed):
    /// the permit ends now, and only a renewal sent after now installs a
    /// new one (SE1821's rule for permits).
    pub fn clock_stopped(&self) {
        let now = self.stamp(self.clock.now());
        self.stopped.fetch_max(now, Ordering::SeqCst);
        self.until.store(0, Ordering::SeqCst);
        self.stops.fetch_add(1, Ordering::Relaxed);
    }

    /// Whether the permit holds now, on both clocks.
    #[must_use]
    pub fn permit_holds(&self) -> bool {
        let until = self.until.load(Ordering::SeqCst);
        until != 0
            && self.stamp(self.clock.now()) < until
            && wall_nanos(self.clock.wall()) < self.wall_until.load(Ordering::SeqCst)
    }

    /// Whether `unit` may be written now: the fence isn't enforced, the
    /// permit holds, or the unit is exempt.
    #[must_use]
    pub fn allows(&self, unit: u64) -> bool {
        if !self.on.load(Ordering::Relaxed) || self.permit_holds() {
            return true;
        }
        self.exempt.get().is_some_and(|f| f(unit))
    }

    /// Time left on the permit (zero when lapsed or none).
    #[must_use]
    pub fn remaining(&self) -> Duration {
        if !self.permit_holds() {
            return Duration::ZERO;
        }
        let now = self.stamp(self.clock.now());
        Duration::from_nanos(self.until.load(Ordering::SeqCst).saturating_sub(now))
    }

    /// Counts a refused proposal.
    pub fn count_refused_proposal(&self) {
        self.proposals_refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a refused lease read.
    pub fn count_refused_lease_read(&self) {
        self.lease_reads_refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a commit answered "outcome unknown".
    pub fn count_unknown_outcome(&self) {
        self.unknown_outcomes.fetch_add(1, Ordering::Relaxed);
    }

    /// The counts so far.
    #[must_use]
    pub fn counts(&self) -> FenceCounts {
        FenceCounts {
            proposals_refused: self.proposals_refused.load(Ordering::Relaxed),
            lease_reads_refused: self.lease_reads_refused.load(Ordering::Relaxed),
            unknown_outcomes: self.unknown_outcomes.load(Ordering::Relaxed),
            stops: self.stops.load(Ordering::Relaxed),
        }
    }

    /// 39501 for a write refused before anything was written.
    #[must_use]
    pub fn refused(&self) -> crate::SprigError {
        crate::SprigError::new(
            crate::SprigCode::DcFenced,
            format!(
                "data center {} is fenced: its write permit lapsed, so writes are refused \
                 (nothing was written)",
                self.dc
            ),
        )
    }

    /// 39501 for a write that became durable only after the permit lapsed.
    #[must_use]
    pub fn outcome_unknown(&self) -> crate::SprigError {
        let mut e = crate::SprigError::new(
            crate::SprigCode::DcFenced,
            format!(
                "data center {} lost its write permit while the write committed; its outcome is \
                 unknown",
                self.dc
            ),
        );
        // It may have committed: never retried blindly.
        e.retryable = false;
        e
    }
}

/// The switch that turns on the cluster across data centres (SE2100); the
/// fence at the unit and confirmed grants follow it.
pub const MULTI_DC_VAR: &str = "SPRIGDB_ENGINE_MULTI_DC";

/// Whether [`MULTI_DC_VAR`] is on in this process (`true`, `1`, `yes`,
/// `on`; anything else is off), read once.
#[must_use]
pub fn multi_dc() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var(MULTI_DC_VAR).is_ok_and(|v| matches!(v.trim(), "true" | "1" | "yes" | "on"))
    })
}

static GLOBAL: OnceLock<Arc<WriteFence>> = OnceLock::new();

/// Installs the process's fence (a gateway has one); the first wins.
pub fn install(f: Arc<WriteFence>) -> Arc<WriteFence> {
    Arc::clone(GLOBAL.get_or_init(|| f))
}

/// The process's fence, once installed.
#[must_use]
pub fn global() -> Option<Arc<WriteFence>> {
    GLOBAL.get().cloned()
}

#[cfg(test)]
mod tests;
