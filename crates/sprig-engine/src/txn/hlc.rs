//! The hybrid logical clock and its timestamps.
//!
//! A timestamp is 48 bits of wall-clock milliseconds and 16 bits of logical
//! counter: `ms << 16 | logical`. Timestamps from one clock strictly increase,
//! even when the wall clock stands still or steps back.
//!
//! **Test clock offset.** On a test cluster only (`SPRIGDB_ENGINE_INSECURE_CLUSTER=true`),
//! `SPRIGDB_TEST_CLOCK_OFFSET_MS` (signed milliseconds) is added to the
//! system clock this module reads ([`SystemClock`], so every hybrid-clock
//! timestamp the node takes), and the gateway's clock probe reports the same
//! skewed time ([`test_clock_offset_ms`]), so a node with an offset looks
//! skewed to its peers as a node with a wrong clock would. Clock-skew tests
//! use it instead of `libfaketime` (N2P-4, SE1606). Anywhere else the
//! variable is ignored with an error in the log.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub use crate::keys::Ts;

/// MongoDB's `Timestamp(secs, inc)` for a timestamp: order-preserving.
#[must_use]
pub const fn to_mongo(ts: Ts) -> (u32, u32) {
    let ms = ts.physical_ms();
    #[allow(clippy::cast_possible_truncation)]
    let secs = (ms / 1000) as u32;
    #[allow(clippy::cast_possible_truncation)]
    let inc = (((ms % 1000) << 16) as u32) | ts.logical() as u32;
    (secs, inc)
}

/// A wall clock in milliseconds since the Unix epoch. The simulator injects
/// its own.
pub trait Clock: Send + Sync {
    /// Milliseconds since the epoch.
    fn now_ms(&self) -> u64;
}

/// The system clock (plus the test clock offset, on a test cluster that
/// sets one).
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        shifted(ms, test_clock_offset_ms())
    }
}

/// Signed milliseconds added to this node's clock, for clock-skew tests.
/// Honoured only together with [`INSECURE_CLUSTER_VAR`]` = true`.
pub const TEST_CLOCK_OFFSET_VAR: &str = "SPRIGDB_TEST_CLOCK_OFFSET_MS";
/// The switch of development and test clusters (the gateway reads it too):
/// only with it does [`TEST_CLOCK_OFFSET_VAR`] count, so a production node
/// can't be given a wrong clock by an environment variable.
pub const INSECURE_CLUSTER_VAR: &str = "SPRIGDB_ENGINE_INSECURE_CLUSTER";
/// The largest test offset taken: one hour either way.
pub const MAX_TEST_CLOCK_OFFSET_MS: i64 = 3_600_000;

/// `ms` moved by `offset_ms`, saturating at both ends.
#[must_use]
pub fn shifted(ms: u64, offset_ms: i64) -> u64 {
    if offset_ms >= 0 {
        ms.saturating_add(offset_ms.unsigned_abs())
    } else {
        ms.saturating_sub(offset_ms.unsigned_abs())
    }
}

/// The test clock offset the two variables ask for: `Ok(0)` when
/// [`TEST_CLOCK_OFFSET_VAR`] is unset or empty, `Ok(ms)` on a test cluster,
/// and `Err` (why it is ignored) otherwise.
///
/// # Errors
/// The offset is not a whole number of milliseconds, is beyond
/// [`MAX_TEST_CLOCK_OFFSET_MS`], or [`INSECURE_CLUSTER_VAR`] is not `true`.
pub fn test_clock_offset_from(lookup: impl Fn(&str) -> Option<String>) -> Result<i64, String> {
    let Some(raw) = lookup(TEST_CLOCK_OFFSET_VAR) else {
        return Ok(0);
    };
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(0);
    }
    let Ok(ms) = raw.parse::<i64>() else {
        return Err(format!(
            "{TEST_CLOCK_OFFSET_VAR}='{raw}' is not a whole number of milliseconds; ignored"
        ));
    };
    if ms.unsigned_abs() > MAX_TEST_CLOCK_OFFSET_MS.unsigned_abs() {
        return Err(format!(
            "{TEST_CLOCK_OFFSET_VAR}={ms} is beyond ±{MAX_TEST_CLOCK_OFFSET_MS} ms; ignored"
        ));
    }
    let insecure = lookup(INSECURE_CLUSTER_VAR)
        .map(|v| v.trim().to_ascii_lowercase())
        .is_some_and(|v| matches!(v.as_str(), "true" | "1" | "yes" | "on"));
    if !insecure {
        return Err(format!(
            "{TEST_CLOCK_OFFSET_VAR}={ms} is ignored: only a test cluster \
             ({INSECURE_CLUSTER_VAR}=true) may skew its clock"
        ));
    }
    Ok(ms)
}

/// This process's test clock offset in milliseconds: 0 unless a test
/// cluster set [`TEST_CLOCK_OFFSET_VAR`]. Read from the environment once;
/// the first call logs a warning when an offset is in force (or an error
/// when one was asked for and refused).
#[must_use]
pub fn test_clock_offset_ms() -> i64 {
    static OFFSET: OnceLock<i64> = OnceLock::new();
    *OFFSET.get_or_init(|| match test_clock_offset_from(|k| std::env::var(k).ok()) {
        Ok(0) => 0,
        Ok(ms) => {
            tracing::warn!(
                offset_ms = ms,
                "TEST CLOCK OFFSET IN FORCE: this node's clock is moved by {ms} ms \
                 ({TEST_CLOCK_OFFSET_VAR}); every timestamp it takes and the time its clock \
                 probe reports are skewed. For clock-skew tests only, never production."
            );
            ms
        }
        Err(why) => {
            tracing::error!("{why}");
            0
        }
    })
}

/// A clock tests move by hand.
#[derive(Debug, Default)]
pub struct ManualClock(AtomicU64);

impl ManualClock {
    /// A clock reading `ms`.
    #[must_use]
    pub fn new(ms: u64) -> Self {
        Self(AtomicU64::new(ms))
    }

    /// Sets the reading.
    pub fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Milliseconds from a [`sprig_common::time::Clock`] (the simulator's
/// clocks): its wall time.
pub struct CommonClock(pub Arc<dyn sprig_common::time::Clock>);

impl fmt::Debug for CommonClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CommonClock")
    }
}

impl Clock for CommonClock {
    fn now_ms(&self) -> u64 {
        self.0
            .wall()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

/// A hybrid logical clock.
pub struct Hlc {
    clock: Arc<dyn Clock>,
    last: AtomicU64,
}

impl Hlc {
    /// The physical clock's reading, in milliseconds.
    #[must_use]
    pub fn physical_ms(&self) -> u64 {
        self.clock.now_ms()
    }
}

impl fmt::Debug for Hlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hlc")
            .field("last", &self.last.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Default for Hlc {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock))
    }
}

impl Hlc {
    /// A clock over `clock`.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            last: AtomicU64::new(0),
        }
    }

    /// A new timestamp above every one this clock has issued or observed.
    pub fn now(&self) -> Ts {
        let wall = Ts::from_parts(self.clock.now_ms() & ((1 << 48) - 1), 0).0;
        let mut cur = self.last.load(Ordering::Relaxed);
        loop {
            // Wall time ahead: take it. Otherwise tick the logical part; a full
            // counter carries into the millisecond, which keeps order.
            let next = if wall > cur { wall } else { cur + 1 };
            match self
                .last
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => return Ts(next),
                Err(seen) => cur = seen,
            }
        }
    }

    /// Folds in a timestamp seen elsewhere, so later `now()`s are above it.
    pub fn observe(&self, ts: Ts) {
        self.last.fetch_max(ts.0, Ordering::AcqRel);
    }

    /// The last timestamp issued or observed, without issuing a new one.
    #[must_use]
    pub fn last(&self) -> Ts {
        Ts(self.last.load(Ordering::Acquire))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_and_mongo_conversion_keep_order() {
        let a = Ts::from_parts(1_700_000_000_123, 5);
        assert_eq!(a.physical_ms(), 1_700_000_000_123);
        assert_eq!(a.logical(), 5);
        let b = Ts::from_parts(1_700_000_000_123, 6);
        let c = Ts::from_parts(1_700_000_001_000, 0);
        assert!(to_mongo(a) < to_mongo(b) && to_mongo(b) < to_mongo(c));
        assert_eq!(to_mongo(c), (1_700_000_001, 0));
    }

    #[test]
    fn monotonic_when_the_wall_clock_stalls_or_steps_back() {
        let clock = Arc::new(ManualClock::new(1000));
        let hlc = Hlc::new(clock.clone());
        let a = hlc.now();
        let b = hlc.now();
        assert_eq!(a, Ts::from_parts(1000, 0));
        assert_eq!(b, Ts::from_parts(1000, 1));
        clock.set(900);
        let c = hlc.now();
        assert!(c > b);
        clock.set(2000);
        assert_eq!(hlc.now(), Ts::from_parts(2000, 0));
        hlc.observe(Ts::from_parts(5000, 7));
        assert_eq!(hlc.now(), Ts::from_parts(5000, 8));
    }

    #[test]
    fn the_test_offset_needs_a_test_cluster() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                pairs
                    .iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| (*v).to_owned())
            }
        };
        assert_eq!(test_clock_offset_from(env(&[])), Ok(0));
        assert_eq!(
            test_clock_offset_from(env(&[(TEST_CLOCK_OFFSET_VAR, " ")])),
            Ok(0)
        );
        // Production: refused, whatever the value.
        let e = test_clock_offset_from(env(&[(TEST_CLOCK_OFFSET_VAR, "-200")])).unwrap_err();
        assert!(e.contains(INSECURE_CLUSTER_VAR), "{e}");
        let e = test_clock_offset_from(env(&[
            (TEST_CLOCK_OFFSET_VAR, "200"),
            (INSECURE_CLUSTER_VAR, "false"),
        ]))
        .unwrap_err();
        assert!(e.contains("ignored"), "{e}");
        // A test cluster: signed milliseconds.
        for (v, on, want) in [
            ("-200", "true", -200),
            ("0", "1", 0),
            ("+200", "on", 200),
            (" 250 ", "TRUE", 250),
        ] {
            let lookup = move |k: &str| match k {
                TEST_CLOCK_OFFSET_VAR => Some(v.to_owned()),
                INSECURE_CLUSTER_VAR => Some(on.to_owned()),
                _ => None,
            };
            assert_eq!(test_clock_offset_from(lookup), Ok(want), "{v}");
        }
        // Not a number, or too far: refused even on a test cluster.
        for bad in [
            "2.5",
            "200ms",
            "3600001",
            "-3600001",
            "-9223372036854775808",
        ] {
            let lookup = move |k: &str| match k {
                TEST_CLOCK_OFFSET_VAR => Some(bad.to_owned()),
                INSECURE_CLUSTER_VAR => Some("true".to_owned()),
                _ => None,
            };
            assert!(test_clock_offset_from(lookup).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_shifted_clock_moves_both_ways_and_saturates() {
        assert_eq!(shifted(1_000, 200), 1_200);
        assert_eq!(shifted(1_000, -200), 800);
        assert_eq!(shifted(100, -200), 0);
        assert_eq!(shifted(u64::MAX - 1, 200), u64::MAX);
        // Without the variables (as in these tests) the system clock is
        // unshifted, and an HLC over it still only moves forward.
        assert_eq!(test_clock_offset_ms(), 0);
        let hlc = Hlc::new(Arc::new(SystemClock));
        let (a, b) = (hlc.now(), hlc.now());
        assert!(b > a);
    }

    #[test]
    fn logical_overflow_carries_into_the_millisecond() {
        let clock = Arc::new(ManualClock::new(10));
        let hlc = Hlc::new(clock);
        hlc.observe(Ts::from_parts(10, u16::MAX));
        assert_eq!(hlc.now(), Ts::from_parts(11, 0));
    }

    #[test]
    fn concurrent_callers_get_distinct_increasing_values() {
        let hlc = Arc::new(Hlc::new(Arc::new(ManualClock::new(1))));
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let h = hlc.clone();
                std::thread::spawn(move || (0..10_000).map(|_| h.now()).collect::<Vec<_>>())
            })
            .collect();
        let mut all = Vec::new();
        for h in handles {
            let v = h.join().unwrap();
            assert!(v.windows(2).all(|w| w[0] < w[1]));
            all.extend(v);
        }
        all.sort();
        all.dedup();
        assert_eq!(all.len(), 40_000);
    }
}
