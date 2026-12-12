//! The engine clock: the time a request spends inside the storage engine
//! (SE2132).
//!
//! The gateway installs a clock for each request ([`scope`]). The engine's
//! public calls (reads, scans, locks, commits and the waits for their
//! replication) each hold an [`EngineCall`] while they run ([`call`]), and
//! the clock adds up the time at least one of them was running. A call made
//! inside another, or alongside another on the same task, isn't counted
//! twice. `sprig_gateway_overhead_seconds` is a statement's time minus this.
//!
//! - Outside a scope (background work, tests), a call reads no clock.
//! - The clock is the task's: engine work on the request's thread inside
//!   `block_in_place` counts. Work handed to another task or a
//!   `spawn_blocking` thread (index builds) doesn't: it isn't the
//!   statement's time, or the request's task times its own wait for it.

use std::future::Future;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// One request's time inside the engine.
#[derive(Debug, Default)]
pub struct EngineClock {
    /// Time counted so far.
    nanos: AtomicU64,
    /// Engine calls running now.
    depth: AtomicU32,
    /// When the running calls began ([`since_epoch`]), while `depth > 0`.
    began: AtomicU64,
}

impl EngineClock {
    /// A clock at zero.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// The time counted so far.
    #[must_use]
    pub fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.nanos.load(Ordering::Relaxed))
    }
}

tokio::task_local! {
    static CLOCK: Arc<EngineClock>;
}

/// Runs `f` with `clock` as its request's engine clock.
pub fn scope<F: Future>(
    clock: Arc<EngineClock>,
    f: F,
) -> tokio::task::futures::TaskLocalFuture<Arc<EngineClock>, F> {
    CLOCK.scope(clock, f)
}

/// [`scope`] for synchronous code.
pub fn sync_scope<R>(clock: Arc<EngineClock>, f: impl FnOnce() -> R) -> R {
    CLOCK.sync_scope(clock, f)
}

/// Nanoseconds since this process first asked, for the start of a run of
/// engine calls (an `Instant` doesn't fit an atomic).
fn since_epoch() -> u64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    u64::try_from(EPOCH.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// An engine call in progress: from [`call`] until dropped.
#[must_use = "the call is timed until this is dropped"]
#[derive(Debug)]
pub struct EngineCall {
    clock: Option<Arc<EngineClock>>,
}

/// Starts timing an engine call; the time ends when the returned guard is
/// dropped. Outside a [`scope`], nothing is timed.
pub fn call() -> EngineCall {
    let clock = CLOCK
        .try_with(|c| {
            if c.depth.fetch_add(1, Ordering::Relaxed) == 0 {
                c.began.store(since_epoch(), Ordering::Relaxed);
            }
            Arc::clone(c)
        })
        .ok();
    EngineCall { clock }
}

impl Drop for EngineCall {
    fn drop(&mut self) {
        let Some(c) = self.clock.take() else {
            return;
        };
        if c.depth.fetch_sub(1, Ordering::Relaxed) == 1 {
            let took = since_epoch().saturating_sub(c.began.load(Ordering::Relaxed));
            c.nanos.fetch_add(took, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests;
