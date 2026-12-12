//! Large requests off the runtime's worker threads.
//!
//! Lexing, name virtualization, the translator's rewrites, router planning
//! and workload fingerprinting all scan a statement's whole text, more than
//! once. For a 16 MiB statement that held a tokio worker for over 2 s in a
//! debug build, and the failover watchdog, which takes a runtime that
//! stops answering for that long for a stuck process, aborted the gateway.
//! One client must never be able to do that.
//!
//! So a request at least `gateway.large_statement_bytes` long (128 KiB)
//! runs on a blocking thread: [`run`] calls `tokio::task::block_in_place`,
//! which hands the worker's queue to another thread, and drives the
//! request's future to its end on the session's own thread. Everything the
//! request does (its CPU work, its backend I/O, `KILL QUERY` and the client
//! hanging up, which the front end watches in the same future) stays in
//! order, and other sessions keep the worker threads. At most
//! [`MAX_CONCURRENT`] large requests run at once; more wait their turn
//! asynchronously, which also bounds the memory large statements hold.
//!
//! Outside a multi-threaded runtime (unit tests) the future runs as is.
//!
//! **Heavy statements of any size.** A
//! short statement can be heavy too: a cross-shard sort, an analytic read,
//! a large result's encoding. Every request through [`run_for`] is timed
//! poll by poll ([`Guarded`]): once its own polls used [`SHED_AFTER`] of a
//! worker's time, the rest of it runs as a large request does
//! (`block_in_place`), at most [`shed_slots`] at once; a poll of
//! [`LONG_POLL`] or more is logged with the session and counted. While a
//! poll runs, its thread's slot names the session, so when the watchdog
//! sees the runtime stuck ([`on_stall`]) it logs the statements holding a
//! worker and stops them as `KILL QUERY` would. The gateway never aborts
//! for a stall.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use sprig_settings::{Apply, HardBounds, Scopes, Setting};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::Semaphore;

/// `gateway.large_statement_bytes`.
pub static LARGE_STATEMENT_BYTES: Setting<u64> = Setting {
    key: "gateway.large_statement_bytes",
    // 128 KiB: a bulk load's multi-row INSERT (sysbench's prepare sends
    // about 512 KiB each) runs on a blocking thread from its first poll.
    // At 1 MiB those statements held runtime workers 1-4 s per poll under
    // a memory cap, long enough to stall the node's other work.
    default: 131_072,
    scopes: Scopes::PROCESS,
    hard: HardBounds::range(16_384, 1 << 30),
    apply: Apply::NewSessions,
    operator_only: false,
    owner: 4,
    doc: "Requests this big or bigger run on a blocking thread",
};
sprig_settings::register!(LARGE_STATEMENT_BYTES);

/// Large requests that run at once in one gateway; more wait.
pub const MAX_CONCURRENT: usize = 4;

fn permits() -> &'static Semaphore {
    static P: OnceLock<Semaphore> = OnceLock::new();
    P.get_or_init(|| Semaphore::new(MAX_CONCURRENT))
}

/// Whether a request of `size` bytes runs on a blocking thread with the
/// threshold `threshold`.
#[must_use]
pub fn is_large(size: usize, threshold: usize) -> bool {
    size >= threshold
}

/// The threshold the last [`run`] was given, for [`cpu`].
static THRESHOLD: AtomicUsize = AtomicUsize::new(131_072);

fn multi_thread() -> bool {
    Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread)
}

/// Runs `fut`: guarded ([`Guarded`]) when `size` is under `threshold`,
/// else on a blocking thread (see the module notes).
pub async fn run<F: Future>(size: usize, threshold: usize, fut: F) -> F::Output {
    run_inner(size, threshold, None, fut).await
}

/// [`run`] for a session's request: a stalled runtime names the session,
/// and [`on_stall`] stops its statement.
pub async fn run_for<F: Future>(
    who: &Arc<crate::session::SessionHandle>,
    size: usize,
    threshold: usize,
    fut: F,
) -> F::Output {
    let who: Arc<dyn Stoppable> = Arc::clone(who) as Arc<dyn Stoppable>;
    run_inner(size, threshold, Some(who), fut).await
}

async fn run_inner<F: Future>(
    size: usize,
    threshold: usize,
    who: Option<Arc<dyn Stoppable>>,
    fut: F,
) -> F::Output {
    THRESHOLD.store(threshold, Ordering::Relaxed);
    if !multi_thread() {
        return fut.await;
    }
    if !is_large(size, threshold) {
        return Guarded::new(who, fut).await;
    }
    // A closed semaphore can't happen (it is never closed); run anyway.
    let _permit = permits().acquire().await.ok();
    // A large request's working set is charged to the node's memory
    // governor before it is parsed; while the node is short it waits,
    // holding only its text (SE900, SE906).
    let _mem = crate::engine::memgov::admit_large(size).await;
    metrics::counter!("sprig_gateway_large_requests_total").increment(1);
    let started = std::time::Instant::now();
    let out = tokio::task::block_in_place(|| Handle::current().block_on(fut));
    metrics::histogram!("sprig_gateway_large_request_seconds")
        .record(started.elapsed().as_secs_f64());
    out
}

/// Runs the CPU-bound `f` over `size` bytes of one large item that isn't a
/// request (a result row the name rewrite must decode): on a blocking
/// thread when `size` reaches the threshold, else in place.
pub fn cpu<R>(size: usize, f: impl FnOnce() -> R) -> R {
    if is_large(size, THRESHOLD.load(Ordering::Relaxed)) && multi_thread() {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}

// ----- graph statements ------------------------------------------------------

/// The default wait for one of [`graph_slots`] (`graph.slot_wait_ms`).
pub const GRAPH_SLOT_WAIT: Duration = Duration::from_millis(250);

/// The process's graph limits, from the `graph.*` settings
/// ([`GraphLimits::apply`]): slots and their wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphLimits {
    /// `graph.slots` (0: the CPUs, at least 4).
    pub slots: usize,
    /// `graph.slot_wait_ms`.
    pub slot_wait: Duration,
}

impl Default for GraphLimits {
    fn default() -> Self {
        Self {
            slots: 0,
            slot_wait: GRAPH_SLOT_WAIT,
        }
    }
}

static LIMITS: Mutex<Option<GraphLimits>> = Mutex::new(None);

impl GraphLimits {
    /// The limits the settings give, read through `get`.
    #[must_use]
    pub fn read(get: &dyn Fn(&'static Setting<u64>) -> u64) -> Self {
        use sprig_graph::settings as s;
        let n = |x: &'static Setting<u64>| usize::try_from(get(x)).unwrap_or(usize::MAX);
        Self {
            slots: n(&s::SLOTS),
            slot_wait: Duration::from_millis(get(&s::SLOT_WAIT_MS)),
        }
    }

    /// The limits now: the last applied, else the defaults.
    #[must_use]
    pub fn now() -> Self {
        LIMITS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or_default()
    }

    /// Makes these the process's limits: the slot count changes at once
    /// (a smaller count as running statements give slots back).
    pub fn apply(self) {
        let mut m = LIMITS.lock().unwrap_or_else(PoisonError::into_inner);
        if *m == Some(self) {
            return;
        }
        *m = Some(self);
        drop(m);
        resize(graph_slots(), &SLOTS_NOW, slot_count(self.slots));
    }
}

/// The slot count `graph.slots = n` means: `n`, or for 0 three per CPU
/// and at least 12.
fn slot_count(n: usize) -> usize {
    if n > 0 {
        return n;
    }
    std::thread::available_parallelism()
        .map_or(4, std::num::NonZeroUsize::get)
        .saturating_mul(3)
        .max(12)
}

/// The permits [`graph_slots`] is meant to have.
static SLOTS_NOW: AtomicUsize = AtomicUsize::new(0);

/// Grows or shrinks `sem`, whose size is in `now`, to `want` permits: it
/// takes away only free permits, and the next call takes the rest.
pub(crate) fn resize(sem: &Semaphore, now: &AtomicUsize, want: usize) {
    let have = now.load(Ordering::Relaxed);
    if want > have {
        sem.add_permits(want - have);
        now.store(want, Ordering::Relaxed);
    } else if want < have {
        let gone = sem.forget_permits(have - want);
        now.store(have - gone, Ordering::Relaxed);
    }
}

/// Graph statements on blocking threads at once: `graph.slots`, by
/// default three per CPU, at least 12. More wait up to `graph.slot_wait_ms`
/// for one, then run anyway: a slot can be held by a statement waiting
/// on a lock another one holds.
pub fn graph_slots() -> &'static Arc<Semaphore> {
    static S: OnceLock<Arc<Semaphore>> = OnceLock::new();
    S.get_or_init(|| {
        let n = slot_count(GraphLimits::now().slots);
        SLOTS_NOW.store(n, Ordering::Relaxed);
        Arc::new(Semaphore::new(n))
    })
}

/// Runs a graph statement (Bolt) on a
/// blocking thread from its first poll: matching, sorting and
/// aggregating a large graph result are CPU work between awaits that
/// can last seconds, and on a runtime worker they held every other
/// session on it (the official LDBC run's IC9: polls of 0.9-2.9 s, then
/// the watchdog). `block_in_place` hands the worker's queue to another
/// thread; the statement's I/O, timers and `KILL QUERY` still work, in
/// order, on this one. Waits asynchronously for one of [`graph_slots`]
/// (at most `graph.slot_wait_ms`) first. Outside a multi-threaded runtime
/// the future runs as is.
pub async fn run_graph<F: Future>(fut: F) -> F::Output {
    if !multi_thread() {
        return fut.await;
    }
    let wait = GraphLimits::now().slot_wait;
    let permit = tokio::time::timeout(wait, Arc::clone(graph_slots()).acquire_owned())
        .await
        .ok()
        .and_then(std::result::Result::ok);
    if permit.is_none() {
        metrics::counter!("sprig_gateway_graph_unslotted_total").increment(1);
    }
    metrics::counter!("sprig_gateway_graph_offloaded_total").increment(1);
    let out = tokio::task::block_in_place(|| Handle::current().block_on(fut));
    drop(permit);
    out
}

/// [`run_graph`] for a streamed result's producer, which waits for the
/// client to pull between rows: on a blocking thread too, but without a
/// slot, so a client that reads slowly never holds one.
pub async fn run_graph_stream<F: Future>(fut: F) -> F::Output {
    if !multi_thread() {
        return fut.await;
    }
    metrics::counter!("sprig_gateway_graph_offloaded_total").increment(1);
    tokio::task::block_in_place(|| Handle::current().block_on(fut))
}

// ----- the stall guard -------------------------------------------------------

/// A request whose own polls used this much of a worker's time runs the
/// rest of its way on a blocking thread.
pub const SHED_AFTER: Duration = Duration::from_millis(100);

/// One poll this long is logged and counted
/// (`sprig_gateway_long_polls_total`).
pub const LONG_POLL: Duration = Duration::from_millis(250);

/// Requests moved to blocking threads that run at once: the CPUs, at
/// least 4. More keep polling on the workers.
pub fn shed_slots() -> &'static Arc<Semaphore> {
    static S: OnceLock<Arc<Semaphore>> = OnceLock::new();
    S.get_or_init(|| {
        let cpus = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
        Arc::new(Semaphore::new(cpus.max(4)))
    })
}

/// What a stalled runtime can name and stop: a session's statement.
pub trait Stoppable: Send + Sync {
    /// Stops the running statement (`KILL QUERY`).
    fn stop(&self);
    /// Who it is, for the log.
    fn describe(&self) -> String;
}

impl Stoppable for crate::session::SessionHandle {
    fn stop(&self) {
        self.flags().kill_query();
    }

    fn describe(&self) -> String {
        format!("{} session {}", self.protocol().as_str(), self.id().0)
    }
}

/// Microseconds since the process's first guarded poll (0 is "not polling").
fn now_us() -> u64 {
    us_at(Instant::now())
}

/// [`now_us`] of an instant already read (one clock read per poll).
fn us_at(t: Instant) -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    let start = *START.get_or_init(Instant::now);
    u64::try_from(t.saturating_duration_since(start).as_micros()).unwrap_or(u64::MAX) + 1
}

/// One thread's poll in progress.
#[derive(Default)]
struct Slot {
    since_us: AtomicU64,
    who: Mutex<Option<Arc<dyn Stoppable>>>,
}

fn slots() -> &'static Mutex<Vec<Weak<Slot>>> {
    static S: OnceLock<Mutex<Vec<Weak<Slot>>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(Vec::new()))
}

thread_local! {
    /// Time this thread's current guarded poll spent in [`block_in_place`]
    /// (off the worker): not counted as holding it.
    static OFF: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

thread_local! {
    static SLOT: Arc<Slot> = {
        let s = Arc::new(Slot::default());
        let mut all = slots().lock().unwrap_or_else(PoisonError::into_inner);
        all.retain(|w| w.strong_count() > 0);
        all.push(Arc::downgrade(&s));
        s
    };
}

/// A request's future, timed poll by poll (see the module notes).
pub struct Guarded<F> {
    fut: Pin<Box<F>>,
    who: Option<Arc<dyn Stoppable>>,
    busy: Duration,
}

impl<F: Future> Guarded<F> {
    /// `fut`, guarded; `who` is named and stopped on a stall.
    pub fn new(who: Option<Arc<dyn Stoppable>>, fut: F) -> Self {
        install_off_hooks();
        Self {
            fut: Box::pin(fut),
            who,
            busy: Duration::ZERO,
        }
    }
}

impl<F: Future> Future for Guarded<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let me = self.get_mut();
        if me.busy >= SHED_AFTER
            && multi_thread()
            && let Ok(_slot) = Arc::clone(shed_slots()).try_acquire_owned()
        {
            metrics::counter!("sprig_gateway_shed_requests_total").increment(1);
            let fut = me.fut.as_mut();
            return Poll::Ready(tokio::task::block_in_place(|| {
                Handle::current().block_on(fut)
            }));
        }
        let started = Instant::now();
        let prev = SLOT.with(|s| {
            let prev_who = std::mem::replace(
                &mut *s.who.lock().unwrap_or_else(PoisonError::into_inner),
                me.who.clone(),
            );
            (s.since_us.swap(us_at(started), Ordering::SeqCst), prev_who)
        });
        // The layers inside read this poll's clock readings instead of
        // the clock (`sprig_common::time::poll`).
        let clock = sprig_common::time::poll::enter(started);
        let off_before = OFF.with(|o| o.replace(Duration::ZERO));
        let r = me.fut.as_mut().poll(cx);
        let ended = sprig_common::time::poll::leave(clock);
        // An enclosing guarded poll on this thread doesn't count it either.
        let off = OFF.with(|o| {
            let off = o.get();
            o.set(off_before + off);
            off
        });
        SLOT.with(|s| {
            *s.who.lock().unwrap_or_else(PoisonError::into_inner) = prev.1;
            s.since_us.store(prev.0, Ordering::SeqCst);
        });
        // A statement's end reading, when one was taken, is close enough
        // for the shedding budget and the long-poll warning. The time it
        // spent in `block_in_place` (a remote read, a statement's run off
        // the worker) held no worker: before SE1673 a poll that waited
        // there for a minute was reported as holding one.
        let took = ended
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(started)
            .saturating_sub(off);
        me.busy += took;
        if took >= LONG_POLL {
            metrics::counter!("sprig_gateway_long_polls_total").increment(1);
            tracing::warn!(
                who = %me.who.as_ref().map_or_else(|| "a request".to_owned(), |w| w.describe()),
                poll_ms = took.as_millis(),
                "one poll held a runtime worker (a CPU-heavy step that doesn't yield)"
            );
        }
        r
    }
}

/// Runs `f` with `tokio::task::block_in_place`: the worker's queue goes
/// to another thread while `f` runs on this one. For that time this
/// thread's poll doesn't count as holding a worker, so the stall watchdog
/// ([`on_stall`]) doesn't stop the statement; the poll's clock starts
/// again when `f` returns. Call it only on a multi-threaded runtime.
pub fn block_in_place<R>(f: impl FnOnce() -> R) -> R {
    let saved = off_enter();
    let started = Instant::now();
    let r = tokio::task::block_in_place(f);
    off_leave(saved, started.elapsed());
    r
}

/// Before a wait off the worker: this thread's poll stops counting.
fn off_enter() -> u64 {
    SLOT.with(|s| s.since_us.swap(0, Ordering::SeqCst))
}

/// After it: the poll's clock starts again, and the wait's time is taken
/// off the poll's (a nested wait, `saved` 0, counts once).
fn off_leave(saved: u64, took: Duration) {
    if saved != 0 {
        SLOT.with(|s| s.since_us.store(now_us(), Ordering::SeqCst));
        OFF.with(|o| o.set(o.get() + took));
    }
}

/// Lets every crate's waits off the worker
/// ([`sprig_common::cpu::block_in_place`]: the engine's commit and read
/// waits, read barriers, sequences) count as this module's
/// [`block_in_place`] does (SE2123). Called for each [`Guarded`] future
/// (it sets the hooks once).
pub fn install_off_hooks() {
    let _ = sprig_common::cpu::set_off_hooks(sprig_common::cpu::OffHooks {
        enter: off_enter,
        leave: off_leave,
    });
}

/// The watchdog saw the runtime stuck for `stuck`: logs and counts it, and
/// stops every statement whose current poll has run for `min_poll` or more
/// Returns how many it stopped.
pub fn on_stall(stuck: Duration, min_poll: Duration) -> usize {
    metrics::counter!("sprig_gateway_runtime_stalls_total").increment(1);
    let now = now_us();
    let min = u64::try_from(min_poll.as_micros()).unwrap_or(u64::MAX);
    let all: Vec<Arc<Slot>> = slots()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter_map(Weak::upgrade)
        .collect();
    let mut stopped = 0;
    for s in all {
        let since = s.since_us.load(Ordering::SeqCst);
        if since == 0 || now.saturating_sub(since) < min {
            continue;
        }
        let who = s.who.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let poll = Duration::from_micros(now.saturating_sub(since));
        if let Some(w) = who {
            tracing::error!(
                who = %w.describe(),
                ?poll,
                ?stuck,
                "a statement held a runtime worker while the runtime was stuck: stopping it"
            );
            w.stop();
            stopped += 1;
        } else {
            tracing::error!(
                ?poll,
                ?stuck,
                "an unnamed task held a runtime worker while the runtime was stuck"
            );
        }
    }
    if stopped == 0 {
        tracing::error!(
            ?stuck,
            "the gateway's runtime was stuck (the stall watchdog fired); no statement to stop"
        );
    }
    metrics::counter!("sprig_gateway_stall_kills_total").increment(stopped as u64);
    stopped
}

/// Bytes a client stream reads before it yields to the runtime.
pub const PACE_BYTES: usize = 256 * 1024;

/// What one read of a [`Paced`] stream asks for when the caller's buffer
/// is larger: one TLS record.
const READ_CHUNK: usize = 16 * 1024;

/// A client stream that yields to the runtime after every [`PACE_BYTES`]
/// it reads. Reading a large packet (and decrypting it, under TLS) would
/// otherwise run on one worker thread for as long as the bytes keep
/// arriving: about a second for 64 MiB in a debug build, every other task
/// on that thread waiting. A read into a large buffer takes at most one
/// TLS record's worth (through a scratch buffer allocated on first use).
///
/// It also keeps the client's `net_read_timeout` and `net_write_timeout`
/// (SE1570): a write the client doesn't take within the write limit, or a
/// read that waits longer than the read limit while a packet is half read
/// or a command is running (`LOAD DATA LOCAL INFILE`'s file), fails with
/// `TimedOut`, and the connection ends, as both servers end it. A limit of
/// zero is none (the default for other front ends).
pub struct Paced<S> {
    inner: S,
    since_yield: usize,
    scratch: Vec<u8>,
    /// The limits, in milliseconds (0: none), and whether reads are armed
    /// whatever the framing says.
    net: NetLimits,
    read_timer: Option<Pin<Box<tokio::time::Sleep>>>,
    write_timer: Option<Pin<Box<tokio::time::Sleep>>>,
    /// The MySQL framing seen so far: bytes still due of the current
    /// packet, and the bytes of a header being read.
    need: usize,
    hdr: [u8; 7],
    hdr_len: usize,
    /// Headers are the compressed protocol's 7 bytes.
    compressed: bool,
    #[cfg(test)]
    yields: usize,
}

/// A [`Paced`] stream's network limits (SE1570).
#[derive(Debug, Default)]
pub struct NetLimits {
    read_ms: AtomicU64,
    write_ms: AtomicU64,
    busy: std::sync::atomic::AtomicBool,
}

impl<S> Paced<S> {
    /// `inner`, paced.
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            since_yield: 0,
            scratch: Vec::new(),
            net: NetLimits::default(),
            read_timer: None,
            write_timer: None,
            need: 0,
            hdr: [0; 7],
            hdr_len: 0,
            compressed: false,
            #[cfg(test)]
            yields: 0,
        }
    }

    /// The client's `net_read_timeout` and `net_write_timeout` (`None`:
    /// no limit).
    pub fn set_net_timeouts(&self, read: Option<Duration>, write: Option<Duration>) {
        let ms = |d: Option<Duration>| {
            d.map_or(0, |d| {
                u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1)
            })
        };
        self.net.read_ms.store(ms(read), Ordering::Relaxed);
        self.net.write_ms.store(ms(write), Ordering::Relaxed);
    }

    /// A command is running: a read waiting for the client (a file of
    /// `LOAD DATA LOCAL INFILE`) is held to the read limit.
    pub fn set_busy(&self, busy: bool) {
        self.net.busy.store(busy, Ordering::Relaxed);
    }

    /// The MySQL compressed protocol's headers (7 bytes).
    pub fn set_compressed(&mut self, on: bool) {
        self.compressed = on;
    }

    /// Follows the packet framing of bytes read.
    fn track(&mut self, mut bytes: &[u8]) {
        let hlen = if self.compressed { 7 } else { 4 };
        while !bytes.is_empty() {
            if self.need > 0 {
                let n = self.need.min(bytes.len());
                self.need -= n;
                bytes = &bytes[n..];
            } else {
                self.hdr[self.hdr_len] = bytes[0];
                self.hdr_len += 1;
                bytes = &bytes[1..];
                if self.hdr_len == hlen {
                    self.need = usize::from(self.hdr[0])
                        | usize::from(self.hdr[1]) << 8
                        | usize::from(self.hdr[2]) << 16;
                    self.hdr_len = 0;
                }
            }
        }
    }

    /// A read is held to the limit: mid-packet, or a command is running.
    fn read_limit(&self) -> u64 {
        if self.need > 0 || self.hdr_len > 0 || self.net.busy.load(Ordering::Relaxed) {
            self.net.read_ms.load(Ordering::Relaxed)
        } else {
            0
        }
    }

    /// The stream.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// The stream, mutably.
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }
}

/// A stalled read or write against its limit: `Ready(err)` once the limit
/// passed, else `Pending` (the timer wakes the task). `ms` 0: no limit.
fn stalled(
    timer: &mut Option<Pin<Box<tokio::time::Sleep>>>,
    ms: u64,
    cx: &mut Context<'_>,
    what: &str,
) -> Poll<io::Error> {
    if ms == 0 {
        *timer = None;
        return Poll::Pending;
    }
    let t = timer.get_or_insert_with(|| Box::pin(tokio::time::sleep(Duration::from_millis(ms))));
    match t.as_mut().poll(cx) {
        Poll::Ready(()) => {
            *timer = None;
            Poll::Ready(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("the client's {what} passed"),
            ))
        }
        Poll::Pending => Poll::Pending,
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Paced<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        if me.since_yield >= PACE_BYTES {
            me.since_yield = 0;
            #[cfg(test)]
            {
                me.yields += 1;
            }
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let before = buf.filled().len();
        let r = if buf.remaining() <= READ_CHUNK {
            let r = Pin::new(&mut me.inner).poll_read(cx, buf);
            me.since_yield += buf.filled().len() - before;
            r
        } else {
            if me.scratch.is_empty() {
                me.scratch = vec![0; READ_CHUNK];
            }
            let mut rb = ReadBuf::new(&mut me.scratch);
            let r = Pin::new(&mut me.inner).poll_read(cx, &mut rb);
            if r.is_ready() {
                buf.put_slice(rb.filled());
                me.since_yield += rb.filled().len();
            }
            r
        };
        if r.is_pending() {
            me.since_yield = 0;
            let ms = me.read_limit();
            return match stalled(&mut me.read_timer, ms, cx, "net_read_timeout") {
                Poll::Ready(e) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            };
        }
        me.read_timer = None;
        if me.net.read_ms.load(Ordering::Relaxed) > 0 {
            let got = buf.filled()[before..].to_vec();
            me.track(&got);
        }
        r
    }
}

impl<S> Paced<S> {
    /// After a write call: a stall is held to the write limit.
    fn write_poll<T>(
        &mut self,
        r: Poll<io::Result<T>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<T>> {
        if r.is_pending() {
            let ms = self.net.write_ms.load(Ordering::Relaxed);
            return match stalled(&mut self.write_timer, ms, cx, "net_write_timeout") {
                Poll::Ready(e) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            };
        }
        self.write_timer = None;
        r
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Paced<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let me = self.get_mut();
        let r = Pin::new(&mut me.inner).poll_write(cx, buf);
        me.write_poll(r, cx)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        let r = Pin::new(&mut me.inner).poll_flush(cx);
        me.write_poll(r, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let me = self.get_mut();
        let r = Pin::new(&mut me.inner).poll_write_vectored(cx, bufs);
        me.write_poll(r, cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    #[test]
    fn the_threshold_is_inclusive() {
        assert!(!is_large(1023, 1024));
        assert!(is_large(1024, 1024));
    }

    /// A CPU-bound large request on one of two workers doesn't stop a
    /// ticker on the runtime, and the request's own awaits still work.
    #[test]
    fn a_large_request_leaves_the_workers_free() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let s2 = std::sync::Arc::clone(&stop);
            // The longest gap between ticks of a 5 ms ticker.
            let ticker = tokio::spawn(async move {
                let mut worst = Duration::ZERO;
                let mut last = Instant::now();
                while !s2.load(std::sync::atomic::Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    worst = worst.max(last.elapsed());
                    last = Instant::now();
                }
                worst
            });
            // Two busy requests on the session tasks of both workers.
            let busy = |n: u64| {
                tokio::spawn(run(10, 1, async move {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    let until = Instant::now() + Duration::from_millis(400);
                    let mut x = n;
                    while Instant::now() < until {
                        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    }
                    x
                }))
            };
            let (a, b) = (busy(1), busy(2));
            a.await.unwrap();
            b.await.unwrap();
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let worst = ticker.await.unwrap();
            assert!(
                worst < Duration::from_millis(200),
                "ticker stalled {worst:?}"
            );
        });
    }

    fn spin(d: Duration) {
        let until = Instant::now() + d;
        let mut x = 1u64;
        while Instant::now() < until {
            x = std::hint::black_box(x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1));
        }
    }

    /// Short but heavy statements (each poll 400 ms of CPU, like a
    /// sort that doesn't yield) on both workers of a two-worker runtime.
    /// A second client's simple request, sent from another thread, still
    /// answers within 150 ms once the heavy ones have had their first
    /// poll: they run on blocking threads from then on. Before, every
    /// simple request waited for a heavy poll to end (400-800 ms).
    #[test]
    fn heavy_short_statements_leave_room_for_a_second_client() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let h = rt.handle().clone();
        let started = Instant::now();
        let heavy: Vec<_> = (0..3)
            .map(|_| {
                h.spawn(run(10, 1 << 20, async {
                    for _ in 0..6 {
                        spin(Duration::from_millis(400));
                        tokio::task::yield_now().await;
                    }
                }))
            })
            .collect();
        // The second client: a simple request every 20 ms for 2.4 s.
        let mut late = Vec::new();
        while started.elapsed() < Duration::from_millis(2400) {
            let sent = Instant::now();
            let (tx, rx) = std::sync::mpsc::channel();
            h.spawn(async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                let _ = tx.send(());
            });
            rx.recv().unwrap();
            let took = sent.elapsed();
            if sent.duration_since(started) > Duration::from_millis(1000)
                && took > Duration::from_millis(150)
            {
                late.push(took);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        rt.block_on(async {
            for t in heavy {
                t.await.unwrap();
            }
        });
        assert!(late.is_empty(), "simple requests waited {late:?}");
    }

    /// SE620: a bulk load's multi-row INSERT (sysbench's prepare: about
    /// 512 KiB per statement; 300 KiB here) at the default threshold runs
    /// on a blocking thread from its first poll. Two such statements, each
    /// one 800 ms poll that doesn't yield, on a two-worker runtime leave a
    /// ticker free. At the old 1 MiB default they went through the stall
    /// guard, which only sheds after a first poll: both workers were held
    /// for the whole 800 ms (OCI M5, 28 Nov: polls of 1-4 s under a 4 GiB
    /// cap, then the permit loop fenced the node).
    #[test]
    fn bulk_insert_sized_requests_leave_the_workers_free() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let threshold = usize::try_from(LARGE_STATEMENT_BYTES.default).unwrap();
        rt.block_on(async move {
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let s2 = Arc::clone(&stop);
            let ticker = tokio::spawn(async move {
                let mut worst = Duration::ZERO;
                let mut last = Instant::now();
                while !s2.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    worst = worst.max(last.elapsed());
                    last = Instant::now();
                }
                worst
            });
            let bulk: Vec<_> = (0..2)
                .map(|_| {
                    tokio::spawn(run(300 * 1024, threshold, async {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        spin(Duration::from_millis(800));
                    }))
                })
                .collect();
            for b in bulk {
                b.await.unwrap();
            }
            stop.store(true, Ordering::Relaxed);
            let worst = ticker.await.unwrap();
            assert!(
                worst < Duration::from_millis(300),
                "ticker stalled {worst:?}"
            );
        });
    }

    struct Victim(std::sync::atomic::AtomicBool);

    impl Stoppable for Victim {
        fn stop(&self) {
            self.0.store(true, Ordering::SeqCst);
        }

        fn describe(&self) -> String {
            "a test statement".into()
        }
    }

    /// Graph statements on more threads than the runtime has
    /// workers, each one long poll that doesn't yield, leave a ticker on
    /// the runtime free; run through the stall guard instead, the same
    /// statements held both workers for their whole first poll.
    #[test]
    fn graph_statements_leave_the_workers_free() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let worst = |graph: bool| {
            rt.block_on(async {
                let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let s2 = Arc::clone(&stop);
                let ticker = tokio::spawn(async move {
                    let mut worst = Duration::ZERO;
                    let mut last = Instant::now();
                    while !s2.load(Ordering::Relaxed) {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        worst = worst.max(last.elapsed());
                        last = Instant::now();
                    }
                    worst
                });
                let heavy: Vec<_> = (0..4)
                    .map(|_| {
                        let work = async {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                            spin(Duration::from_millis(400));
                        };
                        if graph {
                            tokio::spawn(async move { run_graph(work).await })
                        } else {
                            tokio::spawn(async move { Guarded::new(None, work).await })
                        }
                    })
                    .collect();
                for h in heavy {
                    h.await.unwrap();
                }
                stop.store(true, Ordering::Relaxed);
                ticker.await.unwrap()
            })
        };
        let guarded = worst(false);
        let graph = worst(true);
        assert!(
            guarded >= Duration::from_millis(300),
            "the stall guard alone: {guarded:?}"
        );
        assert!(
            graph < Duration::from_millis(150),
            "graph statements: {graph:?}"
        );
    }

    /// The watchdog's stall handler names the statement in a long poll and
    /// stops it; one in a short poll is left alone.
    #[test]
    fn a_stall_stops_the_statement_holding_a_worker() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let hog = Arc::new(Victim(std::sync::atomic::AtomicBool::new(false)));
        let who: Arc<dyn Stoppable> = Arc::clone(&hog) as Arc<dyn Stoppable>;
        let t = rt.spawn(Guarded::new(Some(who), async {
            spin(Duration::from_millis(600));
        }));
        std::thread::sleep(Duration::from_millis(300));
        assert!(on_stall(Duration::from_secs(2), Duration::from_millis(200)) >= 1);
        assert!(hog.0.load(Ordering::SeqCst), "the hog wasn't stopped");
        rt.block_on(t).unwrap();
        // Polls done: nothing left to stop for this test's victim.
        let idle = Arc::new(Victim(std::sync::atomic::AtomicBool::new(false)));
        let who: Arc<dyn Stoppable> = Arc::clone(&idle) as Arc<dyn Stoppable>;
        let t = rt.spawn(Guarded::new(Some(who), async {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }));
        std::thread::sleep(Duration::from_millis(100));
        on_stall(Duration::from_secs(2), Duration::from_millis(50));
        rt.block_on(t).unwrap();
        assert!(
            !idle.0.load(Ordering::SeqCst),
            "a waiting statement was stopped"
        );
    }

    /// Work moved off the worker with [`block_in_place`] holds no worker:
    /// the stall handler leaves its statement alone.
    #[test]
    fn work_off_the_worker_is_not_stopped_on_a_stall() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let long = Arc::new(Victim(std::sync::atomic::AtomicBool::new(false)));
        let who: Arc<dyn Stoppable> = Arc::clone(&long) as Arc<dyn Stoppable>;
        let t = rt.spawn(Guarded::new(Some(who), async {
            block_in_place(|| spin(Duration::from_millis(600)));
        }));
        std::thread::sleep(Duration::from_millis(300));
        on_stall(Duration::from_secs(2), Duration::from_millis(200));
        rt.block_on(t).unwrap();
        assert!(
            !long.0.load(Ordering::SeqCst),
            "a statement off the worker was stopped"
        );
    }

    /// A large read arrives whole, yielding every `PACE_BYTES`.
    #[tokio::test]
    async fn a_paced_stream_reads_everything_and_yields() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut a, b) = tokio::io::duplex(8 << 20);
        let data: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        a.write_all(&data).await.unwrap();
        a.shutdown().await.unwrap();
        let mut p = Paced::new(b);
        let mut all = Vec::with_capacity(4 << 20);
        p.read_to_end(&mut all).await.unwrap();
        assert_eq!(all, data);
        assert!(p.yields >= data.len() / PACE_BYTES, "{} yields", p.yields);
    }

    /// SE1570: a write the client doesn't take fails once the write limit
    /// passes; a half-read packet fails at the read limit; an idle
    /// connection between packets doesn't.
    #[tokio::test(start_paused = true)]
    #[allow(clippy::many_single_char_names)] // two ends of three pipes
    async fn net_limits_end_stalled_reads_and_writes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // A small pipe nobody reads: the write stalls.
        let (_a, b) = tokio::io::duplex(64);
        let mut p = Paced::new(b);
        p.set_net_timeouts(Some(Duration::from_secs(30)), Some(Duration::from_secs(60)));
        let e = p.write_all(&[0u8; 4096]).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        // Half a packet arrives (header says 100 bytes, 10 come).
        let (mut a, b) = tokio::io::duplex(1 << 16);
        let mut p = Paced::new(b);
        p.set_net_timeouts(Some(Duration::from_secs(30)), Some(Duration::from_secs(60)));
        a.write_all(&[100, 0, 0, 0]).await.unwrap();
        a.write_all(&[7u8; 10]).await.unwrap();
        let mut got = vec![0u8; 14];
        p.read_exact(&mut got).await.unwrap();
        let mut more = [0u8; 1];
        let e = p.read(&mut more).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        // Whole packets, then silence: no limit applies (wait_timeout's).
        let (mut a, b) = tokio::io::duplex(1 << 16);
        let mut p = Paced::new(b);
        p.set_net_timeouts(Some(Duration::from_secs(30)), Some(Duration::from_secs(60)));
        a.write_all(&[1, 0, 0, 0, 9]).await.unwrap();
        let mut got = vec![0u8; 5];
        p.read_exact(&mut got).await.unwrap();
        let r = tokio::time::timeout(Duration::from_secs(120), p.read(&mut more)).await;
        assert!(r.is_err(), "an idle read between packets has no limit");
        // While a command runs, the same read is held to the limit.
        p.set_busy(true);
        let e = p.read(&mut more).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn a_current_thread_runtime_runs_it_inline() {
        assert_eq!(run(10, 1, async { 7 }).await, 7);
    }
}
