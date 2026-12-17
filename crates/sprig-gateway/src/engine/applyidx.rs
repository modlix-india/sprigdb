//! Apply-time indexes: indexes every replica keeps of its units' rows
//! while it applies their commits (full text first; vectors, geo cells and
//! the other models' search indexes are the same kind of thing).
//!
//! ```text
//! apply step (log writer's thread)      one worker thread per index
//!   Dispatcher::applied(unit, entries)    loop:
//!     each versioned put of a followed      Put / Del / Clear -> the index
//!     row prefix -> Put or Del message      Mark(i): what it has seen
//!     a range delete over it -> Clear       every 200 ms, 10,000 changes,
//!     the unit's dispatched index           or a Flush: commit(applied),
//!     (and a Mark, at most every 50 ms        then the log floor
//!     or when a reader waits)
//! ```
//!
//! - **Never blocking the apply.** The dispatcher only walks payloads and
//!   queues messages; decoding rows and writing the index are the worker's.
//! - **Floors.** Each commit records the last log index the index's files
//!   hold (the index's payload) and raises the engine's log floor
//!   `ai/<name>` on the unit to it, so the commit log keeps every entry a
//!   replay needs. After a restart an index replays from its payload.
//! - **Online builds.** A new index is registered first (from then on
//!   every applied change is queued for it), then its worker writes every
//!   row of the table as a fresh read finds it, then the queue: a row seen
//!   both ways is written twice, which is harmless (every write replaces
//!   the row's entry). Writers never wait for a build.
//! - **Waiting for commits.** A reader that must see the unit's commits up
//!   to an index waits until the dispatcher has passed it, then sends a
//!   `Flush` through the worker's queue and waits for that commit
//!   ([`Handle::sync`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys;
use sprig_engine::log::LogEntry;
use sprig_engine::txn::TxnOptions;
use sprig_engine::{ApplyObserver, Cf, UnitId};

use super::store::Tx;

/// How often a worker commits while changes come in.
pub(crate) const COMMIT_EVERY: Duration = Duration::from_millis(200);
/// Changes held before a commit regardless of the time.
const COMMIT_PENDING: u64 = 10_000;
/// How often the dispatcher tells an idle-looking index how far it got.
const MARK_EVERY: Duration = Duration::from_millis(50);
/// How often a reader waiting for its unit's commits looks at the unit's
/// applied index (entries with no payload move it without a dispatch).
const APPLIED_POLL: Duration = Duration::from_millis(5);
/// How often an index with no changes of its own raises its floor.
const FLOOR_EVERY: Duration = Duration::from_secs(1);
/// A failed index is built again (from a fresh read of its rows) no sooner
/// than this after its failure; each failure in a row doubles the wait, up
/// to [`RETRY_MAX`].
pub(crate) const RETRY_FAILED: Duration = Duration::from_secs(60);
/// The longest wait before a failed index is built again.
pub(crate) const RETRY_MAX: Duration = Duration::from_secs(600);

/// Failures in a row of each index (its floor name without the
/// generation), so rebuilds of an index that keeps failing back off.
static FAILURES: OnceLock<Mutex<HashMap<String, u32>>> = OnceLock::new();

fn failures() -> MutexGuard<'static, HashMap<String, u32>> {
    lock(FAILURES.get_or_init(|| Mutex::new(HashMap::new())))
}

/// An index's name without its generation.
fn lineage(name: &str) -> &str {
    name.rsplit_once('/').map_or(name, |(head, _)| head)
}
/// A failed full-text index (no exact fallback: `MATCH` answers its
/// error meanwhile) is built again sooner: this after its failure, then
/// doubling to [`RETRY_MAX`].
pub(crate) const RETRY_FAILED_FULLTEXT: Duration = Duration::from_secs(5);

/// The kinds of index whose builds take slots of their own, so one kind
/// never waits for the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BuildKind {
    FullText,
    Other,
}

impl BuildKind {
    fn of(name: &str) -> Self {
        if name.starts_with("ai/ft/") {
            Self::FullText
        } else {
            Self::Other
        }
    }
}

/// `apply_index.builds_fulltext`: full-text builds at once on the node.
pub(crate) static BUILDS_FULLTEXT: sprig_settings::Setting<u64> = sprig_settings::Setting {
    key: "apply_index.builds_fulltext",
    default: 2,
    scopes: sprig_settings::Scopes::PROCESS,
    hard: sprig_settings::HardBounds::range(1, 64),
    apply: sprig_settings::Apply::Live,
    operator_only: true,
    owner: 57,
    doc: "Full-text index builds (a first read of a table's rows) one node runs at once; the others wait, their MATCH searches waiting too. Vector builds have their own slots",
};
sprig_settings::register!(BUILDS_FULLTEXT);

/// `apply_index.builds_vector`: vector graph builds at once on the node.
pub(crate) static BUILDS_VECTOR: sprig_settings::Setting<u64> = sprig_settings::Setting {
    key: "apply_index.builds_vector",
    default: 2,
    scopes: sprig_settings::Scopes::PROCESS,
    hard: sprig_settings::HardBounds::range(1, 64),
    apply: sprig_settings::Apply::Live,
    operator_only: true,
    owner: 57,
    doc: "Vector graph builds (a first read of a table's rows) one node runs at once; the others wait, their searches exact meanwhile. Full-text builds have their own slots",
};
sprig_settings::register!(BUILDS_VECTOR);

/// The current caps of each kind's slots.
static CAP_FULLTEXT: AtomicU64 = AtomicU64::new(2);
static CAP_VECTOR: AtomicU64 = AtomicU64::new(2);

/// Follows the `apply_index.*` settings (once per process).
pub(crate) fn set_settings(live: &sprig_settings::LiveSettings) {
    static FOLLOWING: OnceLock<()> = OnceLock::new();
    if FOLLOWING.set(()).is_err() {
        return;
    }
    let live = live.clone();
    let spawned = std::thread::Builder::new()
        .name("sprig-applyidx-cfg".into())
        .spawn(move || {
            let dc = live.stores().dc_id().clone();
            loop {
                let ctx = sprig_settings::SettingCtx::process(&dc);
                CAP_FULLTEXT.store(live.get(&BUILDS_FULLTEXT, &ctx), Ordering::Relaxed);
                CAP_VECTOR.store(live.get(&BUILDS_VECTOR, &ctx), Ordering::Relaxed);
                BUILDS[0].1.notify_all();
                BUILDS[1].1.notify_all();
                std::thread::sleep(Duration::from_secs(5));
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "apply_index.* settings won't be followed: their defaults stay");
    }
}
/// Rows a build reads per transaction.
const BUILD_BATCH: usize = 1024;
/// A build flushes what it wrote every this many rows
/// ([`IndexStore::flush_build`]).
const BUILD_FLUSH_ROWS: u64 = 64 * 1024;
/// The age of every change that came through the log is above every
/// row a build wrote.
const SEQ_LOG: u64 = 1 << 40;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Apply-time indexes on this node that failed and wait to be built again
/// (`sprig_apply_index_failed`).
static FAILED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

fn note_failed(delta: i64) {
    let n = FAILED.fetch_add(delta, Ordering::AcqRel) + delta;
    #[allow(clippy::cast_precision_loss)]
    metrics::gauge!("sprig_apply_index_failed").set(n.max(0) as f64);
}

/// The node's build slots, one set per kind (full text, then the rest).
static BUILDS: [(Mutex<u64>, Condvar); 2] = [
    (Mutex::new(0), Condvar::new()),
    (Mutex::new(0), Condvar::new()),
];

/// One build slot of a kind, given back on drop.
struct BuildSlot(usize);

impl BuildSlot {
    fn take(h: &Handle) -> Option<Self> {
        let (i, cap) = match BuildKind::of(&h.name) {
            BuildKind::FullText => (0, &CAP_FULLTEXT),
            BuildKind::Other => (1, &CAP_VECTOR),
        };
        let mut n = lock(&BUILDS[i].0);
        while *n >= cap.load(Ordering::Relaxed).max(1) {
            if lock(&h.state).phase == Phase::Stopped {
                return None;
            }
            n = BUILDS[i]
                .1
                .wait_timeout(n, Duration::from_millis(500))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        *n += 1;
        Some(Self(i))
    }
}

impl Drop for BuildSlot {
    fn drop(&mut self) {
        *lock(&BUILDS[self.0].0) -= 1;
        BUILDS[self.0].1.notify_all();
    }
}

/// The age of the change at position `op` of log entry `index`: a later
/// change has a higher number, and every change from the log is above
/// every row a build wrote. (Ties in `WHERE MATCH` come back oldest
/// first, as the servers order documents.)
#[must_use]
pub(crate) fn seq_of(index: u64, op: u64) -> u64 {
    SEQ_LOG + ((index << 24) | op.min((1 << 24) - 1))
}

/// What one kind of index does with its rows.
pub(crate) trait IndexStore: Send + Sync + 'static {
    /// The row of `key` (the row key after its 19-byte prefix) is now
    /// `row` (its stored record); `seq` is its age.
    ///
    /// # Errors
    /// The row doesn't decode, or the index failed.
    fn upsert(&self, key: &[u8], row: &Bytes, seq: u64) -> Result<()>;
    /// The row of `key` went.
    ///
    /// # Errors
    /// The index failed.
    fn delete(&self, key: &[u8]) -> Result<()>;
    /// Every row went.
    ///
    /// # Errors
    /// The index failed.
    fn clear(&self) -> Result<()>;
    /// Makes what came so far durable and readable, as covering log
    /// index `applied`.
    ///
    /// # Errors
    /// The index failed.
    fn commit(&self, applied: u64) -> Result<()>;
    /// The log index the index's files cover now that its readable state
    /// covers `applied` (the log floor stops there): an index that writes
    /// its files less often than it commits (a vector graph saved every
    /// minute) answers its last saved position, and may save now.
    fn durable(&self, applied: u64) -> u64 {
        applied
    }
    /// A build has written [`BUILD_FLUSH_ROWS`] rows since its start or
    /// its last flush: write them out without claiming a log position, so
    /// what the build holds stays bounded (SE909).
    ///
    /// # Errors
    /// The index failed.
    fn flush_build(&self) -> Result<()> {
        Ok(())
    }
    /// The index failed and serves nothing until it is built again: give
    /// back what it holds (memory, budget). Its log floor is already gone.
    fn release(&self) {}
}

/// Where an index is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Writing the table's rows.
    Building,
    /// Following the log.
    Ready,
    /// Stopped by an error (its message).
    Failed(String),
    /// Dropped.
    Stopped,
}

enum Msg {
    Put(Vec<u8>, Bytes, u64),
    Del(Vec<u8>),
    Clear,
    /// The dispatcher has handed over every change up to this index.
    Mark(u64),
    /// Commit now, covering at least this index.
    Flush(u64),
    /// The unit's store took a snapshot up to this index: everything the
    /// index holds is stale; it is built again from the rows.
    Reset(u64),
    /// The index found itself damaged (its message): it fails, and is
    /// built again from its rows when next used.
    Fail(String),
    Stop,
}

#[derive(Debug)]
struct State {
    phase: Phase,
    /// The last log index the committed files cover.
    committed: u64,
    /// Rows the build wrote.
    built: u64,
    /// When the running build (from the table's rows) began.
    build_started: Option<Instant>,
    /// When it failed.
    failed_at: Option<Instant>,
}

/// One registered index.
pub(crate) struct Handle {
    /// The engine's floor name (`ai/...`).
    name: String,
    unit: UnitId,
    /// The rows' prefix (`tenant | 0 | object | P | generation`).
    prefix: Vec<u8>,
    /// Entries at or below this are in the index already (its files, or
    /// the build's read).
    start: u64,
    tx: Mutex<Sender<Msg>>,
    state: Mutex<State>,
    changed: Condvar,
    /// The index a reader waits for (the dispatcher marks it at once).
    wanted: AtomicU64,
    /// The last index the dispatcher marked.
    marked: AtomicU64,
    /// The worker thread.
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl std::fmt::Debug for Handle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Handle")
            .field("name", &self.name)
            .field("unit", &self.unit)
            .finish_non_exhaustive()
    }
}

impl Handle {
    fn send(&self, m: Msg) {
        let _ = lock(&self.tx).send(m);
    }

    /// Where the index is.
    pub(crate) fn phase(&self) -> Phase {
        lock(&self.state).phase.clone()
    }

    /// Fails the index from outside its worker (a search found its file
    /// damaged): the worker fails it in order with its changes, so it is
    /// built again from its rows when next used (as any failed index).
    pub(crate) fn fail_soon(&self, why: String) {
        self.send(Msg::Fail(why));
    }

    /// The last log index the committed files cover.
    pub(crate) fn committed(&self) -> u64 {
        lock(&self.state).committed
    }

    /// Failed at least [`RETRY_FAILED`] ago: time to build it again.
    pub(crate) fn retry_due(&self) -> bool {
        // Tests don't wait a minute. Full text, whose searches have no
        // exact fallback, tries again sooner.
        let (first, max) = match (cfg!(test), BuildKind::of(&self.name)) {
            (true, _) => (Duration::from_millis(300), Duration::from_secs(3)),
            (false, BuildKind::FullText) => (RETRY_FAILED_FULLTEXT, RETRY_MAX),
            (false, BuildKind::Other) => (RETRY_FAILED, RETRY_MAX),
        };
        let n = failures().get(lineage(&self.name)).copied().unwrap_or(1);
        let after = first
            .saturating_mul(1 << n.saturating_sub(1).min(16))
            .min(max);
        lock(&self.state)
            .failed_at
            .is_some_and(|t| t.elapsed() >= after)
    }

    /// Waits until the build is done (or failed), up to `timeout`.
    ///
    /// # Errors
    /// The build failed, or it is still running after `timeout` (39824).
    pub(crate) fn wait_built(&self, timeout: Duration) -> Result<()> {
        let until = Instant::now() + timeout;
        let mut st = lock(&self.state);
        loop {
            match &st.phase {
                Phase::Ready => return Ok(()),
                Phase::Failed(m) => return Err(failed(m)),
                Phase::Stopped => return Err(failed("the index was dropped")),
                Phase::Building => {}
            }
            let now = Instant::now();
            if now >= until {
                return Err(building(&st));
            }
            st = self
                .changed
                .wait_timeout(st, until - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Waits until the committed files cover every commit of the unit up
    /// to `target` (a reader's view), committing at once if need be.
    ///
    /// # Errors
    /// The index failed, or `timeout` passed (39826, retryable).
    pub(crate) fn sync(&self, d: &Dispatcher, target: u64, timeout: Duration) -> Result<()> {
        if self.committed() >= target {
            return Ok(());
        }
        let until = Instant::now() + timeout;
        self.wanted.fetch_max(target, Ordering::AcqRel);
        // Every change up to `target` handed to the worker, then a flush
        // behind them.
        d.flush_after(self, target, until)?;
        let mut st = lock(&self.state);
        loop {
            if st.committed >= target {
                return Ok(());
            }
            if let Phase::Failed(m) = &st.phase {
                return Err(failed(m));
            }
            let now = Instant::now();
            if now >= until {
                // A build from the rows (a rebuild after a failure or a
                // snapshot) says how far it got; a replay of the log says
                // how far behind the unit's commits it still is.
                if st.phase == Phase::Building {
                    return Err(building(&st));
                }
                return Err(catching_up(st.committed, target));
            }
            st = self
                .changed
                .wait_timeout(st, until - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

/// 39824: the index is being built from the table's rows, with how far it
/// got (SE936).
fn building(st: &State) -> SprigError {
    let secs = st.build_started.map_or(0, |t| t.elapsed().as_secs());
    SprigError::new(
        SprigCode::SearchIndexNotReady,
        format!(
            "the index is being built from the table's rows: {} rows indexed so far, {secs} s in; \
             it answers once the build is done (try again)",
            st.built
        ),
    )
}

/// 39826, retryable: the index is still replaying the unit's commits.
fn catching_up(committed: u64, target: u64) -> SprigError {
    let mut e = SprigError::new(
        SprigCode::SearchWaitTimeout,
        format!(
            "the index didn't catch up with the latest commits in time: it covers the unit's log \
             up to entry {committed} of {target} (try again)"
        ),
    );
    e.retryable = true;
    e
}

fn failed(m: &str) -> SprigError {
    SprigError::new(
        SprigCode::SearchUnavailable,
        format!("the index can't be read: {m}"),
    )
}

fn timed_out() -> SprigError {
    let mut e = SprigError::new(
        SprigCode::SearchWaitTimeout,
        "the index didn't catch up with the latest commits in time",
    );
    e.retryable = true;
    e
}

/// What the dispatcher knows of one unit.
#[derive(Default)]
struct UnitState {
    /// Every change of entries up to here was handed to the workers.
    dispatched: u64,
    last_mark: Option<Instant>,
    handles: Vec<Arc<Handle>>,
}

/// What an index manager does when this node's replica of a unit leaves it
/// ([`Dispatcher::on_unit_gone`]).
pub(crate) type GoneListener = Arc<dyn Fn(UnitId) + Send + Sync>;

/// How long a departed unit's index worker is waited for before its files
/// are removed anyway.
pub(crate) const GONE_WAIT: Duration = Duration::from_secs(10);

/// The units with a directory `u<unit>` under `root` (an index manager's).
#[cfg(test)]
pub(crate) fn units_under(root: &std::path::Path) -> Vec<u64> {
    let mut out: Vec<u64> = std::fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            e.file_name()
                .to_str()
                .and_then(|n| n.strip_prefix('u'))
                .and_then(|n| n.parse().ok())
        })
        .collect();
    out.sort_unstable();
    out
}

/// The node's apply observer for every apply-time index.
pub(crate) struct Dispatcher {
    eng: sprig_engine::Engine,
    units: Mutex<HashMap<UnitId, UnitState>>,
    progress: Condvar,
    /// The index managers' listeners for replicas that left (SE2420).
    gone: Mutex<Vec<GoneListener>>,
}

impl std::fmt::Debug for Dispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dispatcher").finish_non_exhaustive()
    }
}

/// One operation of a log payload, borrowed.
enum PayloadOp<'a> {
    Put(u8, &'a [u8], &'a [u8]),
    DeleteRange(u8, &'a [u8], &'a [u8]),
    Other,
}

/// Walks a payload's operations (`sprig_engine::log::payload`'s format)
/// without copying; false when malformed.
fn walk_payload<'a>(data: &'a [u8], mut f: impl FnMut(PayloadOp<'a>)) -> bool {
    fn varint(b: &[u8], at: &mut usize) -> Option<usize> {
        let mut v = 0usize;
        for shift in (0..64).step_by(7) {
            let x = *b.get(*at)?;
            *at += 1;
            v |= usize::from(x & 0x7F) << shift;
            if x < 0x80 {
                return Some(v);
            }
        }
        None
    }
    fn slice<'a>(b: &'a [u8], at: &mut usize) -> Option<&'a [u8]> {
        let n = varint(b, at)?;
        let s = b.get(*at..*at + n)?;
        *at += n;
        Some(s)
    }
    let mut at = 1usize;
    if data.first() != Some(&1) {
        return false;
    }
    while at < data.len() {
        let code = data[at];
        at += 1;
        let ok = (|| -> Option<PayloadOp<'a>> {
            Some(match code {
                1 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    let k = slice(data, &mut at)?;
                    let v = slice(data, &mut at)?;
                    PayloadOp::Put(cf, k, v)
                }
                2 => {
                    at += 1;
                    slice(data, &mut at)?;
                    PayloadOp::Other
                }
                3 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    let s = slice(data, &mut at)?;
                    let e = slice(data, &mut at)?;
                    PayloadOp::DeleteRange(cf, s, e)
                }
                4 => {
                    slice(data, &mut at)?;
                    PayloadOp::Other
                }
                _ => return None,
            })
        })();
        match ok {
            Some(op) => f(op),
            None => return false,
        }
    }
    true
}

impl Dispatcher {
    fn new(eng: sprig_engine::Engine) -> Self {
        Self {
            eng,
            units: Mutex::new(HashMap::new()),
            progress: Condvar::new(),
            gone: Mutex::new(Vec::new()),
        }
    }

    /// Registers what an index manager does when this node's replica of a
    /// unit leaves it: drop its indexes of the unit, files included.
    pub(crate) fn on_unit_gone(&self, f: GoneListener) {
        lock(&self.gone).push(f);
    }

    /// This node's replica of `unit` left it (the engine's
    /// [`ApplyObserver::forgotten`]): every manager drops its indexes of the
    /// unit, then any index of it still registered stops. Runs on the
    /// replica's drop, before a new replica of the unit can start here.
    fn unit_gone(&self, unit: UnitId) {
        let listeners = lock(&self.gone).clone();
        for f in &listeners {
            f(unit);
        }
        let left: Vec<Arc<Handle>> = lock(&self.units)
            .get_mut(&unit)
            .map(|us| std::mem::take(&mut us.handles))
            .unwrap_or_default();
        for h in &left {
            tracing::info!(index = %h.name, unit = unit.0, "apply-time index: its unit's replica left this node; stopped");
            self.drop_index_and_wait(h, GONE_WAIT);
        }
    }

    /// The engine.
    pub(crate) fn engine(&self) -> &sprig_engine::Engine {
        &self.eng
    }

    fn dispatch(&self, unit: UnitId, entries: &[LogEntry]) {
        let Some(last) = entries.last().map(|e| e.index) else {
            return;
        };
        let mut units = lock(&self.units);
        let us = units.entry(unit).or_default();
        if !us.handles.is_empty() {
            let data = Cf::Data.code();
            for e in entries {
                let mut op = 0u64;
                walk_payload(&e.data, |o| {
                    op += 1;
                    match o {
                        PayloadOp::Put(cf, key, value) if cf == data => {
                            if key.len() < keys::PREFIX_LEN + keys::VERSION_LEN
                                || keys::is_unversioned(key)
                            {
                                return;
                            }
                            let Some((logical, _)) = keys::split_version(key) else {
                                return;
                            };
                            let head = &logical[..keys::PREFIX_LEN];
                            for h in &us.handles {
                                if h.prefix != head || e.index <= h.start {
                                    continue;
                                }
                                let k = logical[keys::PREFIX_LEN..].to_vec();
                                match value.split_first() {
                                    Some((&keys::value::PUT, row)) => h.send(Msg::Put(
                                        k,
                                        Bytes::copy_from_slice(row),
                                        seq_of(e.index, op),
                                    )),
                                    _ => h.send(Msg::Del(k)),
                                }
                            }
                        }
                        PayloadOp::DeleteRange(cf, s, end) if cf == data => {
                            for h in &us.handles {
                                if e.index <= h.start {
                                    continue;
                                }
                                let hi = keys::prefix_end(&h.prefix);
                                let covers = s <= h.prefix.as_slice()
                                    && hi.as_deref().is_none_or(|hi| end >= hi);
                                if covers {
                                    h.send(Msg::Clear);
                                }
                            }
                        }
                        _ => {}
                    }
                });
            }
            let now = Instant::now();
            let due = us
                .last_mark
                .is_none_or(|t| now.duration_since(t) >= MARK_EVERY);
            for h in &us.handles {
                if due || h.wanted.load(Ordering::Acquire) > h.marked.load(Ordering::Acquire) {
                    h.marked.store(last, Ordering::Release);
                    h.send(Msg::Mark(last));
                }
            }
            if due {
                us.last_mark = Some(now);
            }
        }
        us.dispatched = us.dispatched.max(last);
        drop(units);
        self.progress.notify_all();
    }

    /// Waits until every change of `h`'s unit up to `target` was handed to
    /// it, then queues a flush behind them.
    ///
    /// An entry with no payload (a new leader's first entry, a membership
    /// change) never reaches the observers, so after a restart or an
    /// election the unit's target can sit above the last entry dispatched
    /// until the next write: every reader then waited out its timeout
    /// (39826 for minutes after a `kill -9`, SE936). Once the unit's log is
    /// applied up to `target`, every entry at or below it was handed over
    /// (the observers run inside the apply, before the applied index
    /// moves), so the ones above the last dispatched carried no changes:
    /// the flush covers `target`.
    fn flush_after(&self, h: &Handle, target: u64, until: Instant) -> Result<()> {
        let mut units = lock(&self.units);
        loop {
            let d = units.get(&h.unit).map_or(0, |u| u.dispatched);
            if d >= target {
                h.send(Msg::Flush(d));
                return Ok(());
            }
            if self.eng.consensus().applied_index(h.unit) >= target {
                if let Some(us) = units.get_mut(&h.unit) {
                    us.dispatched = us.dispatched.max(target);
                }
                h.send(Msg::Flush(target));
                return Ok(());
            }
            let now = Instant::now();
            if now >= until {
                return Err(timed_out());
            }
            // The applied index moves without a dispatch for entries with
            // no payload: look again soon.
            units = self
                .progress
                .wait_timeout(units, (until - now).min(APPLIED_POLL))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// The unit's latest commit a reader may see now: what an index must
    /// cover for `latest` freshness.
    pub(crate) fn target(&self, unit: UnitId) -> u64 {
        self.eng.consensus().proposed_index(unit)
    }

    /// Registers an index of `prefix`'s rows on `unit`. `from`: the last
    /// entry its files already hold (`None`: none; it is built from the
    /// table's rows first). Returns its handle; its worker runs until
    /// [`Dispatcher::drop_index`].
    pub(crate) fn register(
        self: &Arc<Self>,
        name: String,
        unit: UnitId,
        prefix: Vec<u8>,
        store: Arc<dyn IndexStore>,
        from: Option<u64>,
    ) -> Arc<Handle> {
        let (tx, rx) = mpsc::channel();
        let mut units = lock(&self.units);
        let us = units.entry(unit).or_default();
        // A new index: the rows it reads hold every entry handed over so
        // far; the queue holds every later one.
        let start = match from {
            Some(f) => f,
            None => us.dispatched.max(self.eng.last_applied_of(unit)),
        };
        let h = Arc::new(Handle {
            name,
            unit,
            prefix,
            start,
            tx: Mutex::new(tx),
            state: Mutex::new(State {
                phase: if from.is_some() {
                    Phase::Ready
                } else {
                    Phase::Building
                },
                committed: from.unwrap_or(0),
                built: 0,
                build_started: None,
                failed_at: None,
            }),
            changed: Condvar::new(),
            wanted: AtomicU64::new(0),
            marked: AtomicU64::new(0),
            worker: Mutex::new(None),
        });
        us.handles.push(Arc::clone(&h));
        drop(units);
        // The log keeps what the index may still need.
        if let Err(e) = self.eng.set_log_floors(&h.name, &[(unit, start)]) {
            tracing::warn!(index = %h.name, error = %e, "apply-time index: its log floor wasn't set");
        }
        let worker = Worker {
            d: Arc::downgrade(self),
            h: Arc::clone(&h),
            store,
            build: from.is_none(),
        };
        let spawned = std::thread::Builder::new()
            .name(format!("sprig-ai-{}", h.unit.0))
            .spawn(move || worker.run(&rx));
        match spawned {
            Ok(j) => *lock(&h.worker) = Some(j),
            Err(e) => {
                let mut st = lock(&h.state);
                st.phase = Phase::Failed(format!("no worker thread: {e}"));
                st.failed_at = Some(Instant::now());
                note_failed(1);
            }
        }
        h
    }

    /// Stops `h`'s worker and forgets the index; its floor goes. The
    /// caller removes its files.
    pub(crate) fn drop_index(&self, h: &Arc<Handle>) {
        {
            let mut units = lock(&self.units);
            if let Some(us) = units.get_mut(&h.unit) {
                us.handles.retain(|x| !Arc::ptr_eq(x, h));
            }
        }
        h.send(Msg::Stop);
        {
            let mut st = lock(&h.state);
            if matches!(st.phase, Phase::Failed(_)) {
                note_failed(-1);
            } else {
                // Dropped while sound (its table or key went): its record of
                // failures in a row goes too. A failed one being replaced
                // keeps it, so its rebuilds back off.
                failures().remove(lineage(&h.name));
            }
            st.phase = Phase::Stopped;
        }
        h.changed.notify_all();
        if let Err(e) = self.eng.clear_log_floor(&h.name) {
            tracing::warn!(index = %h.name, error = %e, "apply-time index: its log floor wasn't cleared");
        }
    }

    /// [`Dispatcher::drop_index`], then waits up to `wait` for the worker to
    /// end, so that it writes no file and raises no floor after this returns
    /// (its unit left this node; the caller removes the files next). The
    /// floor is cleared again once the worker ended.
    pub(crate) fn drop_index_and_wait(&self, h: &Arc<Handle>, wait: Duration) {
        self.drop_index(h);
        let worker = lock(&h.worker).take();
        if let Some(j) = worker {
            let until = Instant::now() + wait;
            while !j.is_finished() && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(5));
            }
            if j.is_finished() {
                let _ = j.join();
            } else {
                tracing::warn!(index = %h.name, "apply-time index: a departed unit's worker didn't stop in time; its files go anyway");
            }
        }
        if let Err(e) = self.eng.clear_log_floor(&h.name) {
            tracing::warn!(index = %h.name, error = %e, "apply-time index: its log floor wasn't cleared");
        }
    }

    /// Stops `h`'s worker and waits for it, keeping its floor and files
    /// (tests; a process that stops simply exits).
    #[cfg(test)]
    pub(crate) fn stop(&self, h: &Arc<Handle>) {
        {
            let mut units = lock(&self.units);
            if let Some(us) = units.get_mut(&h.unit) {
                us.handles.retain(|x| !Arc::ptr_eq(x, h));
            }
        }
        h.send(Msg::Stop);
        if let Some(j) = lock(&h.worker).take() {
            let _ = j.join();
        }
    }

    /// `unit` took a snapshot up to `index`: every index of it is built
    /// again from its rows (the entries the snapshot covers never came
    /// through the log).
    pub(crate) fn reset_unit(&self, unit: UnitId, index: u64) {
        let mut units = lock(&self.units);
        let us = units.entry(unit).or_default();
        for h in &us.handles {
            tracing::info!(index = %h.name, at = index, "apply-time index: its unit took a snapshot; built again");
            h.send(Msg::Reset(index));
        }
        us.dispatched = us.dispatched.max(index);
        drop(units);
        self.progress.notify_all();
    }

    /// Stops handing changes to `h` (its worker ended).
    fn forget(&self, h: &Handle) {
        let mut units = lock(&self.units);
        if let Some(us) = units.get_mut(&h.unit) {
            us.handles.retain(|x| !std::ptr::eq(Arc::as_ptr(x), h));
        }
    }

    /// Records where the observer started on each unit.
    fn note_tops(&self, tops: &[(UnitId, u64)]) {
        let mut units = lock(&self.units);
        for (u, top) in tops {
            let us = units.entry(*u).or_default();
            us.dispatched = us.dispatched.max(*top);
        }
    }
}

struct Observer(Weak<Dispatcher>);

impl ApplyObserver for Observer {
    fn applied(&self, unit: UnitId, entries: &[LogEntry]) {
        if let Some(d) = self.0.upgrade() {
            d.dispatch(unit, entries);
        }
    }

    fn ingested(&self, unit: UnitId, index: u64) {
        if let Some(d) = self.0.upgrade() {
            d.reset_unit(unit, index);
        }
    }

    fn forgotten(&self, unit: UnitId) {
        if let Some(d) = self.0.upgrade() {
            d.unit_gone(unit);
        }
    }
}

static DISPATCHER: OnceLock<Arc<Dispatcher>> = OnceLock::new();

/// A dispatcher on `eng`, observing its applies: `recover` registers the
/// indexes on disk and says, per unit, the lowest entry they hold; the
/// observer replays each unit from there.
///
/// # Errors
/// The log no longer holds an entry the indexes need.
pub(crate) fn attach(
    eng: &sprig_engine::Engine,
    recover: impl FnOnce(&Arc<Dispatcher>) -> Vec<(UnitId, u64)>,
) -> Result<Arc<Dispatcher>> {
    let d = Arc::new(Dispatcher::new(eng.clone()));
    let lows = recover(&d);
    // Every unit the log knows, from where the indexes need it (or its
    // applied index): the observer then knows exactly what it was handed.
    let mut from: HashMap<UnitId, u64> = eng.units().into_iter().collect();
    for (u, low) in lows {
        let f = from.entry(u).or_insert(low);
        *f = (*f).min(low);
    }
    let from: Vec<(UnitId, u64)> = from.into_iter().collect();
    let tops = eng.observe_units(Arc::new(Observer(Arc::downgrade(&d))), &from)?;
    d.note_tops(&tops);
    Ok(d)
}

/// [`attach`] for the node's engine, once per process
/// (later calls give the same one).
///
/// # Errors
/// As [`attach`].
pub(crate) fn start(
    eng: &sprig_engine::Engine,
    recover: impl FnOnce(&Arc<Dispatcher>) -> Vec<(UnitId, u64)>,
) -> Result<&'static Arc<Dispatcher>> {
    if let Some(d) = DISPATCHER.get() {
        return Ok(d);
    }
    let d = attach(eng, recover)?;
    let _ = DISPATCHER.set(d);
    DISPATCHER
        .get()
        .ok_or_else(|| SprigError::internal("apply-time indexes: no dispatcher"))
}

struct Worker {
    d: Weak<Dispatcher>,
    h: Arc<Handle>,
    store: Arc<dyn IndexStore>,
    build: bool,
}

impl Worker {
    fn set(&self, f: impl FnOnce(&mut State)) {
        f(&mut lock(&self.h.state));
        self.h.changed.notify_all();
    }

    /// The index failed: it takes no more changes, holds no log floor (the
    /// unit's log trims as if it weren't there) and gives back its memory;
    /// its users answer exactly or with the index's error until it is
    /// built again from a fresh read of the rows, at most every
    /// [`RETRY_FAILED`].
    fn fail(&self, e: &SprigError) {
        if e.code() == Some(SprigCode::MemoryLimit) {
            tracing::info!(index = %self.h.name, error = %e, "apply-time index shed for memory; it comes back when the node has room");
        } else {
            tracing::error!(index = %self.h.name, error = %e, "apply-time index failed; it is built again from its rows within a minute of its next use");
        }
        if let Some(d) = self.d.upgrade() {
            d.forget(&self.h);
            if let Err(e) = d.eng.clear_log_floor(&self.h.name) {
                tracing::warn!(index = %self.h.name, error = %e, "apply-time index: a failed index's log floor wasn't cleared");
            }
        }
        // Failed first, then released: a search that checks the phase never
        // finds a released (empty) index ready.
        let mut newly = false;
        self.set(|s| {
            newly = !matches!(s.phase, Phase::Failed(_) | Phase::Stopped);
            if newly {
                s.phase = Phase::Failed(e.message.clone());
                s.failed_at = Some(Instant::now());
            }
        });
        self.store.release();
        if newly {
            note_failed(1);
            // A shed for memory isn't a failure of the index: it comes back
            // when the node has room, without backing off.
            if e.code() != Some(SprigCode::MemoryLimit) {
                *failures()
                    .entry(lineage(&self.h.name).to_owned())
                    .or_insert(0) += 1;
            }
        }
    }

    /// Writes every row of the table as a fresh read finds it.
    fn build_rows(&self) -> Result<u64> {
        let Some(d) = self.d.upgrade() else {
            return Ok(0);
        };
        let hi = keys::prefix_end(&self.h.prefix).unwrap_or_else(|| vec![0xFF; 20]);
        let mut lo = self.h.prefix.clone();
        let mut n = 0u64;
        loop {
            let mut tx = Tx::begin(&d.eng, TxnOptions::default())?;
            let batch = tx.scan(&lo, &hi, false, BUILD_BATCH)?;
            drop(tx);
            for (k, v) in &batch {
                n += 1;
                self.store.upsert(&k[keys::PREFIX_LEN..], v, n)?;
                if n.is_multiple_of(BUILD_FLUSH_ROWS) {
                    self.store.flush_build()?;
                }
            }
            // Progress for the readers' "being built" answers.
            lock(&self.h.state).built = n;
            match batch.last() {
                Some((k, _)) if batch.len() == BUILD_BATCH => {
                    lo = keys::prefix_end(k).unwrap_or_else(|| hi.clone());
                }
                _ => break,
            }
        }
        Ok(n)
    }

    /// Raises the log floor to what the files cover once the index covers
    /// `applied`.
    fn floor(&self, applied: u64) {
        let applied = self.store.durable(applied);
        if let Some(d) = self.d.upgrade()
            && let Err(e) = d
                .eng
                .set_log_floors(&self.h.name, &[(self.h.unit, applied)])
        {
            tracing::warn!(index = %self.h.name, error = %e, "apply-time index: its log floor wasn't raised");
        }
    }

    /// Commits the files as covering `applied`.
    fn commit(&self, applied: u64) -> Result<()> {
        self.store.commit(applied)?;
        // Readable first; the files (and the floor) may follow later.
        self.set(|s| s.committed = s.committed.max(applied));
        self.floor(applied);
        Ok(())
    }

    /// Reads every row and commits them as covering `seen`, in one of the
    /// node's build slots.
    fn build(&self, seen: u64) -> Result<()> {
        let Some(_slot) = BuildSlot::take(&self.h) else {
            return Ok(());
        };
        self.set(|s| {
            s.built = 0;
            s.build_started = Some(Instant::now());
        });
        let n = self.build_rows()?;
        self.set(|s| s.built = n);
        self.commit(seen)
    }

    fn run(self, rx: &Receiver<Msg>) {
        let mut seen = self.h.start;
        if self.build {
            if let Err(e) = self.build(seen) {
                self.fail(&e);
                return;
            }
            if lock(&self.h.state).phase == Phase::Stopped {
                return;
            }
            self.set(|s| s.phase = Phase::Ready);
            failures().remove(lineage(&self.h.name));
        }
        // Row changes since the last commit, and when the first came.
        let mut pending = 0u64;
        let mut first: Option<Instant> = None;
        // When the floor last moved without a commit.
        let mut floored = Instant::now();
        loop {
            let wait = first.map_or(FLOOR_EVERY, |t| COMMIT_EVERY.saturating_sub(t.elapsed()));
            let m = match rx.recv_timeout(wait) {
                Ok(m) => Some(m),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return,
            };
            let mut flush = false;
            let r = match m {
                Some(Msg::Put(k, v, seq)) => self.store.upsert(&k, &v, seq).map(|()| 1),
                Some(Msg::Del(k)) => self.store.delete(&k).map(|()| 1),
                Some(Msg::Clear) => self.store.clear().map(|()| 1),
                Some(Msg::Mark(i)) => {
                    seen = seen.max(i);
                    Ok(0)
                }
                Some(Msg::Flush(i)) => {
                    seen = seen.max(i);
                    flush = true;
                    Ok(0)
                }
                Some(Msg::Reset(i)) => {
                    // A snapshot replaced the unit's rows: start over from
                    // them (searches meanwhile are exact, or wait).
                    seen = seen.max(i);
                    self.set(|s| s.phase = Phase::Building);
                    let r = self.store.clear().and_then(|()| self.build(seen));
                    if r.is_ok() {
                        self.set(|s| {
                            if s.phase == Phase::Building {
                                s.phase = Phase::Ready;
                            }
                        });
                        pending = 0;
                        first = None;
                    }
                    r.map(|()| 0)
                }
                Some(Msg::Fail(why)) => Err(SprigError::internal(why)),
                Some(Msg::Stop) => return,
                None => Ok(0),
            };
            match r {
                Ok(n) => {
                    if n > 0 {
                        pending += n;
                        first.get_or_insert_with(Instant::now);
                    }
                }
                Err(e) => {
                    self.fail(&e);
                    return;
                }
            }
            let due = flush
                || pending >= COMMIT_PENDING
                || first.is_some_and(|t| t.elapsed() >= COMMIT_EVERY);
            if !due {
                continue;
            }
            if pending > 0 {
                if let Err(e) = self.commit(seen) {
                    self.fail(&e);
                    return;
                }
                pending = 0;
                first = None;
                floored = Instant::now();
            } else if seen > self.h.committed() {
                // Nothing of this index changed since its last commit: its
                // files already cover `seen`. The floor follows now and
                // then (a restart replays from the higher of the files'
                // position and the floor).
                if flush || floored.elapsed() >= FLOOR_EVERY {
                    self.floor(seen);
                    floored = Instant::now();
                }
                self.set(|s| s.committed = s.committed.max(seen));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ages_order_log_changes_after_built_rows() {
        assert!(seq_of(1, 0) > 1_000_000_000);
        assert!(seq_of(2, 0) > seq_of(1, 5));
        assert!(seq_of(1, 6) > seq_of(1, 5));
    }

    #[test]
    fn payload_walk_sees_puts_and_range_deletes() {
        let mut p = sprig_engine::log::payload::Payload::new();
        p.put(Cf::Data, b"k1", b"v1");
        p.delete(Cf::Data, b"k2");
        p.delete_range(Cf::Data, b"a", b"z");
        p.note(b"note");
        let data = p.into_bytes();
        let mut seen = Vec::new();
        assert!(walk_payload(&data, |o| seen.push(match o {
            PayloadOp::Put(_, k, v) => format!("put {k:?} {v:?}"),
            PayloadOp::DeleteRange(_, s, e) => format!("range {s:?} {e:?}"),
            PayloadOp::Other => "other".into(),
        })));
        assert_eq!(seen.len(), 4);
        assert!(seen[0].starts_with("put"));
        assert!(seen[2].starts_with("range"));
    }
}
