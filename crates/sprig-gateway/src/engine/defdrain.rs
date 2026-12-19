//! Draining older table definitions (SE2535): a gateway acknowledges a
//! tenant's catalog version only once the statements and transactions
//! that use an older definition of one of its tables here have finished,
//! and a transaction that used a definition older than the one the
//! gateway acknowledged can't commit.
//!
//! ```text
//! publication request for tenant t (mongo::publish::Publisher::on_request):
//!   load t's catalog
//!   drain: wait until no statement or transaction here uses a table
//!     definition older than the loaded one (Engine::drain_older), for at
//!     most ddl.definition_drain_ms
//!   note the loaded versions: commits that used an older definition fail
//!     their check from now on; wait for the commits that passed it before
//!   NOTE_WAIT later, those still short of their commit point are doomed:
//!     they fail at it (1412); wait only for those past it
//!   acknowledge
//! commit of a transaction that wrote (store::Tx::finish):
//!   it used a table under a definition older than the one noted, or the
//!   gateway's lease lapsed and t's catalog wasn't reloaded since: 1412
//!   else it is counted until it is durable (Committing)
//!   just before its commit point, in the engine (gate): doomed, 1412
//!     (a commit across nodes aborts its prepares); else counted as past
//!     it until it is durable
//! ```
//!
//! So no gateway holds a transaction of an older definition that can still
//! commit once a change goes past the barrier (`ddl_barrier`): at most two
//! adjacent definitions are in use (LLD 08). Without the drain a
//! transaction on another gateway that wrote a table before `ADD UNIQUE`
//! and committed after its build left index entries missing (IMPOSSIBLE
//! row 7).
//!
//! Every commit that passes the check is counted where a note sees it
//! (SE2630). A note merges its versions into `newest`, bumps the
//! tenant's epoch and waits until the counter of the epoch before is 0. A
//! commit increments the counter of the epoch it read, then reads the
//! epoch again (retrying on a change), then reads `newest`; all `SeqCst`. So
//! either its second epoch read comes before the note's bump in the single
//! order, and the note's read of the counter, which follows the bump, sees
//! the increment; or it reads the bumped epoch, which happens after the
//! note's merge, and its read of `newest` sees the newer version (1412).
//! The tenant's entry is made by whichever comes first, the commit or the
//! note, under one lock, also in a process that noted nothing yet and has
//! no publisher (tools, tests, a gateway's first moments): there is no
//! path around the entry, so every wait of a note is on an entry's
//! counters, under its bound.
//!
//! The doom (SE2631) is the same pattern once more. At its bound the note
//! raises `doomed` past the epoch before its bump, then reads the counter
//! of commits past their gate (`passed`) of that epoch's parity; a commit
//! at its gate (the engine's `set_commit_gate`, on the committing thread,
//! reached through [`GATE`], see [`Gating`]) increments that counter, then
//! reads `doomed`.
//! Either it sees the doom and refuses (undoing its increment), or its
//! increment precedes the note's read and the note waits for it. A doomed
//! commit not yet at its gate is no longer waited for: it can't commit.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use sprig_catalog::TenantCatalog;
use sprig_common::Result;
use sprig_common::ids::TenantId;
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use super::Engine;

/// `ddl.definition_drain_ms`: how long a gateway waits for the statements
/// and transactions using a table's older definition before it
/// acknowledges the newer one (SE2535).
pub(crate) static DEFINITION_DRAIN_MS: Setting<u64> = Setting {
    key: "ddl.definition_drain_ms",
    default: 2_000,
    scopes: Scopes::TREE,
    hard: HardBounds::range(0, 60_000),
    apply: Apply::Live,
    operator_only: false,
    owner: 21,
    doc: "How long each gateway waits for its open statements and transactions on a table's older definition before it acknowledges a definition change; past it, those transactions end with 1412 at COMMIT",
};
sprig_settings::register!(DEFINITION_DRAIN_MS);

/// How long, past the drain, a gateway's note waits for the commits that
/// passed their check before it; then those short of their commit point
/// are doomed (SE2631). The drain's bound plus this stays inside the
/// barrier's timeout, max(5 s, drain + 3 s), with 2 s left for the
/// commits past their point, the request, the catalog's load and the
/// acknowledgement's write.
pub(crate) const NOTE_WAIT: Duration = Duration::from_secs(1);

/// What one engine noted of one tenant's definitions, and its commits in
/// flight.
#[derive(Default)]
struct Defs {
    /// The newest catalog version of each table (object) noted: commits
    /// under an older one fail their check.
    newest: RwLock<HashMap<u32, u64>>,
    /// The versions of the notes whose wait has ended: no commit under an
    /// older definition is in flight any more, so the users of one are
    /// doomed (their commits fail).
    settled: RwLock<HashMap<u32, u64>>,
    /// Counts the notes; its parity picks the counter of `active` a
    /// commit enters.
    epoch: AtomicU64,
    /// Commits that passed their check and haven't finished, by the
    /// parity of the epoch they entered in.
    active: [AtomicUsize; 2],
    /// Of those, the ones past their gate (just before the commit point).
    passed: [AtomicUsize; 2],
    /// Commits that entered at an epoch below this and haven't passed
    /// their gate are doomed: they fail at it (SE2631).
    doomed: AtomicU64,
    /// One note's wait at a time: a counter is back at 0 before its parity
    /// is used again.
    one: tokio::sync::Mutex<()>,
}

impl Defs {
    fn newer(&self, object: u32, version: u64) -> bool {
        self.newest
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&object)
            .is_some_and(|n| *n > version)
    }
}

/// Max-merges `from` into `into`.
fn merge(into: &RwLock<HashMap<u32, u64>>, from: &HashMap<u32, u64>) {
    let mut m = into.write().unwrap_or_else(PoisonError::into_inner);
    for (o, v) in from {
        let e = m.entry(*o).or_insert(0);
        *e = (*e).max(*v);
    }
}

/// Per (engine address, tenant).
type Noted = HashMap<(usize, u64), Arc<Defs>>;

static DEFS: LazyLock<RwLock<Noted>> = LazyLock::new(RwLock::default);

/// Something was noted in this process: commits check from then on.
static ANY: AtomicBool = AtomicBool::new(false);

fn defs(eng: usize, tenant: u64) -> Option<Arc<Defs>> {
    DEFS.read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&(eng, tenant))
        .cloned()
}

/// The tenant's entry, made when it is absent (by a commit's check or a
/// note, whichever comes first: the same entry for both).
fn defs_or_new(eng: usize, tenant: u64) -> Arc<Defs> {
    if let Some(d) = defs(eng, tenant) {
        return d;
    }
    Arc::clone(
        DEFS.write()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((eng, tenant))
            .or_default(),
    )
}

/// The catalog version of table `object` of `tenant` up to which this
/// engine's notes have ended their wait: a statement or transaction on an
/// older definition can't commit (its commit fails with 1412), so a drain
/// or a change on this node needn't wait for it.
pub(crate) fn settled(eng: usize, tenant: u64, object: u32) -> Option<u64> {
    if !ANY.load(Ordering::SeqCst) {
        return None;
    }
    defs(eng, tenant)?
        .settled
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&object)
        .copied()
}

/// Forgets what was noted for the engine at `eng`.
pub(crate) fn forget(eng: usize) {
    DEFS.write()
        .unwrap_or_else(PoisonError::into_inner)
        .retain(|(e, _), _| *e != eng);
}

/// A commit that passed its check: a note waits until it is dropped.
/// Counted in the tenant's entry, in the counter of the epoch's parity;
/// with whether it passed its gate.
pub(crate) struct Committing(Gated);

/// A commit counted in a tenant's entry, as its gate sees it.
#[derive(Clone)]
struct Gated {
    defs: Arc<Defs>,
    epoch: u64,
    /// [`REACHING`], [`PASSED`] (counted in `passed` too) or [`REFUSED`].
    state: Arc<AtomicU8>,
}

/// Not at its gate yet.
const REACHING: u8 = 0;
/// Past its gate: past its commit point, or failed after it.
const PASSED: u8 = 1;
/// Refused at its gate (doomed).
const REFUSED: u8 = 2;

impl Gated {
    fn slot(&self) -> usize {
        usize::from(self.epoch % 2 == 1)
    }
}

impl Committing {
    fn enter(defs: Arc<Defs>) -> Self {
        loop {
            let e = defs.epoch.load(Ordering::SeqCst);
            let slot = usize::from(e % 2 == 1);
            defs.active[slot].fetch_add(1, Ordering::SeqCst);
            if defs.epoch.load(Ordering::SeqCst) == e {
                return Self(Gated {
                    defs,
                    epoch: e,
                    state: Arc::new(AtomicU8::new(REACHING)),
                });
            }
            defs.active[slot].fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Drop for Committing {
    fn drop(&mut self) {
        let g = &self.0;
        if g.state.load(Ordering::SeqCst) == PASSED {
            g.defs.passed[g.slot()].fetch_sub(1, Ordering::SeqCst);
        }
        g.defs.active[g.slot()].fetch_sub(1, Ordering::SeqCst);
    }
}

thread_local! {
    /// The commits of the transaction (by engine transaction id) whose
    /// commit call runs on this thread now ([`Gating::around`]): its gate
    /// meets them there (SE2631).
    static GATE: RefCell<(Option<u64>, Vec<Gated>)> = const { RefCell::new((None, Vec::new())) };
}

/// What a commit's gate needs of the guards its check returned: built
/// with [`gating`], it is handed to the gate through [`GATE`] for exactly
/// the length of the commit call ([`Gating::around`]), which is
/// synchronous: the engine runs the gate inside that call, on the same
/// thread (a commit's calls to other nodes block that thread, they don't
/// leave it). So no await can come between them, and no other
/// transaction's commit on the thread can meet these guards.
///
/// The key it is handed over under is the id of the engine transaction
/// the call commits, read from it at the call (`Txn::id`, the `id` field
/// `Txn::commit` passes to the engine's commit and so to its gate): the
/// same value on both sides, never one derived elsewhere.
#[derive(Default)]
pub(crate) struct Gating {
    gated: Vec<Gated>,
}

/// The [`Gating`] for `guards`, which [`check`] returned.
pub(crate) fn gating<'a>(guards: impl IntoIterator<Item = &'a Committing>) -> Gating {
    Gating {
        gated: guards.into_iter().map(|c| c.0.clone()).collect(),
    }
}

impl Gating {
    /// Runs `commit`, the commit call of engine transaction `txn` (its
    /// `Txn::id`, read at the call), with its guards where its gate meets
    /// them. See [`Gating::enter`] and [`Gating::leave`].
    ///
    /// # Errors
    /// `commit`'s.
    pub(crate) fn around<T>(&self, txn: u64, commit: impl FnOnce() -> Result<T>) -> Result<T> {
        struct Leave<'a>(&'a Gating, u64, bool);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                self.0.leave(self.1, self.2);
            }
        }
        self.enter(txn);
        let mut l = Leave(self, txn, false);
        let r = commit();
        l.2 = r.is_ok();
        r
    }

    /// Hands the guards to the gate under `txn`, the id of the engine
    /// transaction about to be committed: call right before its commit
    /// call, on its thread, and [`Gating::leave`] right after it.
    pub(crate) fn enter(&self, txn: u64) {
        if self.gated.is_empty() {
            return;
        }
        GATE.with(|g| {
            let mut g = g.borrow_mut();
            if g.0 != Some(txn) {
                g.0 = Some(txn);
                g.1.clear();
            }
            g.1.extend(self.gated.iter().cloned());
        });
    }

    /// Takes the guards back from the gate, whatever the commit's outcome
    /// (a stale entry can't stay for a later transaction). A commit that
    /// `committed` without its gate meeting its guards means an engine
    /// path skipped the gate: a bug that the engine's per-path tests rule
    /// out for today's paths (`txn::participant` tests, SE2631). In debug
    /// builds it panics; in release it is logged and counted, and the
    /// guards count as past their point from then on (a note waits for
    /// them), which can't undo a doom that came during the call.
    pub(crate) fn leave(&self, txn: u64, committed: bool) {
        let missed = self.take_back(txn, committed);
        if missed > 0 {
            metrics::counter!("sprig_ddl_definition_gate_missed_total").increment(1);
            tracing::error!(
                txn,
                missed,
                "a commit reached its commit point without passing its definition gate; counted as past it from now on"
            );
        }
        debug_assert!(
            missed == 0,
            "transaction {txn} committed without its definition gate meeting its guards (SE2631)"
        );
    }

    /// [`Gating::leave`] without its report: how many guards the gate
    /// missed.
    fn take_back(&self, txn: u64, committed: bool) -> usize {
        if self.gated.is_empty() {
            return 0;
        }
        GATE.with(|g| {
            let mut g = g.borrow_mut();
            if g.0 == Some(txn) {
                g.0 = None;
                g.1.clear();
            }
        });
        if !committed {
            return 0;
        }
        let mut missed = 0;
        for x in &self.gated {
            if x.state
                .compare_exchange(REACHING, PASSED, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                x.defs.passed[x.slot()].fetch_add(1, Ordering::SeqCst);
                missed += 1;
            }
        }
        missed
    }
}

/// The engine's commit gate (`TxnShared::set_commit_gate`), just before
/// the commit point of transaction `txn`, on its committing thread: a
/// commit whose guards [`Gating::around`] handed over and that a note
/// doomed meanwhile fails (1412); else they count as past its point until
/// they drop. A commit with none here (it checked no definitions: a
/// read-only or bookkeeping transaction, an `XA COMMIT`, another node's
/// share) passes untouched.
///
/// # Errors
/// 1412 when doomed.
pub(crate) fn gate(txn: u64) -> Result<()> {
    GATE.with(|g| {
        let mut g = g.borrow_mut();
        if g.0 != Some(txn) {
            return Ok(());
        }
        g.0 = None;
        if g.1.is_empty() {
            return Ok(());
        }
        if let Some(d) = test_commit_delay() {
            // Off the runtime's worker, as a slow call to another node is
            // (`unit_peer::blocking`).
            let wait = || std::thread::sleep(d);
            match tokio::runtime::Handle::try_current() {
                Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                    crate::offload::block_in_place(wait);
                }
                _ => wait(),
            }
        }
        for x in &g.1 {
            x.defs.passed[x.slot()].fetch_add(1, Ordering::SeqCst);
        }
        let doomed =
            g.1.iter()
                .any(|x| x.defs.doomed.load(Ordering::SeqCst) > x.epoch);
        for x in &g.1 {
            if doomed {
                x.defs.passed[x.slot()].fetch_sub(1, Ordering::SeqCst);
                x.state.store(REFUSED, Ordering::SeqCst);
            } else {
                x.state.store(PASSED, Ordering::SeqCst);
            }
        }
        g.1.clear();
        if doomed {
            metrics::counter!("sprig_ddl_definition_doomed_total").increment(1);
            return Err(super::ddl::definition_changed());
        }
        Ok(())
    })
}

/// The check before the commit of a transaction of the engine at `eng`
/// that wrote, over the tables it
/// used: (tenant, object, catalog version of the definition used). Keep
/// what it returns until the commit is durable: a note waits for it
/// (SE2630). Run the commit call in [`Gating::around`] of
/// [`gating`] of its guards: its gate counts it as past its commit
/// point, or refuses it if a note doomed it (SE2631).
///
/// # Errors
/// 1412 when one of them was used under a definition older than the one
/// noted, or the gateway's lease lapsed and the tenant's catalog wasn't
/// reloaded since (the gateway may have been fenced while a change went
/// on).
pub(crate) fn check(
    eng: usize,
    uses: impl IntoIterator<Item = (u64, u32, u64)>,
) -> Result<Vec<Committing>> {
    let watching = crate::mongo::publish::watching();
    let mut seen: Vec<(u64, Arc<Defs>)> = Vec::new();
    let mut out = Vec::new();
    for (tenant, object, version) in uses {
        let d = if let Some((_, d)) = seen.iter().find(|(t, _)| *t == tenant) {
            Arc::clone(d)
        } else {
            if watching && crate::mongo::publish::stale(TenantId(tenant)).is_some() {
                return Err(super::ddl::definition_changed());
            }
            let d = defs_or_new(eng, tenant);
            out.push(Committing::enter(Arc::clone(&d)));
            seen.push((tenant, Arc::clone(&d)));
            d
        };
        if d.newer(object, version) {
            return Err(super::ddl::definition_changed());
        }
    }
    Ok(out)
}

/// Notes `newest` (object to catalog version) for `tenant` on the engine
/// at `eng`: transactions that used an older definition fail their commit
/// check as soon as this returns. The commits that passed it before are
/// waited for by the future returned, which keeps the tenant's notes in
/// order: run it to its end (a later note waits for it).
fn note_begin(
    eng: usize,
    tenant: u64,
    newest: &HashMap<u32, u64>,
    doom_after: Option<Duration>,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    let d = defs_or_new(eng, tenant);
    ANY.store(true, Ordering::SeqCst);
    merge(&d.newest, newest);
    let newest = newest.clone();
    async move {
        // A note of versions an earlier note settled already (a repeated
        // publication request) has nothing left to wait for: no commit on
        // an older definition is in flight past that note, and later ones
        // fail their check.
        if covered(&d, &newest) {
            return;
        }
        let _one = d.one.lock().await;
        if covered(&d, &newest) {
            return;
        }
        let e = d.epoch.fetch_add(1, Ordering::SeqCst);
        let slot = usize::from(e % 2 == 1);
        let started = Instant::now();
        let mut said = 0;
        let mut doomed = false;
        loop {
            if !doomed && doom_after.is_some_and(|w| started.elapsed() >= w) {
                // Those short of their commit point fail at it; those past
                // it are waited for (module docs).
                doomed = true;
                d.doomed.fetch_max(e + 1, Ordering::SeqCst);
                let n = d.active[slot].load(Ordering::SeqCst);
                let past = d.passed[slot].load(Ordering::SeqCst);
                if n > 0 {
                    tracing::warn!(
                        tenant,
                        in_flight = n,
                        past_commit_point = past,
                        "commits that passed their definition check before the note are still in flight past its wait: those short of their commit point are doomed (1412)"
                    );
                }
            }
            let busy = if doomed {
                d.passed[slot].load(Ordering::SeqCst) > 0
            } else {
                d.active[slot].load(Ordering::SeqCst) > 0
            };
            if !busy {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            let s = started.elapsed().as_secs() / 5;
            if s > said {
                said = s;
                tracing::warn!(
                    tenant,
                    waited_s = s * 5,
                    "a definition note still waits for commits that passed their check before it"
                );
            }
        }
        merge(&d.settled, &newest);
    }
}

/// Whether every version of `newest` is settled in `d` already.
fn covered(d: &Defs, newest: &HashMap<u32, u64>) -> bool {
    let s = d.settled.read().unwrap_or_else(PoisonError::into_inner);
    newest.iter().all(|(o, v)| s.get(o).is_some_and(|n| n >= v))
}

/// [`note_begin`] run to its end, dooming none.
#[cfg(test)]
pub(crate) async fn note(eng: usize, tenant: u64, newest: &HashMap<u32, u64>) {
    note_begin(eng, tenant, newest, None).await;
}

/// The rest of a note's wait for commits past their commit point, still
/// going [`PAST_WAIT`] after it doomed the others. The gateway
/// acknowledges once it ends.
pub(crate) type Pending = tokio::task::JoinHandle<()>;

/// How long [`settle`] waits, past the note's doom, for commits past their
/// commit point before it hands back the rest of the wait.
const PAST_WAIT: Duration = Duration::from_secs(1);

/// Test hook `SPRIGDB_TEST_COMMIT_DELAY_FILE` (review19's fail-first runs,
/// SE2634), honoured only on test clusters
/// (`SPRIGDB_ENGINE_INSECURE_CLUSTER=true`): while the file exists, the
/// commit of a transaction that wrote and passed its definition check
/// waits the milliseconds the file holds at its gate, just before its
/// commit point (after a commit across nodes sent its prepares), as one
/// slow to prepare would.
pub(crate) fn test_commit_delay() -> Option<Duration> {
    static FILE: LazyLock<Option<String>> = LazyLock::new(|| {
        let f = std::env::var("SPRIGDB_TEST_COMMIT_DELAY_FILE").ok()?;
        let test = std::env::var("SPRIGDB_ENGINE_INSECURE_CLUSTER")
            .is_ok_and(|v| v.eq_ignore_ascii_case("true"));
        if !test {
            tracing::warn!(
                "SPRIGDB_TEST_COMMIT_DELAY_FILE is ignored: it is honoured only on test clusters (SPRIGDB_ENGINE_INSECURE_CLUSTER=true)"
            );
            return None;
        }
        tracing::warn!(file = %f, "commits wait while the delay file exists (SPRIGDB_TEST_COMMIT_DELAY_FILE, test)");
        Some(f)
    });
    let f = FILE.as_deref()?;
    let ms: u64 = std::fs::read_to_string(f).ok()?.trim().parse().ok()?;
    tracing::info!(ms, "a commit waits (SPRIGDB_TEST_COMMIT_DELAY_FILE)");
    Some(Duration::from_millis(ms))
}

/// The catalog version of each of the tenant's engine tables in `cat`.
fn versions(cat: &TenantCatalog) -> HashMap<u32, u64> {
    super::catalog::of(cat).map_or_else(HashMap::new, |ec| {
        ec.tables
            .iter()
            .filter_map(|(o, p)| {
                let d = p.as_ref().as_ref().ok()?;
                Some((u32::try_from(o.0).ok()?, d.version))
            })
            .collect()
    })
}

/// The drain's bound for `tenant` (the barrier gives the gateways this
/// long more before it fences one).
pub(crate) fn bound(tenant: u64) -> Duration {
    Duration::from_millis(
        crate::reader::tenant_value(&DEFINITION_DRAIN_MS, tenant)
            .unwrap_or(DEFINITION_DRAIN_MS.default),
    )
}

/// Drains `tenant`'s older definitions on `e` for at most `bound` (when
/// given), then notes `newest` and waits until the commits that passed
/// their check before the note are done (with `bound`, past
/// [`NOTE_WAIT`] only those past their commit point: the others are
/// doomed). Returns how many statements and transactions still used an
/// older definition when the drain gave up.
#[cfg(test)]
pub(crate) async fn settle_on(
    e: &Engine,
    tenant: u64,
    newest: &HashMap<u32, u64>,
    bound: Option<Duration>,
) -> usize {
    let (left, rest) = settle_within(e, tenant, newest, bound, None).await;
    if let Some(r) = rest {
        let _ = r.await;
    }
    left
}

/// [`settle_on`], waiting for the note for at most `wait` (when given):
/// what is left of it then goes on by itself, and is returned. With
/// `bound` or `wait`, the note dooms past [`NOTE_WAIT`].
pub(crate) async fn settle_within(
    e: &Engine,
    tenant: u64,
    newest: &HashMap<u32, u64>,
    bound: Option<Duration>,
    wait: Option<Duration>,
) -> (usize, Option<Pending>) {
    let left = match bound {
        Some(b) => e.drain_older(tenant, newest, b).await,
        None => 0,
    };
    // Bounded (a drain, or a wait given), it dooms past NOTE_WAIT.
    let doom = (bound.is_some() || wait.is_some()).then_some(NOTE_WAIT);
    let rest = note_begin(e.addr(), tenant, newest, doom);
    let Some(w) = wait else {
        rest.await;
        return (left, None);
    };
    let mut h = tokio::spawn(rest);
    match tokio::time::timeout(w, &mut h).await {
        Ok(_) => (left, None),
        Err(_) => (left, Some(h)),
    }
}

/// After this gateway loaded `tenant`'s catalog `cat` for a publication
/// request (`drain`), or reloaded it after its lease lapsed: drains and
/// notes its definitions on the node's engine, when it is open: past
/// [`NOTE_WAIT`] the commits that passed their check before the note and
/// are short of their commit point are doomed (SE2631). Gives the rest of
/// the note's wait when commits past their point are still in flight
/// [`PAST_WAIT`] later: the acknowledgement waits for it; dropped, it
/// goes on by itself.
pub(crate) async fn settle(tenant: u64, cat: &TenantCatalog, drain: bool) -> Option<Pending> {
    let e = super::engine_if_open()?;
    let newest = versions(cat);
    if newest.is_empty() {
        return None;
    }
    let b = drain.then(|| bound(tenant));
    let started = Instant::now();
    let (left, rest) = settle_within(e, tenant, &newest, b, Some(NOTE_WAIT + PAST_WAIT)).await;
    let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    if left > 0 {
        metrics::counter!("sprig_ddl_definition_drain_left_total").increment(left as u64);
        tracing::warn!(
            tenant,
            version = cat.version,
            left,
            waited_ms,
            "statements and transactions on an older table definition outlived ddl.definition_drain_ms: those that haven't passed their commit check fail it with 1412"
        );
    }
    if rest.is_some() {
        tracing::warn!(
            tenant,
            version = cat.version,
            waited_ms,
            "commits past their commit point on an older definition are still committing: the acknowledgement waits for them"
        );
    }
    rest
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SE2630: a commit checked before anything was noted in a process
    /// without a publisher (`ANY` and the publisher aside: no path skips
    /// the tenant's entry) holds an unbounded note until it is done.
    #[tokio::test]
    async fn a_note_waits_for_a_commit_checked_before_anything_was_noted() {
        let eng = 0x5e26_3000_usize;
        let c = ok(check(eng, [(7, 1, 1)]));
        let (took, ()) = tokio::join!(
            async {
                let started = Instant::now();
                note(eng, 7, &HashMap::from([(1, 2)])).await;
                started.elapsed()
            },
            async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                drop(c);
            }
        );
        forget(eng);
        assert!(
            took >= Duration::from_millis(290),
            "the note returned after {took:?}"
        );
    }

    /// SE2631: past its wait, `settle_within` gives the rest of the note,
    /// which ends once the commit is done; the versions refuse older
    /// commits at once, and count as settled only at the end.
    #[tokio::test]
    async fn a_bounded_note_hands_back_its_rest() {
        let eng = 0x5e26_3001_usize;
        let passed = check(eng, [(8, 1, 1)]);
        let passed = passed.unwrap_or_else(|e| unreachable!("{e:?}"));
        let rest = note_begin(eng, 8, &HashMap::from([(1, 2)]), None);
        let mut h = tokio::spawn(rest);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut h)
                .await
                .is_err(),
            "the note waits for the commit"
        );
        assert!(check(eng, [(8, 1, 1)]).is_err(), "older commits fail now");
        assert_eq!(
            settled(eng, 8, 1),
            None,
            "not settled while one is in flight"
        );
        drop(passed);
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .unwrap_or_else(|_| unreachable!("the note ends with the commit"))
            .unwrap_or_else(|e| unreachable!("{e:?}"));
        assert_eq!(settled(eng, 8, 1), Some(2));
        forget(eng);
    }

    fn ok<T>(r: Result<T>) -> T {
        r.unwrap_or_else(|e| unreachable!("{e:?}"))
    }

    fn errno<T>(r: Result<T>) -> Option<u16> {
        r.err().map(|e| e.protocol().mysql_errno)
    }

    /// SE2631: past its bound a note dooms the commits short of their gate
    /// (it no longer waits for them, and they fail at it) and waits for
    /// those past it.
    #[tokio::test]
    async fn a_bounded_note_dooms_commits_short_of_their_point() {
        let eng = 0x5e26_3002_usize;
        let newest = HashMap::from([(1, 2)]);
        // One short of its gate, one past it.
        let short = ok(check(eng, [(9, 1, 1)]));
        let past = ok(check(eng, [(9, 1, 1)]));
        ok(gating(&past).around(22, || gate(22)));
        let started = Instant::now();
        let mut h = tokio::spawn(note_begin(
            eng,
            9,
            &newest,
            Some(Duration::from_millis(100)),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(400), &mut h)
                .await
                .is_err(),
            "the note waits for the commit past its point"
        );
        drop(past);
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .unwrap_or_else(|_| {
                unreachable!("the note ends once the commit past its point is done")
            })
            .unwrap_or_else(|e| unreachable!("{e:?}"));
        assert!(started.elapsed() >= Duration::from_millis(400));
        assert_eq!(settled(eng, 9, 1), Some(2));
        // The doomed one fails at its gate.
        assert_eq!(errno(gating(&short).around(21, || gate(21))), Some(1412));
        drop(short);
        // A commit checked after the note isn't doomed.
        let later = ok(check(eng, [(9, 1, 2)]));
        ok(gating(&later).around(23, || gate(23)));
        drop(later);
        forget(eng);
    }

    /// Without a bound a note dooms none: it waits for every commit.
    #[tokio::test]
    async fn an_unbounded_note_waits_for_a_commit_short_of_its_point() {
        let eng = 0x5e26_3003_usize;
        let c = ok(check(eng, [(10, 1, 1)]));
        let (took, ()) = tokio::join!(
            async {
                let started = Instant::now();
                note(eng, 10, &HashMap::from([(1, 2)])).await;
                started.elapsed()
            },
            async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                ok(gating(&c).around(31, || gate(31)));
                drop(c);
            }
        );
        forget(eng);
        assert!(took >= Duration::from_millis(290), "{took:?}");
    }

    /// SE2631: a commit that committed without its gate meeting its
    /// guards (a gate call for another transaction only, or none: a path
    /// that skipped the gate) counts as past its point once its call
    /// returns, so a later bounded note waits for it; a debug build panics.
    #[tokio::test]
    async fn a_commit_its_gate_missed_counts_as_past_its_point() {
        let eng = 0x5e26_3004_usize;
        let c = ok(check(eng, [(11, 1, 1)]));
        // The commit's call ran a gate for another transaction only.
        let g = gating(&c);
        g.enter(41);
        ok(gate(42));
        assert_eq!(g.take_back(41, true), 1, "missed");
        let mut h = tokio::spawn(note_begin(
            eng,
            11,
            &HashMap::from([(1, 2)]),
            Some(Duration::from_millis(50)),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut h)
                .await
                .is_err(),
            "the note waits for the commit its gate missed"
        );
        drop(c);
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .unwrap_or_else(|_| unreachable!("the note ends with it"))
            .unwrap_or_else(|e| unreachable!("{e:?}"));
        forget(eng);
    }

    /// SE2631: a commit call that fails before its gate leaves nothing on
    /// the thread: a later gate call for that transaction, or another
    /// transaction's commit on the thread, doesn't meet its guards; and
    /// the failed one isn't counted as past its point (a bounded note
    /// dooms it and doesn't wait for it).
    #[tokio::test]
    async fn a_failed_commit_call_leaves_no_guards_on_the_thread() {
        let eng = 0x5e26_3005_usize;
        let failed = ok(check(eng, [(12, 1, 1)]));
        let r: Result<()> =
            gating(&failed).around(51, || Err(super::super::ddl::definition_changed()));
        assert!(r.is_err());
        GATE.with(|g| assert!(g.borrow().1.is_empty() && g.borrow().0.is_none(), "cleared"));
        ok(gate(51));
        let other = ok(check(eng, [(12, 1, 1)]));
        ok(gating(&other).around(52, || gate(52)));
        drop(other);
        // The failed one is still held (its guard), short of its gate: a
        // bounded note dooms it at once instead of waiting.
        let started = Instant::now();
        note_begin(
            eng,
            12,
            &HashMap::from([(1, 2)]),
            Some(Duration::from_millis(50)),
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        drop(failed);
        forget(eng);
    }

    /// A miss is a hard error in a debug build.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "without its definition gate")]
    fn a_missed_gate_panics_in_a_debug_build() {
        let eng = 0x5e26_3006_usize;
        let c = ok(check(eng, [(13, 1, 1)]));
        let r: Result<()> = gating(&c).around(61, || Ok(()));
        drop(r);
    }

    /// SE2631 (par1's check of the four hung tests): a bounded note returns
    /// at its bound while a commit checked before anything was noted (a
    /// fresh engine and tenant, `ANY` whatever other tests left it at: no
    /// path depends on it) is still held short of its gate; that commit
    /// then fails at its gate.
    #[tokio::test]
    async fn a_bounded_note_returns_at_its_bound_for_a_commit_checked_before_anything_was_noted() {
        let eng = 0x5e26_3007_usize;
        let held = ok(check(eng, [(14, 1, 1)]));
        let started = Instant::now();
        tokio::time::timeout(
            Duration::from_secs(5),
            note_begin(
                eng,
                14,
                &HashMap::from([(1, 2)]),
                Some(Duration::from_millis(100)),
            ),
        )
        .await
        .unwrap_or_else(|_| unreachable!("the note didn't return at its bound"));
        let took = started.elapsed();
        assert!(
            took >= Duration::from_millis(100) && took < Duration::from_secs(1),
            "{took:?}"
        );
        assert_eq!(errno(gating(&held).around(71, || gate(71))), Some(1412));
        drop(held);
        forget(eng);
    }

    /// A note of versions an earlier note settled returns at once, also
    /// with a doomed commit still held in the slot it would wait on.
    #[tokio::test]
    async fn a_note_of_settled_versions_returns_at_once() {
        let eng = 0x5e26_3008_usize;
        let newest = HashMap::from([(1, 2)]);
        let held = ok(check(eng, [(15, 1, 1)]));
        note_begin(eng, 15, &newest, Some(Duration::from_millis(50))).await;
        assert_eq!(settled(eng, 15, 1), Some(2));
        for _ in 0..3 {
            let started = Instant::now();
            note_begin(eng, 15, &newest, Some(Duration::from_millis(500))).await;
            assert!(
                started.elapsed() < Duration::from_millis(100),
                "{:?}",
                started.elapsed()
            );
        }
        drop(held);
        forget(eng);
    }

    /// The early return never fires while an earlier note of the same
    /// versions is still waiting: "settled" is written only when that note
    /// ends its wait, so a repeat queues behind it until then.
    #[tokio::test]
    async fn a_repeated_note_waits_while_the_earlier_note_still_waits() {
        let eng = 0x5e26_3009_usize;
        let newest = HashMap::from([(1, 2)]);
        // A commit under the older version, in flight in the slot of the
        // first note, which waits for it (no bound).
        let held = ok(check(eng, [(16, 1, 1)]));
        let mut first = tokio::spawn(note_begin(eng, 16, &newest, None));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut again = tokio::spawn(note_begin(
            eng,
            16,
            &newest,
            Some(Duration::from_millis(50)),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut again)
                .await
                .is_err(),
            "the repeat returned while the first note still waited"
        );
        assert_eq!(settled(eng, 16, 1), None);
        assert!(!first.is_finished());
        drop(held);
        tokio::time::timeout(Duration::from_secs(2), &mut first)
            .await
            .unwrap_or_else(|_| unreachable!("the first note ends with the commit"))
            .unwrap_or_else(|e| unreachable!("{e:?}"));
        tokio::time::timeout(Duration::from_secs(2), &mut again)
            .await
            .unwrap_or_else(|_| unreachable!("the repeat ends once the first settled"))
            .unwrap_or_else(|e| unreachable!("{e:?}"));
        assert_eq!(settled(eng, 16, 1), Some(2));
        forget(eng);
    }
}
