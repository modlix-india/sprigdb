//! Planner statistics of engine tables: kept with each table, collected by
//! `ANALYZE TABLE` and again on their own when enough rows changed, and read
//! by the general planner's estimates (`general::storage`).
//!
//! ```text
//! record   the table's META key "stats" (beside its index and layout
//!          records), sprig_plan::stats::TableStats in its stored form:
//!          rows, per column NULL share, distinct values and a histogram,
//!          per index distinct values of each leading run of parts
//!          (PRIMARY for the primary key). It is written in its own
//!          transaction, goes with the table when it is dropped, and is
//!          no row change (change readers skip META keys).
//! counters per (tenant, object), never shared: row writes (Tx put,
//!          insert, delete of a row key) and net rows added, counted by the
//!          transaction (a statement or savepoint rolled back takes its
//!          counts along), put into a note of its commit (one per tenant)
//!          and added by every replica when it applies the entry. A
//!          collection notes the counters it started at; changes since are
//!          the difference.
//! cache    the record as last read, per (tenant, object), read again from
//!          the statement's transaction after TTL (another node may have
//!          collected); a collection here replaces it at once.
//! refresh  automatic, in the background, one collection at a time per
//!          process: a table without statistics once it holds AUTO_MIN_ROWS
//!          rows, a table whose changes since its collection that added
//!          no row (updates, deletes) reach REFRESH_SHARE of its rows, or
//!          whose rows added since reach GROWTH_SHARE of them (both at
//!          least REFRESH_MIN), and a table whose statistics count rows its
//!          first entries don't have (emptied by TRUNCATE). A collection
//!          reads the whole table, and the planner adds the rows added
//!          since to its count, so a growing table is collected again only
//!          once it doubled: a load of N rows reads about 2N rows in all,
//!          not about 9N (SE2386). Asked by a
//!          planner read on the node leading the tenant's unit and, every
//!          CHECK_EVERY changes, by the commit that wrote the table, on the
//!          node that ran it. Not asked again for RETRY after one started,
//!          unless it finished.
//! switch   SPRIGDB_ENGINE_STATS=off: plans ignore the statistics and none
//!          are collected on their own; ANALYZE TABLE still collects.
//! ```

// Counts and shares are estimates: the casts between counts and floats
// lose nothing that matters.
#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap
)]

pub(crate) mod admin;
pub(crate) mod collect;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_plan::stats::TableStats;

use super::row::Datum;
use super::table::TableDef;

/// The environment switch: `off` stops plans reading the statistics and
/// automatic collection.
pub(crate) const SWITCH: &str = "SPRIGDB_ENGINE_STATS";
/// Share of a table's rows whose changes that added no row (updates,
/// deletes) make its statistics stale.
pub(crate) const REFRESH_SHARE: f64 = 0.10;
/// Share of a table's rows whose addition since its statistics makes them
/// stale: the planner already adds the rows added to their count, and each
/// collection reads the whole table (SE2386).
pub(crate) const GROWTH_SHARE: f64 = 1.0;
/// The fewest changes that make statistics stale.
pub(crate) const REFRESH_MIN: u64 = 200;
/// Rows a table without statistics reaches before they are collected.
pub(crate) const AUTO_MIN_ROWS: u64 = 1_000;
/// How long a read of the record is reused.
const TTL: Duration = Duration::from_secs(20);
/// How long an automatic collection of a table isn't asked again.
const RETRY: Duration = Duration::from_secs(60);
/// The name the primary key's figures are kept under.
pub(crate) const PRIMARY: &str = "PRIMARY";

/// Whether plans use the statistics (and they are collected on their own).
pub(crate) fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        !std::env::var(SWITCH).is_ok_and(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "off" | "0" | "false"
            )
        })
    })
}

/// The key of a table's statistics record.
pub(crate) fn record_key(tenant: u64, object: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(32);
    KeyPrefix {
        tenant,
        shard: 0,
        object,
        kind: kind::META,
        index: 0,
    }
    .encode_into(&mut k);
    k.extend_from_slice(b"stats");
    k
}

// Row-change counters.
//
// Per table (tenant, object), never shared: a committing transaction puts
// the row changes and net rows it made per table into a note of its
// tenant's log entry ([`Counts`]); every replica adds the note's figures
// when it applies the entry ([`Observer`]). So a rolled-back write counts
// nothing, a statement or savepoint rolled back takes its counts with it,
// and every replica (a new leader too) holds the same figures for what it
// applied since it started.

/// The note's tag.
const NOTE_TAG: &[u8; 4] = b"STC1";

/// One table's figures: row changes, net rows added, and the changes at
/// the last write-side check.
#[derive(Default)]
struct TableCount {
    changes: AtomicU64,
    net: AtomicI64,
    checked: AtomicU64,
}

struct Counters {
    tables: std::sync::RwLock<HashMap<(u64, u32), Arc<TableCount>>>,
    /// When counting started (µs since the epoch): every change applied
    /// since is counted.
    since_us: u64,
}

static COUNTERS: LazyLock<Counters> = LazyLock::new(|| Counters {
    tables: std::sync::RwLock::new(HashMap::new()),
    since_us: collect::now_us(),
});

fn table_count(tenant: u64, object: u32) -> Arc<TableCount> {
    if let Some(c) = COUNTERS
        .tables
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&(tenant, object))
    {
        return Arc::clone(c);
    }
    Arc::clone(
        COUNTERS
            .tables
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((tenant, object))
            .or_default(),
    )
}

/// The counters a record's changes are counted from: zero when it was
/// collected before counting started here (every change since is after
/// it), else the counters now.
fn base_for(tenant: u64, object: u32, st: Option<&TableStats>) -> (u64, i64) {
    match st {
        Some(s) if s.at_us < COUNTERS.since_us => (0, 0),
        _ => counters(tenant, object),
    }
}

/// The table of a row key (a primary-kind key): (tenant, object).
fn row_table(key: &[u8]) -> Option<(u64, u32)> {
    const KIND_AT: usize = 16;
    if key.get(KIND_AT) != Some(&kind::PRIMARY) {
        return None;
    }
    let t = u64::from_be_bytes(key.get(..8)?.try_into().ok()?);
    let o = u32::from_be_bytes(key.get(12..16)?.try_into().ok()?);
    Some((t, o))
}

/// The counters of a table now: (changes, net rows added), as applied on
/// this node since it started.
pub(crate) fn counters(tenant: u64, object: u32) -> (u64, i64) {
    let c = COUNTERS
        .tables
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&(tenant, object))
        .cloned();
    c.map_or((0, 0), |c| {
        (
            c.changes.load(Ordering::Relaxed),
            c.net.load(Ordering::Relaxed),
        )
    })
}

/// The row changes one transaction made so far, per table: each row write
/// is one change, and an insert one row more, a delete one row less.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Counts(Vec<((u64, u32), (u64, i64))>);

impl Counts {
    /// A write of `key` (`delta`: 1 inserted, -1 deleted, 0 changed); any
    /// key but a table row's is not counted.
    pub(crate) fn add(&mut self, key: &[u8], delta: i64) {
        let Some(t) = row_table(key) else { return };
        match self.0.iter_mut().find(|(k, _)| *k == t) {
            Some((_, (c, n))) => {
                *c += 1;
                *n += delta;
            }
            None => self.0.push((t, (1, delta))),
        }
    }

    /// The tables written, (tenant, object).
    pub(crate) fn tables(&self) -> impl Iterator<Item = (u64, u32)> + '_ {
        self.0.iter().map(|(k, _)| *k)
    }

    /// One note per tenant: (tenant, note).
    pub(crate) fn notes(&self) -> Vec<(u64, Vec<u8>)> {
        let mut out: Vec<(u64, Vec<u8>)> = Vec::new();
        for &((tenant, object), (changes, net)) in &self.0 {
            let at = if let Some(i) = out.iter().position(|(t, _)| *t == tenant) {
                i
            } else {
                let mut n = NOTE_TAG.to_vec();
                n.extend_from_slice(&tenant.to_be_bytes());
                out.push((tenant, n));
                out.len() - 1
            };
            let n = &mut out[at].1;
            n.extend_from_slice(&object.to_be_bytes());
            n.extend_from_slice(&changes.to_be_bytes());
            n.extend_from_slice(&net.to_be_bytes());
        }
        out
    }
}

/// A note's figures: (tenant, [(object, changes, net)]).
type NoteFigures = (u64, Vec<(u32, u64, i64)>);

/// A note's figures; `None` for any other note.
fn decode_note(note: &[u8]) -> Option<NoteFigures> {
    let rest = note.strip_prefix(&NOTE_TAG[..])?;
    let tenant = u64::from_be_bytes(rest.get(..8)?.try_into().ok()?);
    let rest = &rest[8..];
    if rest.len() % 20 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(rest.len() / 20);
    for c in rest.chunks_exact(20) {
        out.push((
            u32::from_be_bytes(c[..4].try_into().ok()?),
            u64::from_be_bytes(c[4..12].try_into().ok()?),
            i64::from_be_bytes(c[12..20].try_into().ok()?),
        ));
    }
    Some((tenant, out))
}

/// Adds an applied note's figures to the counters.
fn apply_note(note: &[u8]) {
    let Some((tenant, tables)) = decode_note(note) else {
        return;
    };
    for (object, changes, net) in tables {
        let c = table_count(tenant, object);
        c.changes.fetch_add(changes, Ordering::Relaxed);
        c.net.fetch_add(net, Ordering::Relaxed);
    }
}

/// Whether `tenant`'s unit is led by another node while sessions run on
/// any node (SE1628): a commit coordinated here can't carry a note for
/// that unit (it would have to pull the unit's leadership here), so its
/// row-change figures are counted on this node only ([`count_here`]).
pub(crate) fn home_elsewhere(tenant: u64) -> bool {
    crate::node_engine::engine().is_ok_and(|e| {
        let u = sprig_engine::Engine::unit_of_tenant(tenant);
        e.sessions_anywhere() && e.is_replicated_unit(u) && e.leader_epoch(u) == 0
    })
}

/// Counts a commit's row-change note on this node only (see
/// [`home_elsewhere`]); the other nodes' figures miss it until their next
/// statistics refresh.
pub(crate) fn count_here(note: &[u8]) {
    apply_note(note);
}

/// Counts the notes of every entry the engine applies.
struct Observer;

impl sprig_engine::ApplyObserver for Observer {
    fn applied(&self, _unit: sprig_engine::UnitId, entries: &[sprig_engine::log::LogEntry]) {
        for e in entries {
            if e.data.is_empty() {
                continue;
            }
            if let Ok(notes) = sprig_engine::log::payload::notes(&e.data) {
                for n in notes {
                    if n.starts_with(NOTE_TAG) {
                        apply_note(n);
                    }
                }
            }
        }
    }
}

/// Counts what `eng` applies from now on (once per engine).
pub(crate) fn observe(eng: &sprig_engine::Engine) {
    if let Err(e) = eng.observe(Arc::new(Observer), eng.last_applied()) {
        tracing::warn!(error = %e, "statistics: row changes not counted");
    }
}

/// Changes between two write-side checks of a table.
const CHECK_EVERY: u64 = 64;

/// A transaction that wrote `def`'s rows (tenant `tenant`) committed here:
/// statistics are asked for when the table has none and holds enough
/// rows, or when its changes since they were taken make them stale. Cheap
/// unless the table changed by [`CHECK_EVERY`] rows since the last check.
pub(crate) fn wrote(tenant: u64, def: &Arc<TableDef>) {
    let Ok(object) = u32::try_from(def.object.0) else {
        return;
    };
    // Only for the process's own engine (statements' commits); a test's
    // engine of its own collects nothing in the background.
    if !enabled() || !super::ENGINE.get().is_some_and(Result::is_ok) {
        return;
    }
    let c = table_count(tenant, object);
    let n = c.changes.load(Ordering::Relaxed);
    let last = c.checked.load(Ordering::Relaxed);
    if n.saturating_sub(last) < CHECK_EVERY
        || c.checked
            .compare_exchange(last, n, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
    {
        return;
    }
    let held = {
        let cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        cache
            .get(&(tenant, object))
            .map(|e| (e.stats.clone(), e.base))
    };
    if let Some((Some(st), base)) = held {
        let (writes, net) = counters(tenant, object);
        if st.version != def.version || stale(st.rows, writes.saturating_sub(base.0), net - base.1)
        {
            ask_as(tenant, def, true);
        }
    } else {
        // Not read here yet: the stored record decides, in the background.
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let def = Arc::clone(def);
        rt.spawn(async move {
            let Ok(eng) = super::engine() else { return };
            let stored = collect::stored(eng, tenant, object).ok().flatten();
            let (writes, net) = counters(tenant, object);
            let ask_now = match &stored {
                None => net >= AUTO_MIN_ROWS as i64,
                Some(st) => {
                    let base = base_for(tenant, object, Some(st));
                    st.version != def.version
                        || stale(st.rows, writes.saturating_sub(base.0), net - base.1)
                }
            };
            if ask_now {
                ask_as(tenant, &def, true);
            }
        });
    }
}

// The cache.

struct Entry {
    stats: Option<Arc<TableStats>>,
    read_at: Instant,
    /// The counters when the statistics were collected or first read here.
    base: (u64, i64),
    /// The table's first entries hold fewer rows than the statistics say.
    emptied: Option<u64>,
    /// When an automatic collection was last asked for.
    asked: Option<Instant>,
}

static CACHE: LazyLock<Mutex<HashMap<(u64, u32), Entry>>> = LazyLock::new(Mutex::default);

/// One automatic collection at a time per process.
static BUSY: AtomicBool = AtomicBool::new(false);

/// What the planner's estimates read of one table.
#[derive(Clone)]
pub(crate) struct Known {
    /// The statistics.
    pub stats: Arc<TableStats>,
    /// The rows the table holds now, as well as known: the statistics'
    /// count and the rows added since.
    pub rows: u64,
}

/// The statistics of a table for a statement's estimates. `read` reads a
/// key at the statement's read view; `probe` counts the table's first rows
/// up to its argument. `None` when there are none (or the switch is off);
/// an automatic collection is asked for when they are stale.
pub(crate) fn known(
    tenant: u64,
    def: &Arc<TableDef>,
    object: u32,
    read: &dyn Fn(&[u8]) -> Option<Bytes>,
    probe: &dyn Fn(usize) -> usize,
) -> Option<Known> {
    if !enabled() {
        return None;
    }
    let now = Instant::now();
    let key = (tenant, object);
    let fresh = {
        let cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        cache
            .get(&key)
            .filter(|e| now.duration_since(e.read_at) < TTL)
            .map(|e| (e.stats.clone(), e.base, e.emptied))
    };
    let (stats, base, emptied) = if let Some(f) = fresh {
        f
    } else {
        let stats = read(&record_key(tenant, object))
            .and_then(|raw| TableStats::decode(&raw))
            .map(Arc::new);
        // Statistics of many rows over a table whose first entries are
        // fewer: emptied since (TRUNCATE), or most rows deleted.
        let emptied = stats.as_ref().and_then(|s| {
            (s.rows >= 2 * PROBE as u64)
                .then(|| probe(PROBE) as u64)
                .filter(|n| *n < PROBE as u64)
        });
        let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        let e = cache.entry(key).or_insert_with(|| Entry {
            stats: None,
            read_at: now,
            base: counters(tenant, object),
            emptied: None,
            asked: None,
        });
        // A record collected elsewhere (or first seen here).
        if e.stats.as_ref().map(|s| (s.at_us, s.rows)) != stats.as_ref().map(|s| (s.at_us, s.rows))
        {
            e.base = base_for(tenant, object, stats.as_deref());
        }
        e.stats.clone_from(&stats);
        e.read_at = now;
        e.emptied = emptied;
        (stats, e.base, emptied)
    };
    let stats = stats?;
    let (writes, added) = counters(tenant, object);
    let rows = match emptied {
        Some(n) => n,
        None => (stats.rows as i64 + (added - base.1)).max(0) as u64,
    };
    let since = writes.saturating_sub(base.0);
    if emptied.is_some() || stats.version != def.version || stale(stats.rows, since, added - base.1)
    {
        ask(tenant, def);
    }
    Some(Known { stats, rows })
}

/// Whether statistics taken over `rows` rows are stale after `changed`
/// row changes since, of which `added` (net) rows were added: the changes
/// that added no row reach [`REFRESH_SHARE`] of the rows, or the rows
/// added reach [`GROWTH_SHARE`] of them (each at least [`REFRESH_MIN`]).
pub(crate) fn stale(rows: u64, changed: u64, added: i64) -> bool {
    let grown = added.max(0) as u64;
    let floor = REFRESH_MIN as f64;
    changed.saturating_sub(grown) as f64 >= (rows as f64 * REFRESH_SHARE).max(floor)
        || grown as f64 >= (rows as f64 * GROWTH_SHARE).max(floor)
}

/// Rows counted to check that a table still holds what its statistics say.
const PROBE: usize = 24;

/// A table without statistics was counted at `rows`: its statistics are
/// asked for once it is large enough.
pub(crate) fn counted(tenant: u64, def: &Arc<TableDef>, rows: u64) {
    if enabled() && rows >= AUTO_MIN_ROWS {
        ask(tenant, def);
    }
}

/// Asks for an automatic collection of `def`'s statistics, unless one was
/// asked for lately or another runs.
fn ask(tenant: u64, def: &Arc<TableDef>) {
    ask_as(tenant, def, false);
}

/// [`ask`]; `wrote`: the node that ran the writes asks (it collects whether
/// or not it leads the unit: the leader may never see the table's
/// statements). A planner read asks only on the node leading the tenant's
/// unit, so that a replica of several doesn't collect on every node; the
/// others read the record after `TTL`.
fn ask_as(tenant: u64, def: &Arc<TableDef>, wrote: bool) {
    let Ok(object) = u32::try_from(def.object.0) else {
        return;
    };
    if !wrote && !leads(tenant) {
        return;
    }
    let now = Instant::now();
    {
        let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        let e = cache.entry((tenant, object)).or_insert_with(|| Entry {
            stats: None,
            read_at: now.checked_sub(TTL).unwrap_or(now),
            base: counters(tenant, object),
            emptied: None,
            asked: None,
        });
        if e.asked.is_some_and(|t| now.duration_since(t) < RETRY) {
            return;
        }
        if BUSY.swap(true, Ordering::AcqRel) {
            return;
        }
        e.asked = Some(now);
    }
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        BUSY.store(false, Ordering::Release);
        return;
    };
    let def = Arc::clone(def);
    rt.spawn(async move {
        let r = collect::analyze_giving_way(tenant, &def).await;
        BUSY.store(false, Ordering::Release);
        if let Err(e) = r {
            tracing::debug!(
                table = %def.name,
                error = %e,
                "automatic statistics collection failed"
            );
        }
    });
}

/// Whether this node may collect `tenant`'s statistics: it leads the
/// tenant's unit, or its engine isn't replicated.
fn leads(tenant: u64) -> bool {
    if !crate::node_engine::replicated_from_env() {
        return true;
    }
    super::engine().is_ok_and(|e| {
        e.eng
            .leader_epoch(sprig_engine::Engine::unit_of_tenant(tenant))
            > 0
    })
}

/// A collection of `object`'s statistics finished: the cache holds them
/// from now, with changes counted from `base` (the counters when it
/// started).
pub(crate) fn collected(tenant: u64, object: u32, stats: Arc<TableStats>, base: (u64, i64)) {
    let now = Instant::now();
    let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    let e = cache.entry((tenant, object)).or_insert_with(|| Entry {
        stats: None,
        read_at: now,
        base,
        emptied: None,
        asked: None,
    });
    e.stats = Some(stats);
    e.read_at = now;
    e.base = base;
    e.emptied = None;
    // A collection that finished leaves nothing to wait for: the next time
    // the table goes stale asks at once.
    e.asked = None;
}

/// Share of a table's rows above which reading an index's entries and
/// fetching each row costs more than reading the table: an entry and its
/// row cost about three rows read in key order.
const SCAN_SHARE: f64 = 0.3;

/// Whether the rows whose column `col` equals `v` are better read by
/// scanning the table than through an index on `col`: the table's
/// statistics (as this process holds them; nothing is read) say most rows
/// hold `v`. The simple plans' index lookups ask it with each value.
pub(crate) fn scan_cheaper(
    tenant: u64,
    object: u32,
    def: &TableDef,
    col: usize,
    v: &Datum,
) -> bool {
    if !enabled() {
        return false;
    }
    let Some(st) = cached(tenant, object) else {
        load_later(tenant, object);
        return false;
    };
    let Some(c) = def.columns.get(col) else {
        return false;
    };
    let point = sprig_plan::access::KeyRange::point(vec![v.clone()]);
    st.rows >= PROBE as u64
        && st
            .share(&c.name, &c.ty, &[point])
            .is_some_and(|s| s >= SCAN_SHARE)
}

/// Reads `object`'s statistics record into the cache in the background,
/// at most once per [`RETRY`]: simple plans read nothing themselves.
fn load_later(tenant: u64, object: u32) {
    let now = Instant::now();
    {
        let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(e) = cache.get_mut(&(tenant, object)) {
            if e.stats.is_some() || e.asked.is_some_and(|t| now.duration_since(t) < RETRY) {
                return;
            }
            e.asked = Some(now);
        } else {
            cache.insert(
                (tenant, object),
                Entry {
                    stats: None,
                    read_at: now,
                    base: counters(tenant, object),
                    emptied: None,
                    asked: Some(now),
                },
            );
        }
    }
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return;
    };
    rt.spawn(async move {
        let Ok(eng) = super::engine() else { return };
        if let Ok(Some(st)) = collect::stored(eng, tenant, object) {
            let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(e) = cache.get_mut(&(tenant, object))
                && e.stats.is_none()
            {
                e.base = base_for(tenant, object, Some(&st));
                e.stats = Some(Arc::new(st));
                e.read_at = Instant::now();
            }
        }
    });
}

/// The statistics of `object` as this process last read or collected them
/// (`information_schema` and automatic indexing read them without a
/// statement).
pub(crate) fn cached(tenant: u64, object: u32) -> Option<Arc<TableStats>> {
    CACHE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&(tenant, object))
        .and_then(|e| e.stats.clone())
}

/// The rows of `object` as well as this process knows them without reading
/// anything (size reports): its cached statistics' count, or `stored` (the
/// record as just read) when none are cached, plus the net rows written
/// here since they were taken when every write since was counted here.
/// Returns (rows, when the statistics were taken in µs, whether this
/// process's writes were added); `None` without statistics.
pub(crate) fn rows_now(
    tenant: u64,
    object: u32,
    stored: Option<&TableStats>,
) -> Option<(u64, u64, bool)> {
    let (_, net) = counters(tenant, object);
    let held = CACHE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&(tenant, object))
        .and_then(|e| e.stats.clone().map(|s| (s, e.base, e.emptied)));
    if let Some((s, base, emptied)) = held {
        let rows = emptied.unwrap_or_else(|| (s.rows as i64 + (net - base.1)).max(0) as u64);
        return Some((rows, s.at_us, true));
    }
    let s = stored?;
    if s.at_us < COUNTERS.since_us {
        Some(((s.rows as i64 + net).max(0) as u64, s.at_us, true))
    } else {
        Some((s.rows, s.at_us, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row_key(tenant: u64, object: u32) -> Vec<u8> {
        let mut k = Vec::new();
        KeyPrefix {
            tenant,
            shard: 0,
            object,
            kind: kind::PRIMARY,
            index: 0,
        }
        .encode_into(&mut k);
        k.extend_from_slice(b"\x80\x00\x00\x01");
        k
    }

    fn row_key_n(tenant: u64, object: u32, n: u32) -> Vec<u8> {
        let mut k = row_key(tenant, object);
        k.truncate(k.len() - 4);
        k.extend_from_slice(&(n | 0x8000_0000).to_be_bytes());
        k
    }

    #[test]
    fn only_row_writes_count_and_notes_name_their_tenant() {
        let (t, o) = (9_123_456_789, 77);
        let mut c = Counts::default();
        c.add(&row_key(t, o), 1);
        c.add(&row_key(t, o), 0);
        c.add(&row_key(t, o), -1);
        c.add(&row_key(t, o), 1);
        let mut meta = row_key(t, o);
        meta[16] = kind::META;
        c.add(&meta, 1);
        c.add(b"short", 1);
        c.add(&row_key(t + 1, o), 1);
        let notes = c.notes();
        assert_eq!(notes.len(), 2);
        assert_eq!(decode_note(&notes[0].1), Some((t, vec![(o, 4, 1)])));
        assert_eq!(decode_note(&notes[1].1), Some((t + 1, vec![(o, 1, 1)])));
        assert_eq!(decode_note(b"EVT1xyz"), None);
        assert!(!stale(30_000, 2_999, 0));
        assert!(stale(30_000, 3_000, 0));
        assert!(stale(30_000, 3_000, -3_000), "deletes");
        assert!(!stale(100, 199, 0));
        assert!(stale(100, 200, 0));
        let k = record_key(t, o);
        assert_eq!(k[16], kind::META);
        assert!(k.ends_with(b"stats"));
    }

    const DUE: fn(u64, u64, i64) -> bool = stale;

    /// Rows read by automatic collections over a load of `total` rows in
    /// statements of `per` rows, asked as `wrote` asks (every
    /// [`CHECK_EVERY`] changes): a collection reads the whole table and
    /// finishes before the next statement.
    fn load_reads(total: u64, per: u64, due: impl Fn(u64, u64, i64) -> bool) -> u64 {
        let (mut rows, mut read, mut checked) = (0u64, 0u64, 0u64);
        let mut st: Option<(u64, u64)> = None;
        while rows < total {
            rows = (rows + per).min(total);
            if rows - checked < CHECK_EVERY {
                continue;
            }
            checked = rows;
            let ask = match st {
                None => rows >= AUTO_MIN_ROWS,
                Some((at, base)) => due(at, rows - base, (rows - base) as i64),
            };
            if ask {
                read += rows;
                st = Some((rows, rows));
            }
        }
        read
    }

    /// SE2386: a load of 100,000 rows in statements of 1,000 read about
    /// 1.1M rows in automatic collections (one every 10% of growth), the
    /// shards led elsewhere through `UnitPeer` scans after the load.
    #[test]
    fn a_growing_load_is_collected_again_only_once_it_doubled() {
        let reads = load_reads(100_000, 1_000, DUE);
        assert!(reads <= 2 * 100_000 + AUTO_MIN_ROWS, "rows read {reads}");
        for per in [1, 64, 100, 5_000] {
            let r = load_reads(100_000, per, DUE);
            assert!(r <= 2 * 100_000 + AUTO_MIN_ROWS, "rows read {r} at {per}");
        }
    }

    /// Changes that add no row still refresh at `REFRESH_SHARE`; growth
    /// once the rows doubled.
    #[test]
    fn updates_and_deletes_still_refresh_at_a_tenth() {
        assert!(stale(100_000, 10_000, 0));
        assert!(!stale(100_000, 9_999, 0));
        assert!(stale(100_000, 10_000, -10_000));
        assert!(!stale(100_000, 99_999, 99_999));
        assert!(stale(100_000, 100_000, 100_000));
        assert!(!stale(100_000, 55_000, 50_000));
        assert!(stale(100_000, 60_000, 50_000));
    }

    async fn put(tx: &mut super::super::store::Tx, t: u64, o: u32, n: u32) -> bool {
        tx.insert(
            Bytes::from(row_key_n(t, o, n)),
            Bytes::from_static(b"\x01"),
            true,
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"))
    }

    /// The counters a table's rows get once the engine applied them.
    async fn settled(tenant: u64, object: u32, want: (u64, i64)) -> (u64, i64) {
        for _ in 0..200 {
            let now = counters(tenant, object);
            if now == want {
                return now;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        counters(tenant, object)
    }

    /// Counted at commit, per table: a rolled-back transaction, statement
    /// or savepoint adds nothing, and one tenant's rows never move another
    /// tenant's table with the same object number.
    #[tokio::test]
    async fn counted_at_commit_per_tenant_and_table() {
        use sprig_engine::txn::TxnOptions;
        let mut cfg = sprig_engine::EngineConfig::new(
            std::env::temp_dir().join(format!("sprig-gw-stats-counts-{}", std::process::id())),
        );
        cfg.store = sprig_engine::StoreKind::Mem;
        cfg.checkpoint_interval = std::time::Duration::ZERO;
        let inner = sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"));
        let eng = super::super::Engine::new(inner);
        let (a, b, o) = (61_306_000_901, 61_306_000_902, 4_242);
        // A transaction rolled back.
        let mut tx = super::super::store::Tx::begin(&eng.eng, TxnOptions::default())
            .unwrap_or_else(|e| panic!("{e}"));
        for n in 0..10 {
            assert!(put(&mut tx, a, o, n).await);
        }
        tx.rollback();
        // A statement and a savepoint rolled back, the rest committed.
        let mut tx = super::super::store::Tx::begin_session(&eng.eng, TxnOptions::default())
            .unwrap_or_else(|e| panic!("{e}"));
        tx.begin_statement();
        for n in 0..5 {
            assert!(put(&mut tx, a, o, n).await);
        }
        tx.begin_statement();
        for n in 5..8 {
            assert!(put(&mut tx, a, o, n).await);
        }
        tx.rollback_statement();
        let sp = tx.savepoint();
        assert!(put(&mut tx, a, o, 20).await);
        tx.rollback_to(sp);
        tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(settled(a, o, (5, 5)).await, (5, 5));
        assert_eq!(
            counters(b, o),
            (0, 0),
            "another tenant's table, same object"
        );
        // Tenant b's rows: a's figures stay.
        let mut tx = super::super::store::Tx::begin(&eng.eng, TxnOptions::default())
            .unwrap_or_else(|e| panic!("{e}"));
        for n in 0..7 {
            assert!(put(&mut tx, b, o, n).await);
        }
        tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(settled(b, o, (7, 7)).await, (7, 7));
        assert_eq!(counters(a, o), (5, 5));
    }
}
