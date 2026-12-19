//! Definition changes on engine tables: what the engine does to a table's
//! rows, index entries and records when its definition changes.
//!
//! A change runs in three steps around the catalog's own:
//!
//! ```text
//! the statement runs on the MariaDB copy (no rows) ─► the new definition
//!   1. stage   the engine reads the new definition, prepares what it
//!              needs (converted copies of the rows, new index entries),
//!              and records the change as pending. An error here (a value
//!              that doesn't fit, a duplicate key) changes nothing: the
//!              copy is put back and the catalog never publishes.
//!   2. the catalog publishes the new definition
//!   3. apply   the pending change becomes the table's layout; what the
//!              old definition alone needed is deleted.
//! ```
//!
//! A crash between 1 and 3 leaves the pending change in the table's layout
//! record: the next statement that arrives with the new definition applies
//! it, and the next definition change that finds it unapplied discards it.
//!
//! Columns added, dropped, renamed, moved or widened touch no row (the row
//! record's versions read through them). Other changes copy the rows into
//! the table's next generation, each value converted as the servers
//! convert it, and switch to it in one write.
//!
//! While a change runs, no other statement uses the table: the change
//! waits for the statements and transactions that use it (up to the
//! session's `lock_wait_timeout`, then 1205), as it waits for its metadata
//! lock on the servers, and later statements wait for the change. A change
//! that touches no row is over at once; one that copies rows or builds an
//! index holds the others back for as long as that takes.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::{ErrorKind, Result, SprigError};
use sprig_engine::keys::kind;
use sprig_engine::txn::TxnOptions;

use super::alter::{self, Alter, Plan, Src};
use super::assign::{self, Env, Store};
use super::expr::{self, Args};
use super::indexes::{Entry, Record};
use super::keys::{self, Space};
use super::layout::{Layout, LayoutRecord, Pending};
use super::meta;
use super::row::{self, Datum};
use super::table::{ColDefault, ColType, Column, Family, TableDef};
use super::{Engine, Pace, WALK_BATCH, exec, not_on_engine, object_of, temporal};

tokio::task_local! {
    /// Set while automatic indexing adds an index online: a change that
    /// only adds `IGNORED` indexes named `sprig_auto_*` publishes them
    /// without entries (every later write keeps them), and
    /// [`Engine::backfill_index`] writes the entries of the rows there are,
    /// a batch at a time, without holding the table.
    pub(crate) static ONLINE_BUILD: ();
}

tokio::task_local! {
    /// Set while a user's statement adds plain indexes online
    /// (`exec::engine_seam::online_index`): the definition marks each new
    /// plain index `IGNORED` and records its name here, the change publishes
    /// them without entries (every later write keeps them), and the
    /// statement then writes the entries with [`Engine::backfill_index`]
    /// and makes the indexes public.
    pub(crate) static USER_ONLINE: Arc<std::sync::Mutex<Vec<String>>>;
}

tokio::task_local! {
    /// Set while a drop moves indexes out through F1's states (SE1664):
    /// `ALTER INDEX k IGNORED` on an index already ignored (in
    /// `write_only`) moves it on to `delete_only` (writes delete its
    /// entries and add none) instead of doing nothing.
    pub(crate) static DROP_STATES: ();
}

tokio::task_local! {
    /// Set while an online rewrite (SE1665, [`super::nextgen`]) publishes a
    /// state of the table's next row generation: the change sets the
    /// engine's state option on the primary key to it (`None`: takes it
    /// out), and goes on while the generation is being built.
    pub(crate) static GEN_STATE: Option<super::table::GenState>;
}

tokio::task_local! {
    /// Set while a user's rewriting change runs online across nodes and
    /// shards (SE1665): its first run prepares the next generation instead
    /// of copying the rows ([`Rewrite::prepared`]); its second, once the
    /// generation is built, switches to it.
    pub(crate) static REWRITE: Arc<Mutex<Rewrite>>;
}

/// An online rewrite's run of its statement (SE1665).
#[derive(Debug, Default)]
pub(crate) struct Rewrite {
    /// The run switches to the built generation (else it prepares one).
    pub switch: bool,
    /// The rows the backfill wrote (the switch reports them).
    pub rows: u64,
    /// The new definition's text (set by the DDL path before staging).
    pub text: Option<String>,
    /// The run prepared a generation (its statement then fails with an
    /// error nobody sees, and publishes nothing).
    pub prepared: bool,
    /// The first notes and warnings the backfill's conversions raised, in
    /// key order (outside strict mode, SE2058; the switch reports them).
    pub conds: Vec<assign::Condition>,
    /// How many more it raised.
    pub more: u64,
}

/// Row `old` of `d0` as `d1` holds it under plan `plan` (an online
/// rewrite's writers and backfill, SE1665); `n`: its number in messages.
///
/// # Errors
/// The servers' errors for a value `d1` can't hold.
#[allow(clippy::too_many_arguments)]
pub(super) fn convert_row(
    d0: &TableDef,
    d1: &TableDef,
    plan: &Plan,
    sess: &Session,
    validate: &[usize],
    now: (i64, u32),
    old: &[Datum],
    n: u64,
) -> Result<Vec<Datum>> {
    convert_row_noting(d0, d1, plan, sess, validate, now, old, n).map(|(row, _)| row)
}

/// [`convert_row`], with the notes and warnings the conversion raised
/// (outside strict mode: an online rewrite's backfill counts them, SE2058).
///
/// # Errors
/// The servers' errors for a value `d1` can't hold.
#[allow(clippy::too_many_arguments)]
pub(super) fn convert_row_noting(
    d0: &TableDef,
    d1: &TableDef,
    plan: &Plan,
    sess: &Session,
    validate: &[usize],
    now: (i64, u32),
    old: &[Datum],
    n: u64,
) -> Result<(Vec<Datum>, Vec<assign::Condition>)> {
    let mut cv = Convert {
        d0,
        d1,
        plan,
        sess,
        conds: Vec::new(),
        validate: validate.to_vec(),
        now,
        unchanged: false,
    };
    let row = Engine::converted(&mut cv, old, n)?;
    Ok((row, cv.conds))
}

/// Whether `name` is one of the user's online-built indexes of this task.
fn user_online(name: &str) -> bool {
    USER_ONLINE
        .try_with(|v| {
            v.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|n| n.eq_ignore_ascii_case(name))
        })
        .unwrap_or(false)
}

/// Whether `name` is an automatic index's.
fn auto_named(name: &str) -> bool {
    name.len() >= 11 && name[..11].eq_ignore_ascii_case("sprig_auto_")
}

/// The row keys written to a table whose rows a definition change is
/// copying online ([`Engine::alter_stage`]).
#[derive(Default)]
struct Noted {
    /// The prefix of the rows copied (their generation's).
    rows: Vec<u8>,
    /// The keys written under it.
    keys: Mutex<HashSet<Bytes>>,
}

impl Noted {
    fn add(&self, k: Bytes) {
        self.keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(k);
    }

    fn len(&self) -> usize {
        self.keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    fn take(&self) -> Vec<Bytes> {
        self.keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .collect()
    }
}

type Written = Arc<Noted>;

/// A table being copied online: (engine address, tenant, object).
type CopyAt = (usize, u64, u32);

/// The tables being copied online.
fn copying() -> &'static Mutex<HashMap<CopyAt, Written>> {
    static COPYING: OnceLock<Mutex<HashMap<CopyAt, Written>>> = OnceLock::new();
    COPYING.get_or_init(Mutex::default)
}

/// How many tables are being copied online: writes look no further while
/// it is 0.
static COPYING_NOW: AtomicUsize = AtomicUsize::new(0);

/// Every write of a key goes past here (`store::Tx`): a row key of a table
/// being copied online is noted, so the copy writes that row again.
pub(crate) fn note_write(eng: usize, key: &[u8]) {
    if COPYING_NOW.load(Ordering::SeqCst) == 0 || key.len() < 19 || key[16] != kind::PRIMARY {
        return;
    }
    let (Ok(t), Ok(o)) = (key[..8].try_into(), key[12..16].try_into()) else {
        return;
    };
    let at = (eng, u64::from_be_bytes(t), u32::from_be_bytes(o));
    let set = copying()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&at)
        .cloned();
    if let Some(set) = set
        && key.starts_with(&set.rows)
    {
        set.add(Bytes::copy_from_slice(key));
    }
}

/// Starts noting the keys written to table `at` under row prefix `rows`;
/// `None` when it is being copied already.
fn start_noting(at: CopyAt, rows: Vec<u8>) -> Option<Written> {
    let mut m = copying().lock().unwrap_or_else(PoisonError::into_inner);
    if m.contains_key(&at) {
        return None;
    }
    let set = Arc::new(Noted {
        rows,
        keys: Mutex::default(),
    });
    m.insert(at, Arc::clone(&set));
    COPYING_NOW.fetch_add(1, Ordering::SeqCst);
    Some(set)
}

/// Noting of table `at`'s row keys, stopped when dropped.
struct Noting(CopyAt);

impl Drop for Noting {
    fn drop(&mut self) {
        stop_noting(self.0);
    }
}

/// Stops noting the row keys written to table `at`.
fn stop_noting(at: CopyAt) {
    if copying()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&at)
        .is_some()
    {
        COPYING_NOW.fetch_sub(1, Ordering::SeqCst);
    }
}

/// [`deferred`]'s map.
type Deferred = HashMap<CopyAt, Option<Vec<(u8, u16)>>>;

/// Tables whose garbage an online rewrite's switch (SE2004) or a copy's
/// (SE2055) left to a background pass: (engine address, tenant, object),
/// with the ranges that pass deletes once it has read them (`None` before).
fn deferred() -> &'static Mutex<Deferred> {
    static DEFERRED: OnceLock<Mutex<Deferred>> = OnceLock::new();
    DEFERRED.get_or_init(Mutex::default)
}

/// Whether table `at`'s garbage is left to a background pass.
fn deferred_here(eng: usize, tenant: u64, object: u32) -> bool {
    deferred()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains_key(&(eng, tenant, object))
}

/// Garbage `ranges` of table `at` are deleted by their own pass: a
/// statement's collection leaves them.
fn claim(at: CopyAt, ranges: &[(u8, u16)]) {
    let mut m = deferred().lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(v) = m.entry(at).or_insert_with(|| Some(Vec::new())) {
        v.extend_from_slice(ranges);
    }
}

/// The pass that claimed `ranges` is done with them.
fn unclaim(at: CopyAt, ranges: &[(u8, u16)]) {
    let mut m = deferred().lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(Some(v)) = m.get_mut(&at) {
        v.retain(|g| !ranges.contains(g));
        if v.is_empty() {
            m.remove(&at);
        }
    }
}

/// The garbage ranges of table `at` a background pass deletes: `None`
/// when no pass is due; every range while the pass hasn't read them yet.
fn deferred_ranges(at: CopyAt, garbage: &[(u8, u16)]) -> Option<Vec<(u8, u16)>> {
    let m = deferred().lock().unwrap_or_else(PoisonError::into_inner);
    let owned = m.get(&at)?;
    Some(owned.clone().unwrap_or_else(|| garbage.to_vec()))
}

/// A table's online build mark: its object number, the mark's owner (node
/// and process) and the indexes' names.
pub(crate) type OnlineMark = (u32, Vec<u8>, Vec<String>);

/// Changed rows a round of catching up leaves to the final, held round.
const CATCH_UP_LEFT: usize = 500;

/// Rows an online copy reads per transaction (tests: small batches, and a
/// short pause after each, so the writers they run alongside interleave).
#[cfg(not(test))]
const COPY_BATCH: usize = WALK_BATCH;
#[cfg(test)]
const COPY_BATCH: usize = 100;

/// Between an online copy's batches the worker goes back to the runtime.
async fn between_batches() {
    tokio::task::yield_now().await;
    #[cfg(test)]
    tokio::time::sleep(Duration::from_millis(1)).await;
}

/// What a change needs from the session that asked for it.
#[derive(Debug, Clone)]
pub(crate) struct Session {
    /// The session's rules for storing values.
    pub env: Env,
    /// How long the change waits for statements and transactions using
    /// the table (`lock_wait_timeout`).
    pub wait: Duration,
    /// The logical database name (messages).
    pub db: String,
    /// The session's connection id (the servers' temporary table names in
    /// messages carry it).
    pub conn: u32,
    /// The session's account (`user`, `host`): a view's definer when the
    /// statement names none.
    pub account: (String, String),
}

/// A staged change: the engine holds the table until it is applied or
/// abandoned.
pub(crate) struct Staged {
    _guard: tokio::sync::OwnedMutexGuard<()>,
    tenant: u64,
    object: u32,
    /// The rows the servers report as copied: `None` when they report
    /// none.
    pub rows: Option<u64>,
    /// The notes and warnings converting the rows raised.
    pub conds: Vec<assign::Condition>,
    /// How many more were raised than `conds` lists (an online rewrite
    /// keeps the first [`super::nextgen::MAX_CONDITIONS`], SE2058).
    pub more: u64,
}

/// What a backfill did ([`Engine::backfill_noting`]).
#[derive(Debug, Default)]
pub(crate) struct Backfilled {
    /// The rows read.
    pub rows: u64,
    /// The calls made to the shards' leaders.
    pub calls: u64,
    /// An online rewrite's first notes and warnings, in key order.
    pub conds: Vec<assign::Condition>,
    /// How many more it raised.
    pub more: u64,
}

impl Staged {
    /// The table's object number.
    pub(crate) fn object(&self) -> u32 {
        self.object
    }
}

impl std::fmt::Debug for Staged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Staged")
            .field("tenant", &self.tenant)
            .field("object", &self.object)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

/// The index name a unique index's check, shard by shard, goes by in
/// `UnitBackfillRequest.index` (SE2050): this, then `m` (a duplicate's key
/// named as MySQL names it) or `-`, then the index's name, or
/// [`super::nextgen::ROWS`] for the unique indexes of an online rewrite's
/// next generation. No index name holds a NUL.
pub(crate) const CHECK: &str = "\u{0}check";

/// The most rows a unique index's check reads per batch (SE2050).
const CHECK_BATCH: u32 = 256;

/// How often a unique index's check reads one batch again after a read
/// met a version inside the nodes' clock uncertainty window (1213, SE2320)
/// before the change fails with it.
const CHECK_TRIES: u32 = 10;

/// Whether `e` is a 1213: a deadlock, or a read inside the clock
/// uncertainty window (`sprig_engine::txn::errors::uncertain`): a
/// read-only check reads again with a new view.
fn is_1213(e: &SprigError) -> bool {
    e.protocol().mysql_errno == 1213
}

/// Tests: per engine, how many of a unique index's batched entry reads
/// answer 1213 as an uncertain read would.
#[cfg(test)]
pub(crate) fn check_uncertain() -> &'static Mutex<HashMap<usize, u32>> {
    static F: OnceLock<Mutex<HashMap<usize, u32>>> = OnceLock::new();
    F.get_or_init(Mutex::default)
}

/// The name of a check of `inner` (see [`CHECK`]).
pub(crate) fn check_name(inner: &str, mysql: bool) -> String {
    format!("{CHECK}{}{inner}", if mysql { 'm' } else { '-' })
}

/// The index (or rewrite) a check's name names, and its MySQL naming.
pub(crate) fn check_kind(index: &str) -> Option<(&str, bool)> {
    let rest = index.strip_prefix(CHECK)?;
    let mysql = rest.starts_with('m');
    Some((rest.get(1..).unwrap_or_default(), mysql))
}

/// 1412: the statement's definition of the table is no longer the table's.
pub(crate) fn definition_changed() -> SprigError {
    SprigError::standard(
        1412,
        *b"HY000",
        "Table definition has changed, please retry transaction",
    )
}

/// 1205 for a change that waited too long for the table's users.
fn lock_wait_timeout() -> SprigError {
    SprigError::standard(
        1205,
        *b"HY000",
        "Lock wait timeout exceeded; try restarting transaction",
    )
}

/// A change that would take a row generation or key index number the
/// table still uses (SE2710): the counters are 16-bit and stop at 65,535,
/// so the next number would be a live one. Refused before anything is
/// written.
pub(crate) fn used_up(what: &str) -> SprigError {
    not_on_engine(&format!(
        "this table has used every {what} the engine can give it (65,535); recreate it: \
         CREATE TABLE ... LIKE, INSERT ... SELECT, then RENAME TABLE"
    ))
}

/// [`used_up`] for a keyspace build: its definition names an index the
/// index record lacks, and no free number is left for it. Every statement
/// on that definition (reads included) gets it, so the text says so.
pub(crate) fn unnumbered_index() -> SprigError {
    not_on_engine(
        "this table's definition names an index the engine can't number: the table has used every key index \
         number the engine can give it (65,535). Its rows are kept as they were, but statements on this \
         definition can't run until the engine can number the index",
    )
}

/// [`used_up`] when one of `fresh` (new key index numbers, in order) is
/// in use: an entry of the index record `irec` the change starts from, one
/// of the layout record's ranges, or an earlier one of `fresh`.
fn fresh_ids_free(rec: &LayoutRecord, irec: &Record, fresh: &[u16]) -> Result<()> {
    for (i, id) in fresh.iter().enumerate() {
        if irec.entries.iter().any(|e| e.id == *id)
            || rec.index_taken(*id)
            || fresh[..i].contains(id)
        {
            return Err(used_up("key index number"));
        }
    }
    Ok(())
}

/// 1205 for a change that waited too long for a split or merge of its
/// table (SE1660: a definition change doesn't start under one).
pub(crate) fn split_wait_timeout() -> SprigError {
    SprigError::standard(
        1205,
        *b"HY000",
        "Lock wait timeout exceeded; try restarting transaction (a split or merge of the table is running)",
    )
}

fn errno(e: &SprigError) -> Option<u16> {
    match e.kind {
        ErrorKind::Standard { errno, .. } => Some(errno),
        _ => None,
    }
}

/// Whether a value of `from` is given to `to`'s store rules as it is (the
/// two are numbers, or byte strings, or dates and times); otherwise it is
/// given as its text.
fn direct(from: ColType, to: ColType) -> bool {
    let numeric = |f: Family| matches!(f, Family::Integer | Family::Decimal | Family::Float);
    let (a, b) = (Family::of(from), Family::of(to));
    (numeric(a) && numeric(b))
        || (matches!(a, Family::Binary | Family::Geometry)
            && matches!(b, Family::Binary | Family::Geometry))
        || (a == Family::Temporal && b == Family::Temporal)
}

/// The statement's time as column `c` stores it.
fn now_for(c: &Column, now: (i64, u32), tz: i32) -> Datum {
    let cut = |fsp: u8| {
        let unit = 10u32.pow(6 - u32::from(fsp.min(6)));
        sprig_engine::row::Timestamp::new(
            u32::try_from(now.0).unwrap_or(u32::MAX),
            now.1 - now.1 % unit,
        )
    };
    match c.ty {
        ColType::DateTime { fsp } => Datum::DateTime(temporal::from_timestamp(cut(fsp), tz)),
        ColType::Timestamp { fsp } => Datum::Timestamp(cut(fsp)),
        _ => c.implicit_default(),
    }
}

/// 1062 for a new key that two rows share, as each server names the key
/// (MySQL with the table's name before it).
fn duplicate(cv: &Convert<'_>, cols: &[usize], row: &[Datum], key: &str) -> SprigError {
    if cv.sess.env.mysql {
        exec::duplicate(cv.d1, cols, row, &format!("{}.{key}", cv.d1.name))
    } else {
        exec::duplicate(cv.d1, cols, row, key)
    }
}

/// Converting the rows of one change.
struct Convert<'a> {
    d0: &'a TableDef,
    d1: &'a TableDef,
    plan: &'a Plan,
    sess: &'a Session,
    /// Conditions raised so far (outside strict mode).
    conds: Vec<assign::Condition>,
    /// The `CHECK` constraints of `d1` every row must pass (positions in
    /// its list): the ones the statement added.
    validate: Vec<usize>,
    /// The statement's time.
    now: (i64, u32),
    /// Every column of the new definition is the old one at its place,
    /// with its type: rows are the same under both.
    unchanged: bool,
}

impl Convert<'_> {
    /// The row of the new definition for `old`, row number `n` (from 1).
    fn row(&mut self, old: &[Datum], n: u64) -> Result<Vec<Datum>> {
        let mut out = Vec::with_capacity(self.plan.src.len());
        let mut computed = false;
        for (j, s) in self.plan.src.iter().enumerate() {
            let c1 = &self.d1.columns[j];
            out.push(match *s {
                Src::Added => self.plan.ver.cols[j].missing.clone(),
                Src::Computed => {
                    computed = true;
                    Datum::Null
                }
                Src::Kept(i) => {
                    let v = old[i].clone();
                    if c1.ty.check(&v).is_ok() {
                        v
                    } else {
                        assign::constant(c1, v).ok_or_else(|| {
                            SprigError::internal("engine: a widened value doesn't fit its column")
                        })?
                    }
                }
                Src::Converted(i) => self.value(&self.d0.columns[i], c1, &old[i], n)?,
            });
        }
        if computed || !self.validate.is_empty() || !self.d1.generated_cols.is_empty() {
            let a = Args {
                params: &[],
                param_bytes: &[],
                env: self.sess.env,
                now: std::sync::OnceLock::from(self.now),
                conds: crate::engine::expr::Conds::default(),
            };
            // New columns whose DEFAULT is an expression over the row, and
            // the generated columns (all of them: the columns they read
            // may have changed).
            for (j, s) in self.plan.src.iter().enumerate() {
                let c1 = &self.d1.columns[j];
                if *s != Src::Computed && c1.generated.is_none() {
                    continue;
                }
                // A functional key part's hidden column (3306) that can't
                // take a row's value: MySQL's 3751 (3752) naming the index,
                // which an `ALTER TABLE` reports at row 1 (mysql:8.4.11).
                let fx = |e| super::exec::fx_error(self.d1, j, e, 1, &a);
                let v = match (&c1.generated, &c1.default) {
                    (Some(g), _) => expr::eval(&g.expr, &out, &a).map_err(fx)?,
                    (None, Some(ColDefault::Expr(d))) => expr::eval(&d.expr, &out, &a)?,
                    _ => now_for(c1, self.now, assign::zone(self.sess.env).unwrap_or(0)),
                };
                let mut cx = Store {
                    env: self.sess.env,
                    db: self.sess.db.as_bytes(),
                    table: &self.d1.name,
                    row: usize::try_from(n).unwrap_or(usize::MAX),
                    conds: &mut self.conds,
                };
                out[j] = assign::store(&mut cx, c1, v).map_err(fx)?;
            }
            // The constraints the statement added.
            if !self.validate.is_empty()
                && let Some(ch) = self.d1.failed_check(&out, &a, Some(&self.validate))?
            {
                return Err(self.d1.check_error(ch, &self.sess.db, self.sess.env.mysql));
            }
        }
        Ok(out)
    }

    /// The checks MariaDB makes of a changed column's types before any
    /// row (a table with no rows is refused too): a `UUID`, `INET4` or
    /// `INET6` column becoming a number, a date or time, `BIT` or another
    /// of these types it can't take, or such a column made from one, is
    /// 4078 (a warning outside strict mode, and the rows are converted
    /// from their text).
    fn types_check(&mut self) -> Result<()> {
        for (j, s) in self.plan.src.iter().enumerate() {
            let Src::Converted(i) = *s else {
                continue;
            };
            let (c0, c1) = (&self.d0.columns[i], &self.d1.columns[j]);
            let from = assign::type_name(c0.ty);
            let mut cx = Store {
                env: self.sess.env,
                db: self.sess.db.as_bytes(),
                table: &self.d1.name,
                row: 1,
                conds: &mut self.conds,
            };
            match (c0.ty, c1.ty) {
                _ if c1.vector.is_some() => assign::check_source(&mut cx, c1, from.as_deref())?,
                (_, ColType::Fbt(_)) => assign::check_source(&mut cx, c1, from.as_deref())?,
                (ColType::Fbt(f), to) => {
                    if let Some(to) = assign::type_name(to) {
                        assign::refuse_cast(&mut cx, c1, f.name(), &to)?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// One value of column `c0` as column `c1` stores it.
    fn value(&mut self, c0: &Column, c1: &Column, v: &Datum, n: u64) -> Result<Datum> {
        let mysql = self.sess.env.mysql;
        if v.is_null() {
            if c1.nullable {
                return Ok(Datum::Null);
            }
            // NULL into a column that becomes NOT NULL.
            // (MySQL words it differently when it changes the table in
            // place.)
            return Err(if mysql && !self.plan.reports_rows {
                SprigError::standard(1138, *b"22004", "Invalid use of NULL value")
            } else {
                SprigError::standard(
                    1265,
                    *b"01000",
                    format!("Data truncated for column '{}' at row {n}", c1.name),
                )
            });
        }
        // A vector of other dimensions: padded with zeros or cut (1265).
        if let (Some(_), Some(n1), Datum::Bytes(b)) = (c0.vector, c1.vector, v) {
            let mut cx = Store {
                env: self.sess.env,
                db: self.sess.db.as_bytes(),
                table: &self.d1.name,
                row: usize::try_from(n).unwrap_or(usize::MAX),
                conds: &mut self.conds,
            };
            return assign::resize_vector(&mut cx, c1, b, n1);
        }
        let utf8 = meta::Results {
            cs: Some(meta::ResultsCs { id: 224, mbmax: 4 }),
            mysql,
        };
        let text = meta::text_in(c0, v, &self.sess.env, utf8).unwrap_or_default();
        let input = match (c0.ty, Family::of(c1.ty), v) {
            // A UUID or address into a byte string: its bytes as written.
            (ColType::Fbt(f), Family::Binary, Datum::Bytes(b)) => {
                Datum::Bytes(Bytes::from(f.written(b)))
            }
            // A byte string into one of them: its bytes, as an INSERT
            // gives them (the type's length, else 1292).
            (from, Family::Fixed, Datum::Bytes(_)) if Family::of(from) == Family::Binary => {
                v.clone()
            }
            _ if direct(c0.ty, c1.ty) => v.clone(),
            _ => Datum::Str(text.clone()),
        };
        let mut cx = Store {
            env: self.sess.env,
            db: self.sess.db.as_bytes(),
            table: &self.d1.name,
            row: usize::try_from(n).unwrap_or(usize::MAX),
            conds: &mut self.conds,
        };
        assign::store(&mut cx, c1, input).map_err(|e| {
            // The servers word some errors of a table copy differently
            // from an INSERT's.
            match errno(&e) {
                // Too long for a column of the same kind (VARCHAR to
                // VARCHAR, CHAR to CHAR, VARBINARY to VARBINARY).
                Some(1406)
                    if matches!(
                        (c0.ty, c1.ty),
                        (ColType::VarChar { .. }, ColType::VarChar { .. })
                            | (ColType::Char { .. }, ColType::Char { .. })
                            | (ColType::VarBinary { .. }, ColType::VarBinary { .. })
                            | (ColType::Binary { .. }, ColType::Binary { .. })
                    ) =>
                {
                    SprigError::standard(
                        1265,
                        *b"01000",
                        format!("Data truncated for column '{}' at row {n}", c1.name),
                    )
                }
                Some(1366) if !mysql => {
                    let what = match Family::of(c1.ty) {
                        Family::Integer => "INTEGER",
                        Family::Decimal => "DECIMAL",
                        Family::Float => "DOUBLE",
                        _ => return e,
                    };
                    SprigError::standard(
                        1292,
                        *b"22007",
                        format!(
                            "Truncated incorrect {what} value: '{}'",
                            String::from_utf8_lossy(&text)
                        ),
                    )
                }
                _ => e,
            }
        })
    }
}

/// Writes the copy of row `new` and its entries in every index of `cv`'s
/// new definition: `false` (nothing written) when another row holds its
/// primary key or a unique value and `strict` is off; 1062 when it is on.
async fn put_copy(
    tx: &mut super::store::Tx,
    sp1: &Space,
    cv: &Convert<'_>,
    new: &[Datum],
    strict: bool,
) -> Result<bool> {
    let d1 = cv.d1;
    let undo = tx.savepoint();
    let key = keys::row_key_of(sp1, d1, new)
        .ok_or_else(|| SprigError::internal("engine: a key value of the wrong type"))?;
    if !tx
        .insert(Bytes::from(key), row::encode(d1, sp1, new)?, false)
        .await?
    {
        if strict {
            return Err(duplicate(cv, &d1.pk, new, &d1.pk_name));
        }
        tx.rollback_to(undo);
        return Ok(false);
    }
    for ix in 0..d1.indexes.len() {
        let x = &d1.indexes[ix];
        let Some((k, val)) = keys::index_entry(sp1, d1, ix, new) else {
            return Err(SprigError::internal(
                "engine: an index value of the wrong type",
            ));
        };
        if x.unique && !x.cols.iter().any(|&c| new[c].is_null()) {
            if !tx.insert(Bytes::from(k), val, false).await? {
                if strict {
                    return Err(duplicate(cv, &x.cols, new, &x.name));
                }
                tx.rollback_to(undo);
                return Ok(false);
            }
        } else {
            tx.put_new(Bytes::from(k), val).await?;
        }
    }
    Ok(true)
}

impl Engine {
    fn read_layout(&self, tenant: u64, object: u32) -> Result<Option<LayoutRecord>> {
        let mut tx = self.begin(TxnOptions::default())?;
        match tx.get(&keys::layout_key(tenant, object))? {
            None => Ok(None),
            Some(raw) => LayoutRecord::decode(&raw).map(Some).ok_or_else(|| {
                SprigError::internal("engine: a table's layout record doesn't decode")
            }),
        }
    }

    async fn write_layout(&self, tenant: u64, object: u32, rec: &LayoutRecord) -> Result<()> {
        let mut tx = self.begin(TxnOptions::default())?;
        tx.put_new(Bytes::from(keys::layout_key(tenant, object)), rec.encode())
            .await?;
        tx.finish().await
    }

    /// Deletes every key starting with `prefix`, a batch per transaction.
    pub(super) async fn clear(&self, prefix: &[u8]) -> Result<()> {
        let end = keys::prefix_end(prefix);
        loop {
            let mut tx = self.begin(TxnOptions::default())?;
            let batch = tx.scan(prefix, &end, false, WALK_BATCH)?;
            let n = batch.len();
            for (k, _) in batch {
                tx.delete(k).await?;
            }
            tx.finish().await?;
            // The durability wait may be ready at once (syncs off).
            tokio::task::yield_now().await;
            if n < WALK_BATCH {
                return Ok(());
            }
        }
    }

    /// Deletes the record's garbage ranges and writes it without them. The
    /// ranges a background pass deletes stay in the record for it
    /// (SE2055: a later change of the table deleted a big old generation
    /// inline again, while the pass deleted it too).
    async fn collect(&self, tenant: u64, object: u32, rec: &mut LayoutRecord) -> Result<()> {
        if rec.garbage.is_empty() {
            return Ok(());
        }
        let mine: Vec<(u8, u16)> = {
            let theirs =
                deferred_ranges((self.id(), tenant, object), &rec.garbage).unwrap_or_default();
            rec.garbage
                .iter()
                .copied()
                .filter(|g| !theirs.contains(g))
                .collect()
        };
        if mine.is_empty() {
            return Ok(());
        }
        for &(k, id) in &mine {
            let mut p = keys::rows_prefix(tenant, object, id);
            p[16] = k;
            // Boxed: this sits in every statement's future (the table's
            // layout is read under its lock), which clippy bounds.
            Box::pin(self.clear(&p)).await?;
        }
        rec.garbage.retain(|g| !mine.contains(g));
        self.write_layout(tenant, object, rec).await
    }

    /// Forgets what the engine keeps in memory about a table.
    fn forget(&self, tenant: u64, object: u32) {
        self.spaces
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(tenant, object));
        self.autoinc
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(tenant, object));
    }

    /// The row layout of `def` (the caller holds the records' lock): from
    /// the table's layout record, after applying a pending change this
    /// definition is the result of.
    ///
    /// # Errors
    /// 1412 for a definition older than the table's; the store's.
    pub(super) async fn layout_of(
        &self,
        tenant: u64,
        object: u32,
        def: &TableDef,
    ) -> Result<Layout> {
        let Some(mut rec) = self.read_layout(tenant, object)? else {
            return Ok(Layout::first(def));
        };
        let promote = rec.pending.as_ref().is_some_and(|p| {
            def.version > p.base
                && p.ver.matches(def)
                && p.indexes.entries.len() == def.index_sigs.len()
                && def
                    .index_sigs
                    .iter()
                    .all(|s| p.indexes.entries.iter().any(|e| e.sig == *s))
        });
        if promote {
            if let Some(p) = rec.promote() {
                rec.at = def.version;
                let mut tx = self.begin(TxnOptions::default())?;
                tx.put_new(Bytes::from(keys::layout_key(tenant, object)), rec.encode())
                    .await?;
                tx.put_new(
                    Bytes::from(keys::index_record_key(tenant, object)),
                    p.indexes.encode(),
                )
                .await?;
                tx.finish().await?;
            }
            self.forget(tenant, object);
        }
        // An online rewrite's switch leaves the old generation to a paced
        // pass of its own ([`Engine::collect_deferred`]): deleting millions
        // of keys here held the table for most of an hour (SE2004).
        if !deferred_here(self.id(), tenant, object) {
            self.collect(tenant, object, &mut rec).await?;
        }
        if def.version < rec.at {
            return Err(definition_changed());
        }
        if !rec.current.matches(def) {
            // A definition the engine wasn't told about: its columns are
            // matched by name, and must read through.
            let p = alter::plan(
                &rec.current,
                None,
                def,
                None,
                rec.next_col,
                &alter::plain_missing,
            );
            if p.convert {
                return Err(definition_changed());
            }
            let old = std::mem::replace(&mut rec.current, p.ver);
            if old.version != rec.current.version {
                rec.older.push(old);
            }
            rec.next_col = p.next_col;
            rec.at = def.version;
            self.write_layout(tenant, object, &rec).await?;
        }
        let mut l = rec.layout(def.version)?;
        // The next generation an online rewrite builds, which the writers
        // of a definition naming its state keep (SE1665).
        if let (Some(state), Some(b)) = (def.next_gen, &rec.building) {
            l.next = Some(Arc::new(super::nextgen::NextGen::load(
                tenant, object, def, b, state,
            )?));
        }
        Ok(l)
    }

    /// [`super::nextgen`]'s roll back: the next generation's keys become
    /// the table's garbage, and are deleted with the table let go (no
    /// statement reads that generation). Deleting them held the table, so
    /// the change run again after a rolled-back rewrite waited for the
    /// deletion (SE2056, as SE2055 for a stopped copy).
    pub(super) async fn discard_building_unheld(&self, tenant: u64, object: u32) -> Result<()> {
        let at = (self.id(), tenant, object);
        let ranges = {
            let _held = self.table_lock(tenant, object).lock_owned().await;
            let Some(mut rec) = self.read_layout(tenant, object)? else {
                return Ok(());
            };
            let Some(b) = rec.building.take() else {
                return Ok(());
            };
            let ranges = b.ranges();
            rec.garbage.extend(ranges.iter().copied());
            self.write_layout(tenant, object, &rec).await?;
            self.forget(tenant, object);
            // A statement's own collection leaves them from here on.
            claim(at, &ranges);
            ranges
        };
        let r = Box::pin(self.delete_unheld(tenant, object, &ranges, Duration::ZERO)).await;
        let _held = self.table_lock(tenant, object).lock_owned().await;
        unclaim(at, &ranges);
        if r.is_ok()
            && let Some(mut now) = self.read_layout(tenant, object)?
        {
            now.garbage.retain(|g| !ranges.contains(g));
            self.write_layout(tenant, object, &now).await?;
        }
        r
    }

    /// The garbage an online rewrite's switch left (SE2004): each range
    /// deleted a batch per transaction, pausing `pause` between batches,
    /// without holding the table (no statement reads those keys any more);
    /// then, holding it, the record drops the ranges deleted. Later
    /// statements collect inline again.
    ///
    /// # Errors
    /// The store's (the ranges stay in the record: the next statement that
    /// builds the table's keyspace deletes them).
    pub(crate) async fn collect_deferred(
        &self,
        tenant: u64,
        object: u32,
        pause: Duration,
    ) -> Result<()> {
        let r = async {
            let Some(rec) = self.read_layout(tenant, object)? else {
                return Ok(());
            };
            let ranges = rec.garbage.clone();
            if ranges.is_empty() {
                return Ok(());
            }
            // From now on these are this pass's: a statement's own
            // collection leaves them (and deletes any added later).
            if let Some(owned) = deferred()
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_mut(&(self.id(), tenant, object))
            {
                match owned {
                    Some(v) => {
                        let more: Vec<_> =
                            ranges.iter().copied().filter(|g| !v.contains(g)).collect();
                        v.extend(more);
                    }
                    None => *owned = Some(ranges.clone()),
                }
            }
            self.delete_unheld(tenant, object, &ranges, pause).await?;
            let _held = self.table_lock(tenant, object).lock_owned().await;
            if let Some(mut now) = self.read_layout(tenant, object)? {
                now.garbage.retain(|g| !ranges.contains(g));
                self.write_layout(tenant, object, &now).await?;
            }
            Ok(())
        }
        .await;
        self.undefer(tenant, object);
        r
    }

    /// Deletes garbage `ranges` of table `object` a batch per transaction,
    /// pausing `pause` between batches, without holding the table: no
    /// statement reads those keys any more.
    ///
    /// # Errors
    /// The store's (the ranges stay in the table's layout record).
    async fn delete_unheld(
        &self,
        tenant: u64,
        object: u32,
        ranges: &[(u8, u16)],
        pause: Duration,
    ) -> Result<()> {
        for (k, id) in ranges {
            let mut p = keys::rows_prefix(tenant, object, *id);
            p[16] = *k;
            let end = keys::prefix_end(&p);
            let mut tries = 0u32;
            loop {
                let r = async {
                    let mut tx = self.begin(TxnOptions::default())?;
                    let batch = tx.scan(&p, &end, false, WALK_BATCH)?;
                    let n = batch.len();
                    for (k, _) in batch {
                        tx.delete(k).await?;
                    }
                    tx.finish().await?;
                    Ok::<usize, SprigError>(n)
                }
                .await;
                // A shard led elsewhere (its first write pulls it home,
                // SE1600), a conflict: the batch again, a while longer.
                let n = match r {
                    Ok(n) => n,
                    Err(e)
                        if e.retryable || e.code() == Some(sprig_common::SprigCode::ShardMoved) =>
                    {
                        tries += 1;
                        if tries > 600 {
                            return Err(e);
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                tries = 0;
                if n < WALK_BATCH {
                    break;
                }
                if pause.is_zero() {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(pause).await;
                }
            }
        }
        Ok(())
    }

    /// Table `object`'s garbage is left to a background pass
    /// ([`Self::collect_deferred`]) until [`Self::undefer`]: a copy's
    /// switch, whose old generation is deleted after the statement
    /// answers (SE2055).
    pub(crate) fn defer(&self, tenant: u64, object: u32) {
        deferred()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((self.id(), tenant, object), None);
    }

    /// Table `object`'s garbage is collected inline again (a rewrite's
    /// switch that didn't finish, or its pass ended).
    pub(crate) fn undefer(&self, tenant: u64, object: u32) {
        deferred()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(self.id(), tenant, object));
    }

    /// Waits up to `wait` while table `object` builds a next generation
    /// (SE1665) for a change that isn't one of that rewrite's own steps.
    async fn wait_building_done(&self, tenant: u64, object: u32, wait: Duration) -> Result<()> {
        if GEN_STATE.try_with(|_| ()).is_ok() || REWRITE.try_with(|_| ()).is_ok() {
            return Ok(());
        }
        let deadline = Instant::now() + wait;
        while self
            .read_layout(tenant, object)?
            .is_some_and(|r| r.building.is_some())
        {
            if Instant::now() >= deadline {
                return Err(SprigError::standard(
                    1205,
                    *b"HY000",
                    "Lock wait timeout exceeded; try restarting transaction (an online change of the table is running)",
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }

    /// Makes later statements on the table wait for the caller (which
    /// holds the table's lock), then waits until no statement or
    /// transaction uses the table through the keyspace `sp` was taken from
    /// or an entry an older definition left (SE2535).
    /// When they don't finish in time the table is left as it was.
    async fn quiesce(&self, sp: &Space, wait: Duration) -> Result<()> {
        let key = (sp.tenant, sp.object);
        let removed = self
            .spaces
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&key);
        // The users of the keyspace `sp` was taken from, the caller's `sp`
        // among them: counted over the cache entry's index numbers and
        // their per-thread copies while this function holds the entry.
        let grouped = removed.as_ref().is_some_and(|c| c.holds(&sp.ids));
        // The users of entries an older definition left (SE2535) count
        // too, those whose commits fail aside. When the caller's own entry
        // is among them it is counted there once (SE2634): with its
        // users when they count, as the caller alone when they don't.
        let users = |removed: &Option<super::Cached>| {
            let (retired, mine) = self.retired_users(sp.tenant, sp.object, &sp.ids);
            let own = match (removed, mine) {
                (Some(c), _) if grouped => c.users(),
                (_, Some(true)) => 0,
                (_, Some(false)) => 1,
                (_, None) => Arc::strong_count(&sp.ids),
            };
            own + retired
        };
        let deadline = Instant::now() + wait;
        while users(&removed) > 1 {
            if Instant::now() >= deadline {
                if let Some(c) = removed {
                    self.spaces
                        .write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(key, c);
                }
                return Err(lock_wait_timeout());
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    }

    /// [`Self::quiesce`], for the engine's tests.
    #[cfg(test)]
    pub(crate) async fn quiesce_for_test(&self, sp: &Space, wait: Duration) -> Result<()> {
        self.quiesce(sp, wait).await
    }

    /// The table's rows: how many there are.
    async fn count_rows(&self, sp: &Space) -> Result<u64> {
        let p = sp.rows();
        let end = keys::prefix_end(&p);
        let mut lo = p;
        let mut n = 0u64;
        let mut tx = self.begin(TxnOptions::default())?;
        let mut pace = Pace::default();
        loop {
            let batch = tx.scan(&lo, &end, false, WALK_BATCH)?;
            n += batch.len() as u64;
            pace.add(batch.len()).await;
            match batch.last() {
                Some((k, _)) if batch.len() == WALK_BATCH => lo = keys::prefix_end(k),
                _ => return Ok(n),
            }
        }
    }

    /// Writes every row of `sp0` (definition `d0`) into `sp1` (definition
    /// `d1`) as `cv` converts it: with its entries in every index of `d1`
    /// when `copy`, else its entries in indexes `build` only (the rows stay
    /// where they are). Returns the number of rows.
    async fn carry(
        &self,
        sp0: &Space,
        sp1: &Space,
        cv: &mut Convert<'_>,
        copy: bool,
        build: &[usize],
    ) -> Result<u64> {
        let (d0, d1) = (cv.d0, cv.d1);
        let p = sp0.rows();
        let end = keys::prefix_end(&p);
        let mut lo = p;
        let mut n = 0u64;
        // One wait for durability, for the last batch.
        let last = loop {
            let mut tx = self.begin(TxnOptions::default())?;
            let batch = tx.scan(&lo, &end, false, WALK_BATCH)?;
            for (k, v) in &batch {
                n += 1;
                let old = row::decode(d0, sp0, k, v)?;
                // A table keyed by a hidden row number keeps each row's
                // number; one that loses its primary key numbers its rows
                // in the old key's order.
                let hidden = d1.hidden.then(|| match old.get(d0.columns.len()) {
                    Some(h) if d0.hidden => h.clone(),
                    _ => Datum::UInt(n),
                });
                // A new index over unchanged columns takes the row as it is.
                let mut new = if cv.unchanged { old } else { cv.row(&old, n)? };
                new.truncate(d1.columns.len());
                if let Some(h) = hidden {
                    new.push(h);
                }
                if copy {
                    let key = keys::row_key_of(sp1, d1, &new).ok_or_else(|| {
                        SprigError::internal("engine: a key value of the wrong type")
                    })?;
                    if !tx
                        .insert(Bytes::from(key), row::encode(d1, sp1, &new)?, false)
                        .await?
                    {
                        return Err(duplicate(cv, &d1.pk, &new, &d1.pk_name));
                    }
                }
                for ix in 0..d1.indexes.len() {
                    if !copy && !build.contains(&ix) {
                        continue;
                    }
                    let x = &d1.indexes[ix];
                    let Some((k, val)) = keys::index_entry(sp1, d1, ix, &new) else {
                        return Err(SprigError::internal(
                            "engine: an index value of the wrong type",
                        ));
                    };
                    if x.unique && !x.cols.iter().any(|&c| new[c].is_null()) {
                        if !tx.insert(Bytes::from(k), val, false).await? {
                            return Err(duplicate(cv, &x.cols, &new, &x.name));
                        }
                    } else {
                        tx.put_new(Bytes::from(k), val).await?;
                    }
                }
            }
            let queued = tx.commit_queued()?;
            // Between batches the worker goes back to the runtime (see
            // `Engine::build`).
            tokio::task::yield_now().await;
            match batch.last() {
                Some((k, _)) if batch.len() == WALK_BATCH => lo = keys::prefix_end(k),
                _ => break queued,
            }
        };
        last.wait_async().await?;
        Ok(n)
    }

    /// Step 1 of a definition change from `d0` to `d1` (what the MariaDB
    /// copy of the table now is), which statement `alter` made.
    ///
    /// # Errors
    /// The servers' errors for rows the new definition can't hold (1264,
    /// 1265, 1138, 1292, 1062 ...); 1205 when the table's users don't
    /// finish in time; 39960 for a change the engine doesn't make yet.
    /// Nothing is changed then.
    #[allow(clippy::too_many_lines)] // the steps of one change, in order
    pub(crate) async fn alter_stage(
        &self,
        tenant: u64,
        d0: &TableDef,
        d1: &TableDef,
        alter: &Alter,
        sess: &Session,
    ) -> Result<Staged> {
        let object = object_of(d0)?;
        // An online rewrite's next generation (SE1665) is built first:
        // only its own steps change the table meanwhile.
        self.wait_building_done(tenant, object, sess.wait).await?;
        let guard = self.table_lock(tenant, object).lock_owned().await;
        // The table as the old definition has it (an earlier change the
        // catalog published is applied first).
        let sp0 = match self.cached(tenant, object, d0) {
            Some(sp) => sp,
            None => self.space_locked(tenant, object, d0).await?,
        };
        // A split or merge of the table finishes first (SE1660); it, for
        // its part, refuses to start while the table has a change in
        // flight.
        self.wait_split_done(tenant, object, sess.wait).await?;
        // The change waits for the statements and transactions that use
        // the table, and later ones wait for it: no other statement uses
        // the table from here on.
        self.quiesce(&sp0, sess.wait).await?;
        let mut rec = self
            .read_layout(tenant, object)?
            .unwrap_or_else(|| LayoutRecord::first(d0));
        // A rewrite began between the wait above and the lock.
        if rec.building.is_some()
            && GEN_STATE.try_with(|_| ()).is_err()
            && REWRITE.try_with(|_| ()).is_err()
        {
            return Err(lock_wait_timeout());
        }
        // An earlier change that was staged and never published.
        if rec.pending.is_some() {
            rec.discard();
            self.collect(tenant, object, &mut rec).await?;
        }
        // What an online copy a stopped process of this node ran wrote.
        self.copy_leftovers(tenant, object, &mut rec).await?;
        let now = temporal::now();
        let tz = assign::zone(sess.env).unwrap_or(0);
        let env = sess.env;
        let mut plan = alter::plan(
            &rec.current,
            Some(d0),
            d1,
            Some(alter),
            rec.next_col,
            &|c| match &c.default {
                // The statement's time, the same for every row.
                Some(ColDefault::Now) => Some(now_for(c, now, tz)),
                // An expression with one value: worked out now.
                Some(ColDefault::Expr(d)) if d.constant => {
                    let a = Args {
                        params: &[],
                        param_bytes: &[],
                        env,
                        now: std::sync::OnceLock::from(now),
                        conds: crate::engine::expr::Conds::default(),
                    };
                    expr::eval(&d.expr, &[], &a)
                        .ok()
                        .and_then(|v| assign::constant(c, v))
                }
                _ => alter::plain_missing(c),
            },
        );
        // The `CHECK` constraints the statement adds must hold for the
        // rows there are. (MariaDB doesn't judge a column's own check
        // added by `MODIFY`; MySQL does.)
        let validate: Vec<usize> = d1
            .checks
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                !d0.checks
                    .iter()
                    .any(|o| o.name == c.name && o.text == c.text)
                    && (env.mysql || c.column.is_none())
            })
            .map(|(i, _)| i)
            .collect();
        // Both servers copy the table to add a constraint; MySQL also for
        // a new column whose DEFAULT is an expression.
        if alter.specs.contains(&alter::Spec::AddCheck)
            || (env.mysql
                && plan.src.iter().zip(&d1.columns).any(|(s, c)| {
                    *s == Src::Added && matches!(c.default, Some(ColDefault::Expr(_)))
                }))
        {
            plan.reports_rows = true;
        }
        // A table that loses its primary key (the hidden row number takes
        // over) is copied on both servers: nothing else can key it in place.
        if d1.hidden && !d0.hidden {
            plan.reports_rows = true;
        }
        // Partitioning made or removed: both servers copy the table (and
        // report its rows); a rehash (`COALESCE`, `ADD PARTITION
        // PARTITIONS n`) reports them on MariaDB only; dropping, adding or
        // reorganizing RANGE / LIST partitions doesn't.
        if alter.specs.iter().any(|s| {
            matches!(s, alter::Spec::Other(o)
                if o.starts_with("PARTITION BY")
                    || o.starts_with("REMOVE PARTITIONING")
                    || (!sess.env.mysql
                        && (o.starts_with("COALESCE PARTITION")
                            || o == "ADD PARTITION PARTITIONS")))
        }) {
            plan.reports_rows = true;
        }
        if sess.env.mysql {
            alter::mysql_clauses(alter, &plan)?;
        } else {
            let tightens = plan.src.iter().zip(&d1.columns).any(|(s, c)| match s {
                Src::Kept(i) | Src::Converted(i) => d0.columns[*i].nullable && !c.nullable,
                _ => false,
            });
            alter::mariadb_clauses(alter, &plan, tightens)?;
        }
        for (j, s) in plan.src.iter().enumerate() {
            let c = &d1.columns[j];
            if *s == Src::Added && c.auto_inc {
                return Err(not_on_engine(
                    "adding an AUTO_INCREMENT column to a table (its rows would need numbers)",
                ));
            }
        }
        let rekey = alter::rekeys(d0, &rec.current, d1, &plan);
        // A `FULLTEXT` or vector key over a generated column that rows of
        // an older column list lack (added `VIRTUAL`, worked out when
        // read): those keys' indexes read the stored rows themselves, so
        // the rows are copied with the value stored.
        let mut indexed_apart = d1
            .fulltext
            .iter()
            .flat_map(|k| k.cols.iter().copied())
            .chain(d1.vectors.iter().map(|v| v.col));
        let materialize = indexed_apart.any(|ci| {
            d1.columns.get(ci).is_some_and(|c| c.generated.is_some())
                && plan.ver.cols.get(ci).is_some_and(|vc| {
                    std::iter::once(&rec.current)
                        .chain(&rec.older)
                        .any(|v| !v.cols.iter().any(|o| o.id == vc.id))
                })
        });
        let copy = plan.convert || rekey || sp0.first_format || materialize;
        if copy && plan.ver.version == rec.current.version {
            plan.ver.version = rec.current.version.saturating_add(1);
        }
        let keep = if copy {
            vec![None; d1.indexes.len()]
        } else {
            alter::kept_indexes(d0, &rec.current, d1, &plan, Some(alter))
        };
        // Key index numbers: kept for the indexes whose entries stay, new
        // for the others.
        let rk = Bytes::from(keys::index_record_key(tenant, object));
        let mut tx = self.begin(TxnOptions::default())?;
        let irec = match tx.get(&rk)? {
            Some(raw) => Record::decode(&raw).ok_or_else(|| {
                SprigError::internal("engine: a table's index record doesn't decode")
            })?,
            None => Record::default(),
        };
        drop(tx);
        let mut next = irec.next.max(1);
        let mut entries = Vec::with_capacity(d1.indexes.len());
        let mut built = Vec::new();
        let mut fresh = Vec::new();
        for (q, sig) in d1.index_sigs.iter().enumerate() {
            let id = if let Some(o) = keep[q] {
                sp0.ids[o]
            } else {
                let id = next;
                next = next.saturating_add(1);
                built.push((id, d1.indexes[q].unique));
                fresh.push(q);
                id
            };
            entries.push(Entry {
                id,
                sig: sig.clone(),
            });
        }
        let dropped: Vec<(u16, bool)> = sp0
            .ids
            .iter()
            .zip(&d0.indexes)
            .filter(|(id, _)| !entries.iter().any(|e| e.id == **id))
            .map(|(id, x)| (*id, x.unique))
            .collect();
        let new_gen = copy.then_some(rec.next_gen);
        // A number the table still uses would put the change's keys over
        // live ones, or list live keys as garbage (SE2710). A rewrite's
        // switch takes none: it uses the numbers its prepare took.
        let switching = REWRITE
            .try_with(|rw| rw.lock().unwrap_or_else(PoisonError::into_inner).switch)
            .unwrap_or(false);
        if !switching {
            if new_gen.is_some_and(|g| rec.gen_taken(g)) {
                return Err(used_up("row generation"));
            }
            let fresh_ids: Vec<u16> = built.iter().map(|&(id, _)| id).collect();
            fresh_ids_free(&rec, &irec, &fresh_ids)?;
        }
        // A change that copies the rows under the same primary key, or only
        // checks them against new constraints, does so without holding the
        // table: writes go on, and the rows they change are copied again
        // (see `carry_online`). `LOCK = SHARED | EXCLUSIVE` asks for the
        // table to be held, and online index builds have their own way.
        let index_build =
            ONLINE_BUILD.try_with(|()| ()).is_ok() || USER_ONLINE.try_with(|_| ()).is_ok();
        let copy_online = !index_build
            && !matches!(alter.lock.as_deref(), Some("SHARED" | "EXCLUSIVE"))
            && if copy {
                !rekey && !sp0.first_format && d0.hidden == d1.hidden
            } else {
                built.is_empty() && !validate.is_empty()
            };
        // N2 M16 step 5b (SE1665): a rewrite made online across nodes and
        // shards prepares the next generation here, and switches to it
        // once it is built (`super::nextgen`).
        if let Ok(rw) = REWRITE.try_with(Arc::clone) {
            let switch = rw.lock().unwrap_or_else(PoisonError::into_inner).switch;
            if switch {
                return self
                    .rewrite_switch(guard, tenant, object, d0, d1, &plan, rec, &rw)
                    .await;
            }
            // Outside strict mode too: the backfill counts the conditions
            // its conversions raise, and the switch reports them (SE2058).
            let eligible = copy
                && copy_online
                && !d0.hidden
                && !d1.hidden
                && d0.pk_name == "PRIMARY"
                && d1.pk_name == "PRIMARY"
                && d0.partition.is_none()
                && d1.partition.is_none()
                && d1.fulltext.is_empty()
                && d1.vectors.is_empty()
                && rec.building.is_none()
                && new_gen.is_some();
            if eligible {
                let b = super::layout::Building {
                    generation: new_gen.unwrap_or_default(),
                    base: d0.version,
                    text: String::new(),
                    ver: plan.ver.clone(),
                    src: plan.src.clone(),
                    reports_rows: plan.reports_rows,
                    env: sess.env,
                    db: sess.db.clone(),
                    now,
                    validate,
                    indexes: Record { next, entries },
                    dropped,
                };
                return self
                    .rewrite_prepare(
                        guard, tenant, object, d0, d1, &plan, &irec, rec, b, sess, &rw,
                    )
                    .await;
            }
        }
        // What this step is about to write is garbage until the change is
        // recorded as pending (a crash in between leaves nothing behind
        // that the next change wouldn't delete). An online copy lists it
        // in its own record instead: the table's statements go on meanwhile,
        // and they delete the garbage the layout record names.
        if !built.is_empty() || copy || !validate.is_empty() {
            let mut reserve = rec.clone();
            let mut ranges = Vec::new();
            for (id, unique) in &built {
                ranges.push((
                    if *unique {
                        kind::UNIQUE
                    } else {
                        kind::SECONDARY
                    },
                    *id,
                ));
            }
            if let Some(g) = new_gen {
                ranges.push((kind::PRIMARY, g));
                reserve.next_gen = g.saturating_add(1);
                rec.next_gen = g.saturating_add(1);
            }
            if !copy_online {
                reserve.garbage.extend(ranges.iter().copied());
            }
            let mut tx = self.begin(TxnOptions::default())?;
            tx.put_new(
                Bytes::from(keys::layout_key(tenant, object)),
                reserve.encode(),
            )
            .await?;
            if copy_online && !ranges.is_empty() {
                let mut v = super::temp::owner();
                for (k, id) in &ranges {
                    v.push(*k);
                    v.extend_from_slice(&id.to_be_bytes());
                }
                tx.put_new(
                    Bytes::from(keys::copying_key(tenant, object)),
                    Bytes::from(v),
                )
                .await?;
            }
            tx.put_new(
                rk,
                Record {
                    next,
                    entries: irec.entries.clone(),
                }
                .encode(),
            )
            .await?;
            tx.finish().await?;
            let sp1 = Space {
                tenant,
                object,
                ids: Arc::from(entries.iter().map(|e| e.id).collect::<Vec<u16>>()),
                first_format: false,
                layout: Arc::new(Layout {
                    current: plan.ver.schema()?,
                    older: Vec::new(),
                    row_gen: new_gen.unwrap_or(rec.row_gen),
                    restart_counter: false,
                    next: None,
                }),
            };
            let reports_rows = plan.reports_rows;
            let unchanged = validate.is_empty()
                && d1.generated_cols.is_empty()
                && d0.columns.len() == d1.columns.len()
                && plan.src.iter().enumerate().all(|(j, s)| *s == Src::Kept(j))
                && d0
                    .columns
                    .iter()
                    .zip(&d1.columns)
                    .all(|(a, b)| a.ty == b.ty);
            let mut cv = Convert {
                d0,
                d1,
                plan: &plan,
                sess,
                conds: Vec::new(),
                validate,
                now,
                unchanged,
            };
            // MariaDB checks the changed columns' types before any row.
            if let Err(e) = cv.types_check() {
                self.collect(tenant, object, &mut reserve).await?;
                return Err(e);
            }
            // An online build adds its index without entries: writes keep
            // it from the publish on, and the backfill writes the rest.
            let auto = ONLINE_BUILD.try_with(|()| ()).is_ok();
            let online = (auto || USER_ONLINE.try_with(|_| ()).is_ok())
                && !copy
                && cv.validate.is_empty()
                && !fresh.is_empty()
                && fresh.iter().all(|&q| {
                    let x = &d1.indexes[q];
                    x.ignored
                        && if auto {
                            !x.unique && auto_named(&x.name)
                        } else {
                            user_online(&x.name)
                        }
                });
            // A user's build is marked as unfinished until its indexes are
            // public: a later process of this node finishes it.
            if online && !auto {
                let names: Vec<&str> = fresh.iter().map(|&q| d1.indexes[q].name.as_str()).collect();
                let unique = fresh.iter().any(|&q| d1.indexes[q].unique);
                self.mark_online(tenant, object, &names, unique).await?;
                // Recorded first, then looked for: a split that started
                // after the first look sees the job and gives way (it
                // aborts); one already past its own look runs to its end.
                if let Err(e) = self.wait_split_done(tenant, object, sess.wait).await {
                    self.unmark_online(tenant, object).await?;
                    self.collect(tenant, object, &mut reserve).await?;
                    return Err(e);
                }
            }
            let (n, guard) = if online {
                (0, guard)
            } else if copy_online {
                let expect = reserve.clone();
                self.carry_online(guard, &sp0, &sp1, &mut cv, copy, &expect, &ranges)
                    .await?
            } else {
                match self.carry(&sp0, &sp1, &mut cv, copy, &fresh).await {
                    Ok(n) => (n, guard),
                    Err(e) => {
                        self.collect(tenant, object, &mut reserve).await?;
                        return Err(e);
                    }
                }
            };
            let conds = std::mem::take(&mut cv.conds);
            rec.next_col = plan.next_col;
            rec.pending = Some(Pending {
                base: d0.version,
                ver: plan.ver,
                copied: new_gen,
                indexes: Record { next, entries },
                built,
                dropped,
            });
            // The pending change owns what the copy wrote from here on: the
            // online copy's record goes in the same transaction.
            let mut tx = self.begin(TxnOptions::default())?;
            tx.put_new(Bytes::from(keys::layout_key(tenant, object)), rec.encode())
                .await?;
            if copy_online && !ranges.is_empty() {
                tx.delete(Bytes::from(keys::copying_key(tenant, object)))
                    .await?;
            }
            tx.finish().await?;
            return Ok(Staged {
                _guard: guard,
                tenant,
                object,
                rows: reports_rows.then_some(n),
                conds,
                more: 0,
            });
        }
        // Nothing to write but the record.
        let rows = if plan.reports_rows {
            Some(self.count_rows(&sp0).await?)
        } else {
            None
        };
        rec.next_col = plan.next_col;
        rec.pending = Some(Pending {
            base: d0.version,
            ver: plan.ver,
            copied: None,
            indexes: Record { next, entries },
            built,
            dropped,
        });
        self.write_layout(tenant, object, &rec).await?;
        Ok(Staged {
            _guard: guard,
            tenant,
            object,
            rows,
            conds: Vec::new(),
            more: 0,
        })
    }

    /// An online rewrite's first run (SE1665): the next generation `b` is
    /// recorded in the table's layout record (its index numbers reserved),
    /// after the servers' type checks; then the statement fails with an
    /// error its caller swallows (`rw.prepared`), so nothing is published.
    #[allow(clippy::too_many_arguments)]
    async fn rewrite_prepare(
        &self,
        guard: tokio::sync::OwnedMutexGuard<()>,
        tenant: u64,
        object: u32,
        d0: &TableDef,
        d1: &TableDef,
        plan: &Plan,
        irec: &Record,
        mut rec: LayoutRecord,
        mut b: super::layout::Building,
        sess: &Session,
        rw: &Arc<Mutex<Rewrite>>,
    ) -> Result<Staged> {
        let Some(text) = rw
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .text
            .clone()
        else {
            return Err(SprigError::internal(
                "engine: an online rewrite without its definition's text",
            ));
        };
        b.text = text;
        let mut cv = Convert {
            d0,
            d1,
            plan,
            sess,
            conds: Vec::new(),
            validate: b.validate.clone(),
            now: b.now,
            unchanged: false,
        };
        // MariaDB checks the changed columns' types before any row.
        cv.types_check()?;
        rec.next_gen = b.generation.saturating_add(1);
        let next = b.indexes.next;
        rec.building = Some(Box::new(b));
        let mut tx = self.begin(TxnOptions::default())?;
        tx.put_new(Bytes::from(keys::layout_key(tenant, object)), rec.encode())
            .await?;
        tx.put_new(
            Bytes::from(keys::index_record_key(tenant, object)),
            Record {
                next,
                entries: irec.entries.clone(),
            }
            .encode(),
        )
        .await?;
        tx.finish().await?;
        rw.lock().unwrap_or_else(PoisonError::into_inner).prepared = true;
        drop(guard);
        // A standard error: the catalog's DDL path then knows nothing
        // changed and rolls its marks back (an internal one is an unknown
        // outcome its reconciler would chase).
        Err(SprigError::standard(
            1105,
            *b"HY000",
            "engine: an online rewrite's next generation was prepared",
        ))
    }

    /// An online rewrite's second run (SE1665): the built generation
    /// becomes the change's pending one (the catalog's publish of `d1`
    /// applies it, and the old generation goes), in one transaction with
    /// the job's record, which must not be marked failed and is marked
    /// switched (a writer a definition behind then gets 1412).
    ///
    /// # Errors
    /// The failure a writer marked; 1412 when the built generation isn't
    /// this change's.
    #[allow(clippy::too_many_arguments)]
    async fn rewrite_switch(
        &self,
        guard: tokio::sync::OwnedMutexGuard<()>,
        tenant: u64,
        object: u32,
        d0: &TableDef,
        d1: &TableDef,
        plan: &Plan,
        mut rec: LayoutRecord,
        rw: &Arc<Mutex<Rewrite>>,
    ) -> Result<Staged> {
        use super::ddljob::{DdlJob, JobKind, JobState};
        let Some(b) = rec.building.take() else {
            return Err(definition_changed());
        };
        let b = *b;
        let same = b.ver == plan.ver
            && b.src == plan.src
            && b.indexes.entries.len() == d1.index_sigs.len()
            && d1
                .index_sigs
                .iter()
                .all(|s| b.indexes.entries.iter().any(|e| e.sig == *s));
        if !same {
            return Err(definition_changed());
        }
        let (rows, conds, more) = {
            let mut r = rw.lock().unwrap_or_else(PoisonError::into_inner);
            (r.rows, std::mem::take(&mut r.conds), r.more)
        };
        let jk = Bytes::from(keys::online_mark(tenant, object));
        let mut tx = self.begin(TxnOptions::default())?;
        let job = tx
            .lock_key(&jk, sprig_engine::txn::LockMode::Exclusive)
            .await?
            .flatten()
            .and_then(|v| DdlJob::decode(object, &v));
        match job {
            Some(mut j) if j.kind == JobKind::Rewrite => {
                if let Some(f) = &j.failed {
                    tx.rollback();
                    return Err(super::nextgen::failure_error(f));
                }
                j.state = JobState::Public;
                tx.put(jk, Bytes::from(j.encode())).await?;
            }
            _ => {
                tx.rollback();
                return Err(definition_changed());
            }
        }
        // The generation left behind is deleted by a paced pass after the
        // switch, not by the statement that applies it (SE2004).
        deferred()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((self.id(), tenant, object), None);
        rec.next_col = plan.next_col;
        rec.pending = Some(Pending {
            base: d0.version,
            ver: b.ver.clone(),
            copied: Some(b.generation),
            built: b
                .indexes
                .entries
                .iter()
                .map(|e| (e.id, e.sig.unique))
                .collect(),
            indexes: b.indexes,
            dropped: b.dropped,
        });
        tx.put_new(Bytes::from(keys::layout_key(tenant, object)), rec.encode())
            .await?;
        tx.finish().await?;
        Ok(Staged {
            _guard: guard,
            tenant,
            object,
            rows: plan.reports_rows.then_some(rows),
            conds,
            more,
        })
    }

    /// Tests: the next `n` batched entry reads of this engine's unique
    /// index checks answer 1213 as an uncertain read would (SE2320); gives
    /// how many of the ones set before were left.
    #[cfg(test)]
    pub(crate) fn fail_checks_uncertain(&self, n: u32) -> u32 {
        check_uncertain()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(self.id(), n)
            .unwrap_or(0)
    }

    /// This engine's address, as its transactions report it to
    /// [`note_write`].
    fn id(&self) -> usize {
        std::ptr::from_ref(&self.eng).addr()
    }

    /// What an online copy of table `object` that a stopped process of
    /// this node ran left (its record names the key ranges it wrote):
    /// deleted, with the record. The caller holds the table and its users
    /// are gone, so no copy of this process is running.
    async fn copy_leftovers(&self, tenant: u64, object: u32, rec: &mut LayoutRecord) -> Result<()> {
        let k = keys::copying_key(tenant, object);
        let raw = {
            let mut tx = self.begin(TxnOptions::default())?;
            let v = tx.get(&k)?;
            tx.rollback();
            v
        };
        let Some(raw) = raw else {
            return Ok(());
        };
        // A copy this process runs now.
        if copying()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&(self.id(), tenant, object))
        {
            return Err(lock_wait_timeout());
        }
        let node = super::temp::owner();
        if raw.get(..8) != node.get(..8) {
            // Another node's copy: left to it.
            return Ok(());
        }
        for c in raw.get(16..).unwrap_or_default().chunks_exact(3) {
            rec.garbage.push((c[0], u16::from_be_bytes([c[1], c[2]])));
        }
        self.collect(tenant, object, rec).await?;
        let mut tx = self.begin(TxnOptions::default())?;
        tx.delete(Bytes::from(k)).await?;
        tx.finish().await
    }

    /// [`Self::carry`] without holding the table, for a change that keeps
    /// the primary key (`copy`: the rows are copied to `sp1`, else only
    /// checked against the constraints the change adds). The caller holds
    /// the table (`guard`) and its users are gone; `expect` is the layout
    /// record as the caller wrote it.
    ///
    /// ```text
    /// note     every row key written to the table from now on is noted
    ///          (`note_write`); the table is let go
    /// copy     the rows, a batch per transaction, as they are committed; a
    ///          row whose unique value a copied row holds is left for later
    ///          (that row may have changed since)
    /// catch up the noted rows: their copies deleted, then copied again from
    ///          their latest values; again while many were noted
    /// hold     the table taken back, its users waited for (as a change
    ///          always does), the layout checked unchanged; the last noted
    ///          rows copied again, now with duplicates as errors
    /// ```
    ///
    /// Gives the rows the copy holds, and the table's lock.
    ///
    /// # Errors
    /// As for [`Self::carry`]; 1412 when the table changed meanwhile.
    /// What the copy wrote is deleted then.
    #[allow(clippy::too_many_arguments)]
    async fn carry_online(
        &self,
        guard: tokio::sync::OwnedMutexGuard<()>,
        sp0: &Space,
        sp1: &Space,
        cv: &mut Convert<'_>,
        copy: bool,
        expect: &LayoutRecord,
        ranges: &[(u8, u16)],
    ) -> Result<(u64, tokio::sync::OwnedMutexGuard<()>)> {
        let at = (self.id(), sp0.tenant, sp0.object);
        let Some(noted) = start_noting(at, sp0.rows()) else {
            return Err(lock_wait_timeout());
        };
        // Noting stops however the copy ends: a statement whose client
        // went away is dropped here, and a mark left behind would refuse
        // every later change of the table (1205) until a restart.
        let noting = Noting(at);
        drop(guard);
        let mut held = None;
        let r = self
            .copy_unheld(sp0, sp1, cv, copy, expect, &noted, &mut held)
            .await;
        drop(noting);
        match r {
            Ok(n) => match held {
                Some(g) => Ok((n, g)),
                None => Err(SprigError::internal("engine: an online copy lost its lock")),
            },
            Err(e) => {
                let g = match held {
                    Some(g) => g,
                    None => self.table_lock(at.1, at.2).lock_owned().await,
                };
                if !ranges.is_empty() {
                    // What the copy wrote becomes the table's garbage, and
                    // is deleted with the table let go: no statement reads
                    // that generation, and deleting it held the table, so
                    // the same change run again waited minutes (SE2055).
                    let mut rec = self
                        .read_layout(at.1, at.2)?
                        .unwrap_or_else(|| expect.clone());
                    rec.garbage.extend(ranges.iter().copied());
                    self.write_layout(at.1, at.2, &rec).await?;
                    let mut tx = self.begin(TxnOptions::default())?;
                    tx.delete(Bytes::from(keys::copying_key(at.1, at.2)))
                        .await?;
                    tx.finish().await?;
                    claim(at, ranges);
                    drop(g);
                    let r = Box::pin(self.delete_unheld(at.1, at.2, ranges, Duration::ZERO)).await;
                    let _g = self.table_lock(at.1, at.2).lock_owned().await;
                    unclaim(at, ranges);
                    if r.is_ok()
                        && let Some(mut now) = self.read_layout(at.1, at.2)?
                    {
                        now.garbage.retain(|g| !ranges.contains(g));
                        self.write_layout(at.1, at.2, &now).await?;
                    }
                }
                Err(e)
            }
        }
    }

    /// The phases of [`Self::carry_online`] after the table is let go;
    /// `held` gets the table's lock when the last phase takes it.
    #[allow(clippy::too_many_arguments)]
    async fn copy_unheld(
        &self,
        sp0: &Space,
        sp1: &Space,
        cv: &mut Convert<'_>,
        copy: bool,
        expect: &LayoutRecord,
        noted: &Written,
        held: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<u64> {
        let d0 = cv.d0;
        let p = sp0.rows();
        let end = keys::prefix_end(&p);
        let mut lo = p.clone();
        // The rows the copy holds, and the rows read (messages' row numbers).
        let (mut n, mut seq) = (0u64, 0u64);
        loop {
            let mut tx = self.begin(TxnOptions::default())?;
            let batch = tx.scan(&lo, &end, false, COPY_BATCH)?;
            for (k, v) in &batch {
                seq += 1;
                let old = row::decode(d0, sp0, k, v)?;
                let new = Self::converted(cv, &old, seq)?;
                if copy {
                    if put_copy(&mut tx, sp1, cv, &new, false).await? {
                        n += 1;
                    } else {
                        noted.add(k.clone());
                    }
                }
            }
            tx.finish().await?;
            between_batches().await;
            match batch.last() {
                Some((k, _)) if batch.len() == COPY_BATCH => lo = keys::prefix_end(k),
                _ => break,
            }
        }
        // Catching up while writes go on.
        for _ in 0..8 {
            if noted.len() <= CATCH_UP_LEFT {
                break;
            }
            let keys = noted.take();
            self.copy_again(sp0, sp1, cv, copy, &keys, false, noted, &mut n, &mut seq)
                .await?;
        }
        // The last round holds the table, as the change always did.
        *held = Some(self.table_lock(sp0.tenant, sp0.object).lock_owned().await);
        // The statements since the table was let go took a keyspace of
        // their own (the first hold removed `sp0`'s): its users are waited
        // for. With none cached, no statement uses the table.
        if let Some(sp) = self.cached(sp0.tenant, sp0.object, d0) {
            self.quiesce(&sp, cv.sess.wait).await?;
        }
        let now = self.read_layout(sp0.tenant, sp0.object)?;
        let same = now.is_some_and(|r| {
            r.at == expect.at
                && r.truncated == expect.truncated
                && r.row_gen == expect.row_gen
                && r.next_gen == expect.next_gen
                && r.current.version == expect.current.version
                && r.pending.is_none()
        });
        if !same {
            return Err(definition_changed());
        }
        let keys = noted.take();
        self.copy_again(sp0, sp1, cv, copy, &keys, true, noted, &mut n, &mut seq)
            .await?;
        if !copy {
            // Only checked: the rows there are now.
            n = self.count_rows(sp0).await?;
        }
        Ok(n)
    }

    /// The new definition's row for `old`.
    fn converted(cv: &mut Convert<'_>, old: &[Datum], n: u64) -> Result<Vec<Datum>> {
        let d1 = cv.d1;
        let hidden = d1.hidden.then(|| match old.get(cv.d0.columns.len()) {
            Some(h) => h.clone(),
            None => Datum::UInt(n),
        });
        let mut new = if cv.unchanged {
            old.to_vec()
        } else {
            cv.row(old, n)?
        };
        new.truncate(d1.columns.len());
        if let Some(h) = hidden {
            new.push(h);
        }
        Ok(new)
    }

    /// Copies the rows at `keys` (row keys of `sp0`'s generation) again:
    /// first every old copy of them goes, then each row's latest value is
    /// copied (or checked). `last`: a duplicate is the change's error;
    /// before that such a row is noted for a later round.
    #[allow(clippy::too_many_arguments)]
    async fn copy_again(
        &self,
        sp0: &Space,
        sp1: &Space,
        cv: &mut Convert<'_>,
        copy: bool,
        keys: &[Bytes],
        last: bool,
        noted: &Written,
        n: &mut u64,
        seq: &mut u64,
    ) -> Result<()> {
        let (d0, d1) = (cv.d0, cv.d1);
        let p0 = sp0.rows();
        let p1 = sp1.rows();
        let ours: Vec<&Bytes> = keys.iter().filter(|k| k.starts_with(&p0)).collect();
        if copy {
            for chunk in ours.chunks(WALK_BATCH) {
                let mut tx = self.begin(TxnOptions::default())?;
                for k in chunk {
                    let mut k1 = p1.clone();
                    k1.extend_from_slice(&k[p0.len()..]);
                    let k1 = Bytes::from(k1);
                    let Some(v) = tx.get(&k1)? else {
                        continue;
                    };
                    let row = row::decode(d1, sp1, &k1, &v)?;
                    for ix in 0..d1.indexes.len() {
                        if let Some((ik, _)) = keys::index_entry(sp1, d1, ix, &row) {
                            tx.delete(Bytes::from(ik)).await?;
                        }
                    }
                    tx.delete(k1).await?;
                    *n = n.saturating_sub(1);
                }
                tx.finish().await?;
            }
        }
        for chunk in ours.chunks(COPY_BATCH) {
            let mut tx = self.begin(TxnOptions::default())?;
            for k in chunk {
                let Some(v) = tx.get(k)? else {
                    continue;
                };
                *seq += 1;
                let old = row::decode(d0, sp0, k, &v)?;
                let new = Self::converted(cv, &old, *seq)?;
                if !copy {
                    continue;
                }
                if put_copy(&mut tx, sp1, cv, &new, last).await? {
                    *n += 1;
                } else {
                    noted.add((*k).clone());
                }
            }
            tx.finish().await?;
            between_batches().await;
        }
        Ok(())
    }

    /// The backfill of an online index build: writes index `name`'s entry
    /// for every row of the table, a batch of `batch` rows per transaction,
    /// pausing `pause` between batches. Each batch reads its rows with
    /// shared locks, so a write to one of them waits for the batch (and the
    /// batch for a write in flight): an entry is always written from the
    /// row's latest committed value, and every write after the index was
    /// published keeps the entry itself. `current` gives the table's newest
    /// definition before each batch; when its version is no longer `def`'s,
    /// the backfill stops (the next build starts it again).
    ///
    /// # Errors
    /// 1412 when the definition changed; lock waits; the store's.
    pub(crate) async fn backfill_index(
        &self,
        tenant: u64,
        def: &TableDef,
        name: &str,
        batch: usize,
        pause: Duration,
        current: &(dyn Fn() -> Option<u64> + Send + Sync),
    ) -> Result<(u64, u64)> {
        self.backfill(tenant, def, name, batch, pause, current, false)
            .await
    }

    /// [`Self::backfill_index`] for any secondary index, from one snapshot
    /// (N2 M16 step 3, SE1663): [`Self::backfill_at`] at the newest
    /// timestamp every committed write is visible at.
    ///
    /// # Errors
    /// As for [`Self::backfill_at`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn backfill(
        &self,
        tenant: u64,
        def: &TableDef,
        name: &str,
        batch: usize,
        pause: Duration,
        current: &(dyn Fn() -> Option<u64> + Send + Sync),
        mysql: bool,
    ) -> Result<(u64, u64)> {
        self.backfill_at(tenant, def, name, batch, pause, current, mysql, None)
            .await
    }

    /// The backfill of index `name` (N2 M16 steps 3 and 4, SE1663,
    /// SE1666): each source shard of the table (the tenant's own unit alone
    /// when the table isn't split) is read by the node leading it, at a
    /// snapshot of its own no older than `at` (default: the newest
    /// timestamp every committed write is visible at, taken now), through
    /// one read-only view, with no row locks; each row's entry is written
    /// as a version at the shard's snapshot through the entries' units'
    /// leaders ([`crate::backfill_peer`]), `batch` rows at a time, paced
    /// by `ddl.backfill_mb_per_second` per shard, at most
    /// `ddl.backfill_parallel` shards per node at once, pausing `pause`
    /// between a shard's calls. The index is in `write_only` before the
    /// caller takes `at` (every write since keeps the entries itself), so
    /// an entry written at a later snapshot lies under any newer version or
    /// delete of its key: a row changed after it keeps the entry its own
    /// write made. Each shard's progress goes into the job's record: a new
    /// owner carries on where the shards stood (a shard whose snapshot its
    /// leader no longer holds starts again). A unique index is then checked
    /// from a newer snapshot: every row must find its own entry there, or
    /// two rows hold the same values (1062, named as the session's server
    /// names the key: `mysql` with the table's name). `current` gives the
    /// table's newest definition version before each call; when it is no
    /// longer `def`'s the backfill stops (the next build starts it again).
    /// Gives the rows and calls.
    ///
    /// # Errors
    /// 1062 for a duplicate; 1412 when the definition changed; 39110 when
    /// a shard's or a unit's leader can't be reached; the store's.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn backfill_at(
        &self,
        tenant: u64,
        def: &TableDef,
        name: &str,
        batch: usize,
        pause: Duration,
        current: &(dyn Fn() -> Option<u64> + Send + Sync),
        mysql: bool,
        at: Option<u64>,
    ) -> Result<(u64, u64)> {
        Box::pin(self.backfill_noting(tenant, def, name, batch, pause, current, mysql, at))
            .await
            .map(|b| (b.rows, b.calls))
    }

    /// [`Self::backfill_at`], with the notes and warnings an online
    /// rewrite's conversions raised (outside strict mode, SE2058): each
    /// shard lists its first [`super::nextgen::MAX_CONDITIONS`] in key order
    /// and counts the rest; they are merged here in key order.
    ///
    /// # Errors
    /// As [`Self::backfill_at`]'s.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(crate) async fn backfill_noting(
        &self,
        tenant: u64,
        def: &TableDef,
        name: &str,
        batch: usize,
        pause: Duration,
        current: &(dyn Fn() -> Option<u64> + Send + Sync),
        mysql: bool,
        at: Option<u64>,
    ) -> Result<Backfilled> {
        use super::ddljob::ShardProgress;
        use crate::backfill_peer as bp;
        // An online rewrite's rows (SE1665: `name` is
        // `super::nextgen::ROWS`), or an index's entries.
        let rows_kind = super::nextgen::rows_kind(name).is_some();
        let found = if rows_kind {
            Some(usize::MAX)
        } else {
            def.indexes
                .iter()
                .position(|x| x.name.eq_ignore_ascii_case(name))
        };
        let Some(ix) = found else {
            return Err(SprigError::internal(format!(
                "engine: the table has no index {name} to build"
            )));
        };
        let batch = u32::try_from(batch.max(1)).unwrap_or(u32::MAX);
        let object = object_of(def)?;
        let shards = self
            .eng
            .object_map(tenant, object)
            .map_or_else(|| vec![0], |m| m.shards());
        // The job's record: a backfill of this index it already holds goes
        // on from where its shards stood (a new owner, SE1660).
        let job = self.ddl_job(tenant, object)?;
        let job_id = job.as_ref().map_or(0, |j| j.job);
        let resumed = job.as_ref().filter(|j| {
            at.is_none() && j.write_only_ts.is_some() && j.backfilling.as_deref() == Some(name)
        });
        let min_at = match resumed {
            Some(j) => j.write_only_ts.unwrap_or_default(),
            None => at.unwrap_or_else(|| self.eng.txn_shared().visible_ts().0),
        };
        let mut progress = resumed.map(|j| j.shards.clone()).unwrap_or_default();
        progress.retain(|s, _| shards.contains(s));
        for s in &shards {
            progress.entry(*s).or_default();
        }
        if job.is_some() {
            let (p, n) = (progress.clone(), name.to_owned());
            self.update_ddl_job(tenant, object, move |j| {
                j.write_only_ts = Some(min_at);
                j.backfilling = Some(n);
                j.shards = p;
                j.state = super::ddljob::JobState::Backfill;
            })
            .await?;
        }
        let mb = crate::reader::tenant_value_latest(&bp::BACKFILL_MB_PER_SECOND, tenant)
            .await
            .unwrap_or(bp::BACKFILL_MB_PER_SECOND.default);
        let parallel = crate::reader::tenant_value_latest(&bp::BACKFILL_PARALLEL, tenant)
            .await
            .unwrap_or(bp::BACKFILL_PARALLEL.default);
        let ceiling = mb.saturating_mul(1 << 20);
        let parallel = usize::try_from(parallel.max(1)).unwrap_or(1);
        let slots: Mutex<HashMap<u64, Arc<tokio::sync::Semaphore>>> = Mutex::default();
        let shared = Mutex::new(progress);
        let saved = Mutex::new(Instant::now());
        let calls = AtomicUsize::new(0);
        let run = |shard: u32| {
            let (slots, shared, saved, calls) = (&slots, &shared, &saved, &calls);
            async move {
                let unit = bp::source_unit(tenant, shard);
                let slot = {
                    let mut m = slots.lock().unwrap_or_else(PoisonError::into_inner);
                    Arc::clone(
                        m.entry(bp::leader_node(unit))
                            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(parallel))),
                    )
                };
                let _permit = slot
                    .acquire_owned()
                    .await
                    .map_err(|_| SprigError::internal("engine: a backfill slot closed"))?;
                let mut p = shared
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&shard)
                    .cloned()
                    .unwrap_or_default();
                let (mut rate, mut base) = (0u64, 0u64);
                let mut restarts = 0u32;
                // This shard's conditions (SE2058): counted, the first listed.
                let (mut noted, mut first) = (0u64, Vec::new());
                while !p.done {
                    if current() != Some(def.version) {
                        return Err(definition_changed());
                    }
                    let req = sprig_api::proto::internal::UnitBackfillRequest {
                        tenant,
                        unit,
                        shard,
                        job: job_id,
                        object,
                        index: if rows_kind {
                            super::nextgen::rows_name(p.rows)
                        } else {
                            def.indexes[ix].name.clone()
                        },
                        table_version: def.version,
                        min_at,
                        at_ts: p.at,
                        resume_after: p.resume.clone(),
                        bytes_per_second: rate,
                        max_bytes_per_second: ceiling,
                        base_latency_us: base,
                        budget_ms: u64::try_from(bp::CHUNK.as_millis()).unwrap_or(5000),
                        batch_rows: batch,
                        max_conditions: u32::try_from(
                            super::nextgen::MAX_CONDITIONS.saturating_sub(first.len()),
                        )
                        .unwrap_or(0),
                    };
                    let r = bp::chunk_routed(self, def, ix, &req).await?;
                    calls.fetch_add(1, Ordering::Relaxed);
                    if r.restart {
                        // The shard's leader no longer holds its snapshot.
                        restarts += 1;
                        if restarts > 3 {
                            return Err(SprigError::new(
                                sprig_common::SprigCode::ShardMoved,
                                format!(
                                    "ER_SPRIG_SHARD_MOVED: shard {shard}'s backfill lost its snapshot {restarts} times; retry"
                                ),
                            ));
                        }
                        p = ShardProgress::default();
                        (noted, first) = (0, Vec::new());
                        continue;
                    }
                    noted += r.conditions;
                    first.extend(r.first);
                    first.truncate(super::nextgen::MAX_CONDITIONS);
                    p.at = r.at_ts;
                    p.rows += r.rows;
                    p.resume = r.resume_after;
                    p.done = r.done;
                    (rate, base) = (r.bytes_per_second, r.base_latency_us);
                    shared
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(shard, p.clone());
                    // The record follows every couple of seconds.
                    let due = {
                        let mut t = saved.lock().unwrap_or_else(PoisonError::into_inner);
                        let due = t.elapsed() >= Duration::from_secs(2);
                        if due {
                            *t = Instant::now();
                        }
                        due
                    };
                    if due && job_id != 0 {
                        let now = shared
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .clone();
                        self.update_ddl_job(tenant, object, move |j| j.shards = now)
                            .await?;
                    }
                    if !p.done && !pause.is_zero() {
                        tokio::time::sleep(pause).await;
                    }
                }
                Ok::<_, SprigError>((p.rows, noted, first))
            }
        };
        let t_fill = Instant::now();
        let per_shard = futures::future::try_join_all(shards.iter().map(|s| run(*s))).await?;
        let rows: u64 = per_shard.iter().map(|(n, _, _)| n).sum();
        let (conds, more) = super::nextgen::merge_conditions(
            per_shard
                .into_iter()
                .map(|(_, noted, first)| (noted, first)),
            super::nextgen::MAX_CONDITIONS,
        );
        tracing::info!(
            tenant,
            object,
            index = name,
            rows,
            shards = shards.len(),
            took_ms = u64::try_from(t_fill.elapsed().as_millis()).unwrap_or(u64::MAX),
            "backfill: every shard is written"
        );
        if job_id != 0 {
            let now = shared
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            self.update_ddl_job(tenant, object, move |j| j.shards = now)
                .await?;
        }
        if !rows_kind && def.indexes[ix].unique {
            let t_check = Instant::now();
            let checked = self
                .check_unique(tenant, def, ix, batch, mysql, current)
                .await
                .map(|_| ());
            tracing::info!(
                tenant,
                object,
                index = name,
                ok = checked.is_ok(),
                took_ms = u64::try_from(t_check.elapsed().as_millis()).unwrap_or(u64::MAX),
                "backfill: the unique index is checked"
            );
            if let Err(e) = checked {
                // A duplicate's entries are one entry for two rows: a later
                // attempt must not resume from shards marked done.
                if job_id != 0 {
                    self.update_ddl_job(tenant, object, |j| {
                        j.backfilling = None;
                        j.shards.clear();
                    })
                    .await?;
                }
                return Err(e);
            }
        }
        Ok(Backfilled {
            rows,
            calls: calls.load(Ordering::Relaxed) as u64,
            conds,
            more,
        })
    }

    /// One call's work on one source shard of index `ix`'s backfill (N2 M16
    /// step 4, SE1666), on the node leading the shard's unit: its rows at
    /// the shard's snapshot ([`crate::backfill_peer::pin`]) from after
    /// `r.resume_after`, `r.batch_rows` at a time, their entries written
    /// through [`crate::backfill_peer::ingest_routed`] and paced, for about
    /// `r.budget_ms`. The reply carries the snapshot, the resume point,
    /// whether the shard is done, and the pace; `restart` when the snapshot
    /// is no longer readable here.
    ///
    /// # Errors
    /// The store's; the ingest's.
    #[allow(clippy::too_many_lines)] // an index's entries or a rewrite's rows, one loop
    pub(crate) async fn backfill_chunk(
        &self,
        tenant: u64,
        def: &TableDef,
        ix: usize,
        r: &sprig_api::proto::internal::UnitBackfillRequest,
    ) -> Result<sprig_api::proto::internal::UnitBackfillReply> {
        use crate::backfill_peer as bp;
        // A unique index's check, shard by shard (SE2050).
        if let Some((_, mysql)) = check_kind(&r.index) {
            return self.check_chunk(tenant, def, ix, mysql, r).await;
        }
        let reply = sprig_api::proto::internal::UnitBackfillReply::default;
        let Some(at) = bp::pin(&self.eng, tenant, r.job, r.shard, r.min_at, r.at_ts)? else {
            return Ok(sprig_api::proto::internal::UnitBackfillReply {
                restart: true,
                ..reply()
            });
        };
        // This node still leads the shard with its commits applied, and the
        // snapshot (maybe the owner's floor) is no longer ahead of its views.
        bp::confirm_leading(&self.eng, r.unit).await?;
        bp::catch_up(&self.eng, at).await?;
        let sp = self.space(tenant, def).await?;
        // An online rewrite's rows (SE1665): each converted, written with
        // its entries into the next generation.
        let rows_base = super::nextgen::rows_kind(&r.index);
        let next = match rows_base {
            Some(_) => Some(sp.layout.next.clone().ok_or_else(definition_changed)?),
            None => None,
        };
        let first = sprig_engine::shards::with_shard(&sp.rows(), r.shard);
        let end = keys::prefix_end(&first);
        let mut lo = if r.resume_after.is_empty() {
            first
        } else {
            keys::prefix_end(&r.resume_after)
        };
        let mut view = super::store::Tx::begin_at(
            &self.eng,
            TxnOptions::default(),
            sprig_engine::keys::Ts(at),
        )?;
        view.fill_cache(false);
        let mut pace = bp::Pace::new(
            r.bytes_per_second,
            r.max_bytes_per_second,
            r.base_latency_us,
        );
        let batch = usize::try_from(r.batch_rows.max(1)).unwrap_or(1);
        let budget = Duration::from_millis(r.budget_ms.clamp(1, 60_000));
        let started = Instant::now();
        let mut gate_wait = Duration::ZERO;
        let (mut rows, mut bytes) = (0u64, 0u64);
        // An online rewrite's conditions (SE2058): counted, the first
        // `max_conditions` listed with their rows' keys.
        let mut noted = 0u64;
        let mut first = Vec::new();
        let keep = usize::try_from(r.max_conditions).unwrap_or(usize::MAX);
        let mut last = r.resume_after.clone();
        let done = loop {
            let got = view.scan(&lo, &end, false, batch)?;
            // A version read at the snapshot may still be pending here (its
            // commit proposed, not yet durable): nothing is written from it
            // until it is. A leader deposed meanwhile drops it, and the
            // owner calls again (found by sim_ddl: a deposed leader's
            // in-flight write left an entry for a value that never
            // committed).
            let g0 = Instant::now();
            let gated = tokio::time::timeout(bp::GATE_WAIT, view.gate()).await;
            gate_wait += g0.elapsed();
            match gated {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Err(bp::not_durable(&e.to_string())),
                Err(_) => {
                    tracing::info!(
                        tenant,
                        shard = r.shard,
                        "backfill: a batch's reads stayed pending for {:?}",
                        bp::GATE_WAIT
                    );
                    return Err(bp::not_durable("still pending"));
                }
            }
            let mut entries = Vec::with_capacity(got.len());
            for (i, (k, v)) in got.iter().enumerate() {
                let row = row::decode(def, &sp, k, v)?;
                if let Some(g) = &next {
                    let n = rows_base.unwrap_or_default() + rows + i as u64 + 1;
                    let (new, conds) = g.convert_noting(def, &row, n)?;
                    if !conds.is_empty() {
                        noted += conds.len() as u64;
                        super::nextgen::note_conditions(&mut first, keep, k, conds);
                    }
                    for (ik, iv) in g.keys_of(&new)? {
                        bytes += (ik.len() + iv.len()) as u64;
                        entries.push((ik, iv));
                    }
                    continue;
                }
                let Some((ik, iv)) = keys::index_entry(&sp, def, ix, &row) else {
                    return Err(SprigError::internal(
                        "engine: an index value of the wrong type",
                    ));
                };
                bytes += (ik.len() + iv.len()) as u64;
                entries.push((ik, iv.to_vec()));
            }
            if !entries.is_empty() {
                let t0 = Instant::now();
                bp::ingest_routed(&self.eng, tenant, r.job, at, entries).await?;
                pace.observe(t0.elapsed());
            }
            rows += got.len() as u64;
            if let Some((k, _)) = got.last() {
                last = k.to_vec();
            }
            if got.len() < batch {
                break true;
            }
            lo = keys::prefix_end(&last);
            let wait = pace.wait(bytes, started.elapsed());
            if wait.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(wait).await;
            }
            if started.elapsed() >= budget {
                break false;
            }
        };
        view.rollback();
        if gate_wait >= Duration::from_millis(500) {
            tracing::info!(
                tenant,
                shard = r.shard,
                rows,
                took_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                gate_ms = u64::try_from(gate_wait.as_millis()).unwrap_or(u64::MAX),
                "backfill: a call waited for pending reads"
            );
        }
        // Rows per source shard, counted on the node that read them (N2 M16
        // step 6).
        metrics::counter!("sprig_ddl_backfill_rows_total", "shard" => r.shard.to_string())
            .increment(rows);
        if done {
            bp::unpin(tenant, r.job, r.shard);
        }
        Ok(sprig_api::proto::internal::UnitBackfillReply {
            at_ts: at,
            rows,
            bytes,
            resume_after: last,
            done,
            restart: false,
            bytes_per_second: pace.rate,
            base_latency_us: pace.base_us,
            conditions: noted,
            first,
        })
    }

    /// A unique index's check after its backfill (SE1663), shard by shard
    /// on each source shard's leader (SE2050): from a read view newer than
    /// the backfill's, every row whose key values aren't NULL must find its
    /// own entry under them. Writes after the view keep the index
    /// themselves (and refuse duplicates among the rows there are), so the
    /// check holds from then on. `ix`: the index of `def`, or `usize::MAX`
    /// for every unique index of the next generation an online rewrite
    /// builds (its rows, SE1665). The shards run as a backfill's do, at
    /// most `ddl.backfill_parallel` per node, each a call of
    /// [`Self::check_chunk`] at a time, paced by its reads' latency. Gives
    /// the rows checked.
    ///
    /// # Errors
    /// 1062 for two rows with the same values; 1412 when the definition
    /// changed; 39110 when a shard's leader can't be reached; the store's.
    pub(crate) async fn check_unique(
        &self,
        tenant: u64,
        def: &TableDef,
        ix: usize,
        batch: u32,
        mysql: bool,
        current: &(dyn Fn() -> Option<u64> + Send + Sync),
    ) -> Result<u64> {
        use crate::backfill_peer as bp;
        let object = object_of(def)?;
        let shards = self
            .eng
            .object_map(tenant, object)
            .map_or_else(|| vec![0], |m| m.shards());
        let inner = if ix == usize::MAX {
            super::nextgen::ROWS.to_owned()
        } else {
            def.indexes
                .get(ix)
                .map(|x| x.name.clone())
                .ok_or_else(|| SprigError::internal("engine: no index to check"))?
        };
        let name = check_name(&inner, mysql);
        let mb = crate::reader::tenant_value_latest(&bp::BACKFILL_MB_PER_SECOND, tenant)
            .await
            .unwrap_or(bp::BACKFILL_MB_PER_SECOND.default);
        let parallel = crate::reader::tenant_value_latest(&bp::BACKFILL_PARALLEL, tenant)
            .await
            .unwrap_or(bp::BACKFILL_PARALLEL.default);
        let ceiling = mb.saturating_mul(1 << 20);
        let parallel = usize::try_from(parallel.max(1)).unwrap_or(1);
        let slots: Mutex<HashMap<u64, Arc<tokio::sync::Semaphore>>> = Mutex::default();
        let run = |shard: u32| {
            let (slots, name) = (&slots, &name);
            async move {
                let unit = bp::source_unit(tenant, shard);
                let slot = {
                    let mut m = slots.lock().unwrap_or_else(PoisonError::into_inner);
                    Arc::clone(
                        m.entry(bp::leader_node(unit))
                            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(parallel))),
                    )
                };
                let _permit = slot
                    .acquire_owned()
                    .await
                    .map_err(|_| SprigError::internal("engine: a check slot closed"))?;
                let (mut rows, mut resume, mut done) = (0u64, Vec::new(), false);
                let (mut rate, mut base) = (0u64, 0u64);
                let mut tries = 0u32;
                while !done {
                    if current() != Some(def.version) {
                        return Err(definition_changed());
                    }
                    let req = sprig_api::proto::internal::UnitBackfillRequest {
                        tenant,
                        unit,
                        shard,
                        job: 0,
                        object,
                        index: name.clone(),
                        table_version: def.version,
                        min_at: 0,
                        at_ts: 0,
                        resume_after: resume.clone(),
                        bytes_per_second: rate,
                        max_bytes_per_second: ceiling,
                        base_latency_us: base,
                        budget_ms: u64::try_from(bp::CHUNK.as_millis()).unwrap_or(5000),
                        batch_rows: batch,
                        max_conditions: 0,
                    };
                    // A 1213 the call answered (a read inside the clock
                    // uncertainty window, SE2320): the call again, from
                    // the same row; nothing was written.
                    let r = match bp::chunk_routed(self, def, ix, &req).await {
                        Ok(r) => r,
                        Err(e) if is_1213(&e) && tries < CHECK_TRIES => {
                            tries += 1;
                            tracing::info!(tenant, shard, tries, error = %e, "unique check: a call answered 1213; it runs again");
                            tokio::time::sleep(Duration::from_millis(20 * u64::from(tries))).await;
                            continue;
                        }
                        Err(e) => return Err(e),
                    };
                    tries = 0;
                    rows += r.rows;
                    resume = r.resume_after;
                    done = r.done;
                    (rate, base) = (r.bytes_per_second, r.base_latency_us);
                }
                Ok::<u64, SprigError>(rows)
            }
        };
        Ok(
            futures::future::try_join_all(shards.iter().map(|s| run(*s)))
                .await?
                .into_iter()
                .sum(),
        )
    }

    /// One call's work of a unique index's check on one source shard
    /// (SE2050), on the node leading the shard's unit: its rows from after
    /// `r.resume_after`, `r.batch_rows` at a time, read with a view of its
    /// own (newer than the backfill's), and each batch's entries read in
    /// one batched read (one request per unit holding them), for about
    /// `r.budget_ms`, paced by those reads' latency as a backfill is by its
    /// writes'. `ix`: as for [`Self::check_unique`]; `mysql`: a duplicate's
    /// key named as MySQL names it.
    ///
    /// # Errors
    /// 1062 for a row that doesn't find its own entry; 1412 when the
    /// definition changed; 39110 when a version it read isn't durable in
    /// time; the store's.
    #[allow(clippy::too_many_lines)] // the rows, their entries, the comparison, the pace
    pub(crate) async fn check_chunk(
        &self,
        tenant: u64,
        def: &TableDef,
        ix: usize,
        mysql: bool,
        r: &sprig_api::proto::internal::UnitBackfillRequest,
    ) -> Result<sprig_api::proto::internal::UnitBackfillReply> {
        use crate::backfill_peer as bp;
        bp::confirm_leading(&self.eng, r.unit).await?;
        let sp = self.space(tenant, def).await?;
        // An online rewrite's next generation: its rows, its unique
        // indexes.
        let next = if ix == usize::MAX {
            Some(sp.layout.next.clone().ok_or_else(definition_changed)?)
        } else {
            None
        };
        let (d, rs): (&TableDef, &Space) = match &next {
            Some(g) => (&g.d1, &g.sp1),
            None => (def, &sp),
        };
        let uniques: Vec<usize> = match &next {
            Some(_) => (0..d.indexes.len())
                .filter(|&i| d.indexes[i].unique)
                .collect(),
            None => vec![ix],
        };
        let first = sprig_engine::shards::with_shard(&rs.rows(), r.shard);
        let end = keys::prefix_end(&first);
        let mut lo = if r.resume_after.is_empty() {
            first
        } else {
            keys::prefix_end(&r.resume_after)
        };
        // A read-only transaction of its own, not a view at a timestamp:
        // its reads of entries in units led on other nodes go to their
        // leaders (or, with routing off, wait for this replica to catch
        // up).
        let mut view = self.begin(TxnOptions {
            read_only: true,
            ..TxnOptions::default()
        })?;
        view.fill_cache(false);
        let mut pace = bp::Pace::new(
            r.bytes_per_second,
            r.max_bytes_per_second,
            r.base_latency_us,
        );
        // Short batches: each is read, decoded and compared on the
        // runtime's worker between two yields.
        let batch = usize::try_from(r.batch_rows.clamp(1, CHECK_BATCH)).unwrap_or(1);
        let budget = Duration::from_millis(r.budget_ms.clamp(1, 60_000));
        let started = Instant::now();
        let (mut rows, mut bytes) = (0u64, 0u64);
        let mut last = r.resume_after.clone();
        let mut tries = 0u32;
        let done = loop {
            // One batch: its rows, then their entries, read by one view. A
            // read inside the clock uncertainty window (1213: an entry
            // another node led wrote just after the view's timestamp)
            // reads the batch again with a new view (SE2320); the old
            // view's reads are made durable first (SE2003).
            let read = async {
                let got = view.scan(&lo, &end, false, batch)?;
                let mut decoded = Vec::with_capacity(got.len());
                // (entry key, entry value, row, index).
                let mut want: Vec<(Vec<u8>, Bytes, usize, usize)> = Vec::new();
                for (k, v) in &got {
                    let row = row::decode(d, rs, k, v)?;
                    for &u in &uniques {
                        if d.indexes[u].cols.iter().any(|&c| row[c].is_null()) {
                            continue;
                        }
                        if let Some((ik, iv)) = keys::index_entry(rs, d, u, &row) {
                            want.push((ik, iv, decoded.len(), u));
                        }
                    }
                    decoded.push(row);
                }
                let t0 = Instant::now();
                let found = if want.is_empty() {
                    Vec::new()
                } else {
                    let ks: Vec<&[u8]> = want.iter().map(|w| w.0.as_slice()).collect();
                    #[cfg(test)]
                    {
                        let mut f = check_uncertain()
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        if let Some(n) = f.get_mut(&self.id())
                            && *n > 0
                        {
                            *n -= 1;
                            return Err(sprig_engine::txn::errors::uncertain());
                        }
                    }
                    view.get_many(&ks)?
                };
                Ok::<_, SprigError>((got, decoded, want, found, t0.elapsed()))
            }
            .await;
            let (got, decoded, want, found, took) = match read {
                Ok(x) => x,
                Err(e) if is_1213(&e) && tries < CHECK_TRIES => {
                    tries += 1;
                    match tokio::time::timeout(bp::GATE_WAIT, view.gate()).await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => return Err(bp::not_durable(&e.to_string())),
                        Err(_) => return Err(bp::not_durable("still pending")),
                    }
                    view.rollback();
                    tokio::time::sleep(Duration::from_millis(2 * u64::from(tries))).await;
                    view = self.begin(TxnOptions {
                        read_only: true,
                        ..TxnOptions::default()
                    })?;
                    view.fill_cache(false);
                    continue;
                }
                Err(e) => return Err(e),
            };
            tries = 0;
            if !want.is_empty() {
                bytes += want
                    .iter()
                    .map(|w| (w.0.len() + w.1.len()) as u64)
                    .sum::<u64>();
                pace.observe(took);
                for ((_, iv, at, u), f) in want.iter().zip(found) {
                    if f.as_ref() != Some(iv) {
                        let x = &d.indexes[*u];
                        let key = if mysql {
                            format!("{}.{}", d.name, x.name)
                        } else {
                            x.name.clone()
                        };
                        let row = &decoded[*at];
                        view.rollback();
                        return Err(exec::duplicate(d, &x.cols, row, &key));
                    }
                }
            }
            rows += got.len() as u64;
            if let Some((k, _)) = got.last() {
                last = k.to_vec();
            }
            if got.len() < batch {
                break true;
            }
            lo = keys::prefix_end(&last);
            let pause = pace.wait(bytes, started.elapsed());
            if pause.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(pause).await;
            }
            if started.elapsed() >= budget {
                break false;
            }
        };
        // Only durable versions count (SE2003: a deposed leader's in-flight
        // commit may have been read).
        match tokio::time::timeout(bp::GATE_WAIT, view.gate()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(bp::not_durable(&e.to_string())),
            Err(_) => return Err(bp::not_durable("still pending")),
        }
        view.rollback();
        Ok(sprig_api::proto::internal::UnitBackfillReply {
            at_ts: 0,
            rows,
            bytes,
            resume_after: last,
            done,
            restart: false,
            bytes_per_second: pace.rate,
            base_latency_us: pace.base_us,
            conditions: 0,
            first: Vec::new(),
        })
    }

    /// Records that a user's statement builds indexes `names` of table
    /// `object` online (`unique`: some of them are unique): the table's job
    /// record ([`super::ddljob`]) stays until they are public (or dropped),
    /// so a later process, or the next leader, can finish a build its
    /// process didn't.
    ///
    /// # Errors
    /// The store's; a duplicate key when the table has a job in flight.
    pub(crate) async fn mark_online(
        &self,
        tenant: u64,
        object: u32,
        names: &[&str],
        unique: bool,
    ) -> Result<()> {
        let job = super::ddljob::DdlJob::add_indexes(object, names, unique);
        let mut tx = self.begin(TxnOptions::default())?;
        tx.put_new(
            Bytes::from(keys::online_mark(tenant, object)),
            Bytes::from(job.encode()),
        )
        .await?;
        tx.finish().await
    }

    /// Forgets the online build mark of table `object`.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn unmark_online(&self, tenant: u64, object: u32) -> Result<()> {
        let k = Bytes::from(keys::online_mark(tenant, object));
        let mut tx = self.begin(TxnOptions::default())?;
        if tx.get(&k)?.is_none() {
            tx.rollback();
            return Ok(());
        }
        tx.delete(k).await?;
        tx.finish().await
    }

    /// The online build marks of `tenant`: per table, the mark's owner
    /// (node and process) and the indexes' names.
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn online_marks(&self, tenant: u64) -> Result<Vec<OnlineMark>> {
        // Index builds only: a drop's job (SE1664) has nothing to write.
        Ok(self
            .ddl_jobs(tenant)?
            .into_iter()
            .filter(|j| j.kind.adds())
            .map(|j| (j.object, j.owner, j.indexes))
            .collect())
    }

    /// Step 3: the catalog published `def`, the definition the staged
    /// change prepared.
    ///
    /// # Errors
    /// The store's (the change then applies with the next statement on
    /// the table).
    pub(crate) async fn alter_apply(&self, staged: Staged, def: &TableDef) -> Result<()> {
        self.space_locked(staged.tenant, staged.object, def)
            .await
            .map(|_| ())
    }

    /// The catalog didn't publish the staged change: what it prepared is
    /// deleted.
    ///
    /// # Errors
    /// The store's (the next change of the table deletes it then).
    pub(crate) async fn alter_abandon(&self, staged: Staged) -> Result<()> {
        let (tenant, object) = (staged.tenant, staged.object);
        // An online build the change would have started.
        self.unmark_online(tenant, object).await?;
        if let Some(mut rec) = self.read_layout(tenant, object)? {
            rec.discard();
            self.collect(tenant, object, &mut rec).await?;
        }
        self.forget(tenant, object);
        Ok(())
    }

    /// `TRUNCATE TABLE`: the table's rows and index entries are no longer
    /// part of it (they are deleted after the switch), and its
    /// `AUTO_INCREMENT` counter starts over.
    ///
    /// # Errors
    /// 1205 when the table's users don't finish in time; the store's.
    pub(crate) async fn truncate(&self, tenant: u64, def: &TableDef, sess: &Session) -> Result<()> {
        let object = object_of(def)?;
        // An online rewrite's next generation (SE1665) is built first: its
        // copies would outlive the rows.
        self.wait_building_done(tenant, object, sess.wait).await?;
        let lock = self.table_lock(tenant, object);
        let _guard = lock.lock().await;
        let sp = match self.cached(tenant, object, def) {
            Some(sp) => sp,
            None => self.space_locked(tenant, object, def).await?,
        };
        self.quiesce(&sp, sess.wait).await?;
        let mut rec = self
            .read_layout(tenant, object)?
            .unwrap_or_else(|| LayoutRecord::first(def));
        rec.discard();
        // A number the table still uses would name its live keys as
        // garbage (SE2710): refused before anything is written.
        if rec.gen_taken(rec.next_gen) {
            return Err(used_up("row generation"));
        }
        // A new generation and new key index numbers: the old ones are
        // garbage from the moment the record says so.
        rec.garbage.push((kind::PRIMARY, rec.row_gen));
        rec.row_gen = rec.next_gen;
        rec.next_gen = rec.next_gen.saturating_add(1);
        rec.older.clear();
        rec.truncated = def.version;
        let rk = Bytes::from(keys::index_record_key(tenant, object));
        let mut tx = self.begin(TxnOptions::default())?;
        let mut irec = match tx.get(&rk)? {
            Some(raw) => Record::decode(&raw).ok_or_else(|| {
                SprigError::internal("engine: a table's index record doesn't decode")
            })?,
            None => Record::default(),
        };
        irec.next = irec.next.max(1);
        // The new numbers, worked out once: checked (SE2710), then given.
        let fresh_ids: Vec<u16> = irec
            .entries
            .iter()
            .scan(irec.next, |next, _| {
                let id = *next;
                *next = next.saturating_add(1);
                Some(id)
            })
            .collect();
        fresh_ids_free(&rec, &irec, &fresh_ids)?;
        for (e, id) in irec.entries.iter_mut().zip(&fresh_ids) {
            rec.garbage.push((
                if e.sig.unique {
                    kind::UNIQUE
                } else {
                    kind::SECONDARY
                },
                e.id,
            ));
            e.id = *id;
        }
        if let Some(last) = fresh_ids.last() {
            irec.next = last.saturating_add(1);
        }
        tx.put_new(Bytes::from(keys::layout_key(tenant, object)), rec.encode())
            .await?;
        tx.put_new(rk, irec.encode()).await?;
        // An old table's prototype-format marker goes with its rows.
        tx.delete(Bytes::from(keys::format_key(tenant, object)))
            .await?;
        tx.finish().await?;
        self.forget(tenant, object);
        self.collect(tenant, object, &mut rec).await
    }

    /// `DROP TABLE` (after the catalog published it): every key of the
    /// table is deleted.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn drop_table(&self, tenant: u64, object: u32) -> Result<()> {
        let lock = self.table_lock(tenant, object);
        let _guard = lock.lock().await;
        self.forget(tenant, object);
        self.clear(&keys::object_prefix(tenant, object)).await?;
        let mut tx = self.begin(TxnOptions::default())?;
        tx.delete(Bytes::from(keys::drop_mark(tenant, object)))
            .await?;
        tx.finish().await?;
        self.tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(tenant, object));
        Ok(())
    }

    /// Marks tables `objects` of `tenant` as dropped, durably, before
    /// their keys are deleted in the background: a process that stops
    /// before the deletion ends finds the marks again ([`Self::sweep`]).
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn mark_dropped(&self, tenant: u64, objects: &[u32]) -> Result<()> {
        if objects.is_empty() {
            return Ok(());
        }
        let mut tx = self.begin(TxnOptions::default())?;
        for o in objects {
            tx.put(Bytes::from(keys::drop_mark(tenant, *o)), Bytes::new())
                .await?;
        }
        tx.finish().await
    }

    /// Deletes what is left of tables of `tenant` that are no longer in
    /// its catalog: those marked dropped ([`Self::mark_dropped`]) and
    /// `tombstones` (tables the catalog records as dropped, or in a
    /// dropped database, whose
    /// deletion may have been cut short before the marks existed), except
    /// any in `live` (the catalog's tables: a mark whose drop was never
    /// published is left alone). Gives the number of tables whose keys
    /// were deleted.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn sweep(
        &self,
        tenant: u64,
        live: &std::collections::HashSet<u32>,
        tombstones: &[u32],
    ) -> Result<usize> {
        let prefix = keys::drops_prefix(tenant);
        let marked: Vec<u32> = {
            let mut tx = self.begin(TxnOptions::default())?;
            let rows = tx.scan(&prefix, &keys::prefix_end(&prefix), false, 1 << 20)?;
            tx.rollback();
            rows.iter()
                // A session's temporary table is marked with its owner:
                // only a later process of the same node deletes it.
                .filter(|(_, v)| v.is_empty() || super::temp::orphaned(v))
                .filter_map(|(k, _)| {
                    let b = k.get(prefix.len()..prefix.len() + 4)?;
                    Some(u32::from_be_bytes(b.try_into().ok()?))
                })
                .collect()
        };
        let mut swept = 0;
        for o in marked {
            if live.contains(&o) {
                continue;
            }
            self.drop_table(tenant, o).await?;
            swept += 1;
        }
        for o in tombstones {
            if live.contains(o) || !self.has_keys(tenant, *o)? {
                continue;
            }
            self.drop_table(tenant, *o).await?;
            swept += 1;
        }
        Ok(swept)
    }

    /// Marks table `object` of `tenant` as one to delete when found by a
    /// later sweep, with `owner` as the mark's value (a session's
    /// temporary table: its node and process).
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn mark_owned(&self, tenant: u64, object: u32, owner: Vec<u8>) -> Result<()> {
        let mut tx = self.begin(TxnOptions::default())?;
        tx.put(
            Bytes::from(keys::drop_mark(tenant, object)),
            Bytes::from(owner),
        )
        .await?;
        tx.finish().await
    }

    /// Whether table `object` of `tenant` has any key left.
    pub(crate) fn has_keys(&self, tenant: u64, object: u32) -> Result<bool> {
        let p = keys::object_prefix(tenant, object);
        let mut tx = self.begin(TxnOptions::default())?;
        let any = !tx.scan(&p, &keys::prefix_end(&p), false, 1)?.is_empty();
        tx.rollback();
        Ok(any)
    }

    /// Runs [`Self::sweep`] for `tenant` once per process, in the
    /// background, with `cat`'s tables as the live ones.
    pub(crate) fn sweep_once(&'static self, cat: &sprig_catalog::TenantCatalog) {
        let tenant = cat.tenant.0;
        if !self
            .swept
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(tenant)
        {
            return;
        }
        // Live: an object not dropped, in a database not dropped (a
        // database's drop leaves its tables' rows as they were).
        let is_live = |o: &sprig_catalog::ObjectRow| {
            o.state != sprig_catalog::ObjectState::Dropped
                && cat
                    .databases
                    .get(o.db_id)
                    .is_some_and(|d| d.state != sprig_catalog::DbState::Dropped)
        };
        let live: std::collections::HashSet<u32> = cat
            .objects
            .iter()
            .filter(|o| is_live(o))
            .filter_map(|o| u32::try_from(o.object_id.0).ok())
            .collect();
        let tombstones: Vec<u32> = cat
            .objects
            .iter()
            .filter(|o| o.kind == sprig_catalog::ObjectKind::Table && !is_live(o))
            .filter_map(|o| u32::try_from(o.object_id.0).ok())
            .collect();
        tokio::spawn(async move {
            match self.sweep(tenant, &live, &tombstones).await {
                Ok(0) => {}
                Ok(n) => tracing::info!(tenant, tables = n, "dropped tables' keys deleted"),
                Err(e) => {
                    tracing::warn!(tenant, error = %e, "dropped tables' keys not all deleted");
                }
            }
        });
    }
}
