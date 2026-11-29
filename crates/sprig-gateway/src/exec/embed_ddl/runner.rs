//! The runner that fills embedded columns of engine tables, in the
//! gateway that holds the node's engine.
//!
//! ```text
//! spawn(services, login, sql engine): one task per process
//!   every tick (1 s, or at once after a declaration here), for each tenant
//!   whose unit this node leads (crate::led: whether or not a client of it
//!   reached this process): its EngineColumn records (read again every few
//!   seconds; a tenant with none, every ten), and for one that has some,
//!   its catalog (loaded on demand) and for each column one round:
//!     1. changes: the table's row changes in the node's change log after
//!        the column's token (from its declaration time at first), at most
//!        a few pages: the keys of inserted and updated rows (a deleted
//!        row's vector went with it)
//!     2. backfill, until done: the next page of keys after the last one,
//!        in key order
//!     3. stale check, once backfilled, between rounds and throttled: a
//!        window of keys whose hash isn't their source's
//!     4. those keys' rows read again (source, MD5 of the source, hash,
//!        vector is NULL), as the column's declarer, exempt from row-level
//!        security, in a fresh statement; a row whose hash is its source's
//!        is skipped; the rest embedded (the bundled model) and written in
//!        one transaction, each UPDATE guarded by the MD5 of the source it
//!        was made from, so a row changed meanwhile keeps the newer
//!        source's turn
//!     5. then, in one record transaction, the token after the changes
//!        read, the backfill's place, the counts and the state
//!   a new generation (`pending`, from ALTER TABLE ... MODIFY), in the same
//!   round, as its own declarer, into its shadow columns: the keys the
//!   changes named, its own backfill, then (every row visited, nothing
//!   waiting) the rows whose shadow hash isn't their source's; none but
//!   rows that failed: the cutover (embed_ddl::generation):
//!     the record marked (`cutover`), one ALTER TABLE renaming the shadow
//!     into place, the record made the new generation's
//!   a failing generation is `failed` in its own part of the record and
//!   tried again every minute; the current one is filled on meanwhile,
//!   and readers see it until the cutover
//!   a column declared before the VECTOR type existed (stored as
//!   VARBINARY(4n)) is switched in place once, before a round, on a table
//!   of at most UPGRADE_MAX_ROWS rows: ALTER TABLE ... MODIFY c VECTOR(n)
//!   as its declarer (the engine checks every row; a row whose bytes
//!   aren't a vector is set to NULL with its hash first, if it still
//!   holds the bytes read, and embedded again; when more than a tenth of
//!   the values aren't vectors, none is changed and the column fails,
//!   saying why); a larger table switches by the user's own MODIFY c
//!   VECTOR(n) or at its next generation's cutover; a declarer row-level
//!   security limits, or a local alias recorded with other dimensions
//!   than the bundled model's, is never switched by the runner
//! ```
//!
//! **Why a read sees at least the change it follows.** The change log is
//! written by the engine's apply observer after the store applied the
//! entry, and the round's rows are read in a statement begun after the
//! page was read, so the read view holds that change or a newer one.
//! Nothing is acknowledged (the token kept) before the round's writes
//! committed; a crash repeats the round and the hash skips rows already
//! done. A change log place that is no longer held (retention) starts the
//! column over: changes from now, and a full backfill pass, which skips
//! every row already current.
//!
//! Failures: a source the table can no longer evaluate (a column it read
//! was dropped: 1054), a declarer without the privileges or gone, or no
//! model: the column is `failed` with the reason and tried again every
//! minute. A table that is gone (dropped) takes its records with it.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine as _;
use sprig_ai::embedding::store::{EngineColumn, EngineColumns, EngineGeneration, State};
use sprig_ai::embedding::{self, failed, metrics};
use sprig_catalog::TenantCatalog;
use sprig_common::ids::{DbId, TenantId};
use sprig_common::{CancellationToken, Result, SprigCode, SprigError};
use sprig_doc::engine::SqlRunner as _;
use sprig_sql::embedcol::{self, quote};
use tokio::sync::Notify;

use super::engine::table_by_object;
use super::generation;
use crate::engine::table::{Family, TableDef};
use crate::http::sql::SqlEngine;
use crate::mongo::sql::SqlSession;
use crate::node_engine::{self, UnitLeader};
use crate::table_changes::{self, Watched};
use crate::tenant::TenantServices;

/// How long a tenant's list of columns, as read, stands.
const FRESH: Duration = Duration::from_secs(3);
/// The same for a tenant that had none (declarations here wake the
/// runner at once; one made through another node is seen within this).
const IDLE_FRESH: Duration = Duration::from_secs(10);
/// Change-log pages one round reads at most.
const MAX_PAGES: usize = 8;
/// Keys one round handles at most (changes, backfill and stale check):
/// the round's place is saved only after all are embedded, and one runner
/// serves every column of the node, so a round stays short.
const MAX_KEYS: usize = 512;
/// The bytes of one change-log page a round reads (pages are read until
/// [`MAX_KEYS`]).
const CHANGE_PAGE_BYTES: usize = 128 << 10;
/// How often a `declaring` record's table is read from the latest
/// catalog.
const DECLARING_CHECK: Duration = Duration::from_secs(5);
/// A failed column is tried again after this.
const RETRY: Duration = Duration::from_secs(60);
/// A stale check's window of keys.
const STALE_WINDOW: usize = 500;
/// Rest between two stale-check passes over a table.
const STALE_REST: Duration = Duration::from_secs(60);
/// A column whose table isn't in the catalog for this long (and that was
/// declared at least this long ago) is taken as dropped.
const GONE_AFTER: Duration = Duration::from_secs(30);
/// Rows up to which the runner switches a column stored as
/// `VARBINARY(4n)` to `VECTOR(n)` by itself: the switch checks (and
/// copies) every row and holds the table's other statements meanwhile, so
/// a larger table waits for its user's own `MODIFY c VECTOR(n)` or its
/// next generation's cutover.
const UPGRADE_MAX_ROWS: u64 = 50_000;
/// A switch that didn't happen (too many rows, an error) is tried again
/// after this.
const UPGRADE_RETRY: Duration = Duration::from_secs(30 * 60);
/// Rows one page of the search for bytes that aren't a vector reads.
const UPGRADE_PAGE: usize = 1_000;
/// The share of a column's stored values, in tenths, above which the
/// switch sets none of them to `NULL` (and the column fails, saying why):
/// so many values that aren't vectors means something else is wrong (a
/// model of other dimensions, say), and clearing them would throw every
/// vector away.
const CLEAR_MAX_TENTHS: u64 = 1;
/// Literal bytes one `UPDATE` of the clear names at most (each row is
/// matched by its key and the value it had when read).
const CLEAR_STATEMENT_BYTES: usize = 256 << 10;

fn notify() -> &'static Notify {
    static N: OnceLock<Notify> = OnceLock::new();
    N.get_or_init(Notify::new)
}

/// Starts a round soon (a column was declared in this process).
pub(crate) fn wake() {
    notify().notify_one();
}

fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis()),
    )
    .unwrap_or(i64::MAX)
}

/// A character string literal as its bytes in hexadecimal with the
/// connection's character set (`_utf8mb4 X'..'`): no quote or escape to
/// get wrong, whatever `sql_mode` says (`NO_BACKSLASH_ESCAPES`).
fn lit(s: &[u8]) -> String {
    format!("_utf8mb4 {}", hex_lit(s))
}

/// A number's text as a literal, when it is one (digits, a sign, a point
/// and an exponent only).
fn num_lit(s: &[u8]) -> Option<String> {
    let ok = !s.is_empty()
        && s.iter()
            .all(|b| matches!(b, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E'));
    ok.then(|| String::from_utf8_lossy(s).into_owned())
}

/// How a key column's values are written as literals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
    /// Integers and decimals: as they are.
    Number,
    /// Binary strings: `X'..'`.
    Binary,
    /// Everything else (text, dates and times, `ENUM`): a character string.
    Text,
}

impl KeyKind {
    fn of(f: Family) -> Self {
        match f {
            Family::Integer | Family::Decimal => KeyKind::Number,
            Family::Binary => KeyKind::Binary,
            _ => KeyKind::Text,
        }
    }

    /// The literal of a value's text (as a statement returns it).
    fn literal(self, v: &[u8]) -> Option<String> {
        match self {
            KeyKind::Number => num_lit(v),
            KeyKind::Binary => Some(hex_lit(v)),
            KeyKind::Text => Some(lit(v)),
        }
    }
}

fn hex_lit(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2 + 3);
    s.push_str("X'");
    for x in b {
        let _ = write!(s, "{x:02X}");
    }
    s.push('\'');
    s
}

/// What the runner needs of a table: its names and key.
#[derive(Debug, Clone)]
struct Table {
    db: String,
    name: String,
    /// Key columns: name and how its values are written.
    key: Vec<(String, KeyKind)>,
    /// Every column's name.
    columns: Vec<String>,
    def: Option<Arc<TableDef>>,
}

impl Table {
    fn of(cat: &TenantCatalog, def: &Arc<TableDef>) -> Option<Self> {
        let db = cat.databases.get(def.db)?.name.clone();
        let key = def
            .pk
            .iter()
            .map(|&i| {
                let c = def.columns.get(i)?;
                Some((c.name.clone(), KeyKind::of(Family::of(c.ty))))
            })
            .collect::<Option<Vec<_>>>()?;
        if def.hidden || key.is_empty() {
            return None;
        }
        Some(Self {
            db,
            name: def.name.clone(),
            key,
            columns: def.columns.iter().map(|c| c.name.clone()).collect(),
            def: Some(Arc::clone(def)),
        })
    }

    fn qualified(&self) -> String {
        format!("{}.{}", quote(&self.db), quote(&self.name))
    }

    fn key_list(&self) -> String {
        self.key
            .iter()
            .map(|(n, _)| quote(n))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// A key's literals from a row's text values.
    fn literals(&self, vals: &[Option<Vec<u8>>]) -> Option<Vec<String>> {
        self.key
            .iter()
            .zip(vals)
            .map(|((_, kind), v)| kind.literal(v.as_deref()?))
            .collect()
    }

    /// A key's literals from a change event's key (JSON), `None` when it
    /// can't stand for the key (a key the change reader couldn't decode).
    fn literals_of_json(&self, key: &serde_json::Value) -> Option<Vec<String>> {
        let o = key.as_object()?;
        self.key
            .iter()
            .map(|(n, kind)| {
                let v = o.iter().find(|(k, _)| k.eq_ignore_ascii_case(n))?.1;
                match (v, kind) {
                    (serde_json::Value::Number(x), _) => num_lit(x.to_string().as_bytes()),
                    (serde_json::Value::String(s), KeyKind::Binary) => Some(hex_lit(
                        &base64::engine::general_purpose::STANDARD.decode(s).ok()?,
                    )),
                    (serde_json::Value::String(s), k) => k.literal(s.as_bytes()),
                    _ => None,
                }
            })
            .collect()
    }

    /// `(k1 = a AND k2 = b) OR ...` for `keys`.
    fn matching(&self, keys: &[Vec<String>]) -> String {
        keys.iter()
            .map(|k| self.equal(k))
            .collect::<Vec<_>>()
            .join(" OR ")
    }

    /// `(k1 = a AND c = X'..') OR ...` for `rows` (a key and the bytes
    /// column `column` held when read).
    fn matching_value(&self, rows: &[(Vec<String>, Vec<u8>)], column: &str) -> String {
        rows.iter()
            .map(|(k, v)| {
                let key = self.equal(k);
                format!(
                    "({} AND {} = {})",
                    &key[1..key.len() - 1],
                    quote(column),
                    hex_lit(v)
                )
            })
            .collect::<Vec<_>>()
            .join(" OR ")
    }

    fn equal(&self, k: &[String]) -> String {
        let parts: Vec<String> = self
            .key
            .iter()
            .zip(k)
            .map(|((n, _), v)| format!("{} = {v}", quote(n)))
            .collect();
        format!("({})", parts.join(" AND "))
    }

    /// Rows after key `after` in key order: `(a > x) OR (a = x AND b > y)`.
    fn after(&self, after: &[String]) -> String {
        let mut ors = Vec::new();
        for i in 0..self.key.len().min(after.len()) {
            let mut ands: Vec<String> = (0..i)
                .map(|j| format!("{} = {}", quote(&self.key[j].0), after[j]))
                .collect();
            ands.push(format!("{} > {}", quote(&self.key[i].0), after[i]));
            ors.push(format!("({})", ands.join(" AND ")));
        }
        if self.key.len() < 2 || after.len() < 2 {
            return format!("({})", ors.join(" OR "));
        }
        // The first column's bound on its own as well, so the planner reads
        // a range and not the whole key in order (each page from the start).
        format!(
            "({} >= {} AND ({}))",
            quote(&self.key[0].0),
            after[0],
            ors.join(" OR ")
        )
    }

    fn order(&self) -> String {
        self.key_list()
    }

    /// Whether the table still has the column's three columns.
    fn has_columns(&self, column: &str) -> bool {
        let has = |n: &str| self.columns.iter().any(|c| c.eq_ignore_ascii_case(n));
        has(column)
            && has(&embedcol::src_column(column, None))
            && has(&embedcol::hash_column(column, None))
    }
}

/// A declarer's session and its row-level security exemption, which
/// lasts as long as the session.
struct Sess {
    sql: SqlSession,
    _exempt: crate::tenant::rls::ExemptGuard,
}

/// Where one generation's vectors go: the column's own (the current
/// generation) or a new generation's shadow columns.
#[derive(Debug, Clone)]
struct Target {
    /// A new generation's shadow.
    shadow: bool,
    /// The generation it fills.
    generation: u32,
    vec: String,
    src: String,
    hash: String,
    max_tokens: Option<u32>,
    /// The alias, for the metrics.
    model: String,
    /// Who it is filled as.
    user: u32,
}

impl Target {
    fn current(c: &EngineColumn) -> Self {
        Self {
            shadow: false,
            generation: c.generation,
            vec: c.column.clone(),
            src: embedcol::src_column(&c.column, None),
            hash: embedcol::hash_column(&c.column, None),
            max_tokens: c.max_input_tokens,
            model: c.model.alias.clone(),
            user: c.created_by,
        }
    }

    fn of(c: &EngineColumn, p: &EngineGeneration) -> Self {
        Self {
            shadow: true,
            generation: p.generation,
            vec: embedcol::vector_column(&c.column, Some(p.generation)),
            src: generation::shadow_src(&c.column, p),
            hash: embedcol::hash_column(&c.column, Some(p.generation)),
            max_tokens: p.max_input_tokens,
            model: p.model.alias.clone(),
            user: p.created_by,
        }
    }
}

/// What a generation's writes in one round came to.
#[derive(Debug, Default)]
struct Filled {
    embedded: u64,
    failures: u64,
    error: Option<String>,
    /// The keys passed over.
    failed_keys: Vec<Vec<String>>,
}

/// What the runner keeps of one column between rounds.
#[derive(Default)]
struct Live {
    /// Sessions by declarer (the column's and a new generation's).
    sessions: HashMap<u32, Sess>,
    failed_at: Option<Instant>,
    missing_since: Option<Instant>,
    /// The stale check's place, and when its last pass ended.
    stale_after: Option<Vec<String>>,
    stale_rest_from: Option<Instant>,
    /// The throttle: rows that may be handled now (`ai.embedding.rows_per_s`
    /// a second, at most one second's worth saved; below zero after a
    /// round that handled more), and when it was last topped up.
    allowance: Option<(Instant, f64)>,
    /// The vectors this runner wrote, by key (base64, as change events
    /// show them), until their change event is read: a write that only
    /// replaced a vector (same source, same hash) is the runner's own, not
    /// a user's.
    wrote: HashMap<Vec<String>, String>,
    /// A new generation that failed: when (tried again after [`RETRY`]).
    pending_failed_at: Option<Instant>,
    /// The new generation whose passed-over keys [`Live::shadow_failed`]
    /// holds.
    shadow_gen: u32,
    /// Keys whose write into the new generation failed: the check before
    /// its cutover doesn't wait for them (the stale check of the
    /// generation then current tries them again).
    shadow_failed: HashSet<Vec<String>>,
    /// When a new generation's shadow columns were first seen missing.
    shadow_missing_since: Option<Instant>,
    /// When a `declaring` record's table was last read from the latest
    /// catalog.
    declaring_checked: Option<Instant>,
    /// The new generation's check before its cutover: the last key of the
    /// page read, and whether the pass so far found only rows that failed.
    verify_after: Option<Vec<String>>,
    verify_clean: bool,
    /// When the switch of a `VARBINARY(4n)` column to `VECTOR(n)` was last
    /// tried.
    upgrade_at: Option<Instant>,
    /// Why the switch was refused without changing a row (too many values
    /// that aren't vectors): the column is `failed` with it, and only a
    /// new generation is worked on until the column no longer needs the
    /// switch.
    upgrade_refused: Option<String>,
    /// What the last switch attempt that didn't happen logged, so a
    /// column that waits (a large table, a declarer limited by row-level
    /// security, a model of other dimensions) logs once, and again only
    /// when that changes.
    upgrade_said: Option<String>,
}

/// Vectors remembered per column at most ([`Live::wrote`]).
const WROTE_MAX: usize = 10_000;

/// The runner's state.
struct Runner {
    svc: Arc<TenantServices>,
    login: Arc<sprig_auth::LoginService>,
    engine: Arc<SqlEngine>,
    live: HashMap<(u64, u64), Live>,
    known: HashMap<u64, (Instant, u64, Vec<EngineColumn>)>,
}

/// Starts the runner; it ends with `stop`.
pub(crate) fn spawn(
    svc: Arc<TenantServices>,
    login: Arc<sprig_auth::LoginService>,
    engine: Arc<SqlEngine>,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    // Every tenant whose unit this node leads, whether or not a client of
    // it reached this process (crate::led).
    let mut led = crate::led::Led::new(&svc);
    tokio::spawn(async move {
        let mut r = Runner {
            svc,
            login,
            engine,
            live: HashMap::new(),
            known: HashMap::new(),
        };
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                t = led.changed() => {
                    // A catalog load here: that tenant's columns are read
                    // again (all of them after a lagged feed).
                    match t {
                        Some(t) => {
                            r.known.remove(&t);
                        }
                        None => r.known.clear(),
                    }
                    continue;
                }
                () = notify().notified() => {
                    r.known.clear();
                }
                _ = timer.tick() => {}
            }
            if led.take_lagged() {
                r.known.clear();
            }
            let tenants = led.tenants(&r.svc).await;
            let led_now: BTreeSet<u64> = tenants.iter().copied().collect();
            r.known.retain(|t, _| led_now.contains(t));
            r.live.retain(|(t, _), _| led_now.contains(t));
            let mut backlog = 0u64;
            for t in tenants {
                backlog += r.tenant(TenantId(t)).await;
            }
            metrics::backlog(backlog);
        }
    })
}

/// The current generation's part of a round.
struct CurrentOut {
    backfilled: bool,
    backfill_after: Option<Vec<String>>,
    filled: Filled,
    handled: usize,
}

/// A new generation's part of a round.
#[derive(Default)]
struct PendingOut {
    backfilled: bool,
    backfill_after: Option<Vec<String>>,
    filled: Filled,
    handled: usize,
    /// The record as the cutover left it.
    cut_over: Option<EngineColumn>,
}

/// What a round's change-log read found.
struct Changes {
    keys: Vec<Vec<String>>,
    token: Option<String>,
    restart: Option<i64>,
    forced: HashSet<Vec<String>>,
    full_check: bool,
    caught_up: bool,
}

/// The settings a round runs with.
#[derive(Clone, Copy)]
struct Limits {
    backfill_per_s: u64,
    batch: usize,
    max_bytes: usize,
    /// Rows the throttle allows this round.
    budget: u64,
}

impl Runner {
    /// One look at tenant `t`'s columns; the keys still waiting.
    async fn tenant(&mut self, t: TenantId) -> u64 {
        if !matches!(
            node_engine::tenant_leader(t.0),
            UnitLeader::Here | UnitLeader::Any
        ) {
            self.known.remove(&t.0);
            self.live.retain(|(tt, _), _| *tt != t.0);
            return 0;
        }
        // The tenant's columns first (one scan of its records): a tenant
        // without any needs no catalog here, and is read again less often.
        let cached = self.svc.cache.cached(t).map(|c| c.version);
        let stale = self.known.get(&t.0).is_none_or(|k| {
            let every = if k.2.is_empty() { IDLE_FRESH } else { FRESH };
            k.0.elapsed() >= every || cached.is_some_and(|v| v != k.1)
        });
        if stale {
            match self.read_columns(t).await {
                Ok(list) => {
                    self.known
                        .insert(t.0, (Instant::now(), cached.unwrap_or(0), list));
                }
                Err(e) => {
                    tracing::debug!(tenant = %t, error = %e, "embedded columns not read");
                    return 0;
                }
            }
        }
        let cols = self
            .known
            .get(&t.0)
            .map(|k| k.2.clone())
            .unwrap_or_default();
        if cols.is_empty() {
            self.live.retain(|(tt, _), _| *tt != t.0);
            return 0;
        }
        // Its catalog, loaded on demand when no client brought it here.
        let cat = match self.svc.cache.cached(t) {
            Some(c) => c,
            None => match self
                .svc
                .cache
                .get(t, sprig_catalog::Freshness::Latest)
                .await
            {
                Ok(c) => c,
                Err(e) => {
                    tracing::debug!(tenant = %t, error = %e, "led tenant's catalog not loaded");
                    return 0;
                }
            },
        };
        if crate::engine::catalog::of(&cat).is_none() {
            return 0;
        }
        let ids: HashSet<(u64, u64)> = cols.iter().map(|c| (t.0, c.id)).collect();
        self.live.retain(|k, _| k.0 != t.0 || ids.contains(k));
        let mut waiting = 0;
        for c in cols {
            waiting += self.column(t, &cat, c).await;
        }
        waiting
    }

    async fn read_columns(&mut self, t: TenantId) -> Result<Vec<EngineColumn>> {
        let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
        let r = EngineColumns.all(&mut *tx).await;
        tx.rollback().await?;
        r
    }

    /// One round of column `c`; the keys still waiting.
    async fn column(&mut self, t: TenantId, cat: &TenantCatalog, c: EngineColumn) -> u64 {
        let key = (t.0, c.id);
        if c.state == State::Declaring {
            return Box::pin(self.declaring(t, cat, &c)).await;
        }
        let live = self.live.entry(key).or_default();
        let current_waits =
            c.state == State::Failed && live.failed_at.is_some_and(|f| f.elapsed() < RETRY);
        let pending_waits = c.pending.as_ref().is_none_or(|p| {
            p.state == State::Failed && live.pending_failed_at.is_some_and(|f| f.elapsed() < RETRY)
        });
        if current_waits && pending_waits {
            return 0;
        }
        let table = table_by_object(cat, c.object_id)
            .and_then(|d| Table::of(cat, &d))
            .filter(|tb| tb.has_columns(&c.column));
        let Some(table) = table else {
            let since = *live.missing_since.get_or_insert_with(Instant::now);
            let old = now_ms().saturating_sub(c.from_ms)
                > i64::try_from(GONE_AFTER.as_millis()).unwrap_or(i64::MAX);
            if since.elapsed() >= GONE_AFTER && old {
                self.forget(t, &c).await;
            }
            return 0;
        };
        live.missing_since = None;
        let cutting = c.pending.as_ref().is_some_and(|p| p.cutover);
        let upgradable = !cutting
            && table
                .def
                .as_deref()
                .is_some_and(|d| needs_upgrade(d, &c.column, c.model.dimensions));
        if !upgradable {
            live.upgrade_refused = None;
            live.upgrade_said = None;
        }
        if upgradable
            && live
                .upgrade_at
                .is_none_or(|at| at.elapsed() >= UPGRADE_RETRY)
        {
            live.upgrade_at = Some(Instant::now());
            Box::pin(self.try_upgrade(t, cat, &c, &table)).await;
        }
        // A switch refused for its values: the column stays `failed`
        // (only a new generation goes on) until it no longer needs one.
        let current_waits = current_waits
            || self
                .live
                .get(&key)
                .is_some_and(|l| l.upgrade_refused.is_some());
        match Box::pin(self.round(t, cat, &c, &table, current_waits)).await {
            Ok(waiting) => waiting,
            Err(e) => {
                let retryable = e.retryable;
                if let Some(l) = self.live.get_mut(&key) {
                    l.sessions.clear();
                    if !retryable {
                        l.failed_at = Some(Instant::now());
                    }
                }
                if retryable {
                    tracing::debug!(tenant = %t, column = %c.column, error = %e, "embedded column round failed; tried again");
                } else {
                    tracing::warn!(tenant = %t, column = %c.column, error = %e, "embedded column failed");
                    let _ = self.set_failed(t, c.id, &e.to_string()).await;
                }
                0
            }
        }
    }

    /// The switch of column `c` (still `VARBINARY(4n)`) to `VECTOR(n)`,
    /// or why it waits, logged once per reason.
    async fn try_upgrade(
        &mut self,
        t: TenantId,
        cat: &TenantCatalog,
        c: &EngineColumn,
        table: &Table,
    ) {
        let key = (t.0, c.id);
        let wait = if let Some(why) = c.model.local_mismatch() {
            // Its vectors are the bundled model's, not of the declared
            // length: a VECTOR column would refuse every one of them.
            Some(format!(
                "{why}; the column stays VARBINARY and isn't switched"
            ))
        } else if super::engine::bound_by_rls(cat, c.created_by, c.object_id) {
            // The switch reads and may clear every row, past the
            // declarer's policies: it waits for the user's own MODIFY
            // or the next generation's cutover, as the round does.
            Some(super::engine::rls_refused(&table.name).to_string())
        } else {
            None
        };
        if let Some(why) = wait {
            if self.live.entry(key).or_default().upgrade_said.as_deref() != Some(why.as_str()) {
                tracing::warn!(tenant = %t, table = %table.name, column = %c.column, embedding = c.id, reason = %why, "embedded column not switched to VECTOR");
                self.live.entry(key).or_default().upgrade_said = Some(why);
            }
        } else {
            match Box::pin(self.upgrade(t, c, table)).await {
                Ok(Upgrade::Switched) => {
                    tracing::info!(tenant = %t, table = %table.name, column = %c.column, embedding = c.id, "embedded column switched to VECTOR({}) in place", c.model.dimensions);
                    if let Some(l) = self.live.get_mut(&key) {
                        l.upgrade_refused = None;
                        l.upgrade_said = None;
                    }
                }
                Ok(Upgrade::TooLarge) => {
                    let said = format!("more than {UPGRADE_MAX_ROWS} rows");
                    if let Some(l) = self.live.get_mut(&key)
                        && l.upgrade_said.as_deref() != Some(said.as_str())
                    {
                        l.upgrade_said = Some(said);
                        tracing::info!(tenant = %t, table = %table.name, column = %c.column, embedding = c.id, "embedded column stays VARBINARY({}): more than {UPGRADE_MAX_ROWS} rows; ALTER TABLE ... MODIFY {} VECTOR({}) switches it", c.model.dimensions.saturating_mul(4), c.column, c.model.dimensions);
                    }
                }
                Ok(Upgrade::Refused(why)) => {
                    tracing::warn!(tenant = %t, table = %table.name, column = %c.column, embedding = c.id, reason = %why, "embedded column not switched to VECTOR; no row changed");
                    let _ = self.set_failed(t, c.id, &why).await;
                    if let Some(l) = self.live.get_mut(&key) {
                        l.upgrade_refused = Some(why);
                    }
                }
                Err(e) => {
                    if let Some(l) = self.live.get_mut(&key) {
                        l.sessions.clear();
                    }
                    tracing::warn!(tenant = %t, table = %table.name, column = %c.column, error = %e, "embedded column not switched to VECTOR; tried again later");
                }
            }
        }
    }

    /// A `declaring` record: made `backfilling` once the table has its
    /// columns (the `ALTER` committed, though its statement may have been
    /// stopped before it said so), removed when they don't come within
    /// [`DECLARE_GIVE_UP_MS`].
    async fn declaring(&mut self, t: TenantId, cat: &TenantCatalog, c: &EngineColumn) -> u64 {
        let key = (t.0, c.id);
        let has = |d: &TableDef| {
            let n = |x: &str| d.columns.iter().any(|k| k.name.eq_ignore_ascii_case(x));
            n(&c.column)
                && n(&embedcol::src_column(&c.column, None))
                && n(&embedcol::hash_column(&c.column, None))
        };
        let mut there = table_by_object(cat, c.object_id).is_some_and(|d| has(&d));
        if !there {
            // The cached catalog may lag the ALTER: the latest one, now and
            // then.
            let l = self.live.entry(key).or_default();
            if l.declaring_checked
                .is_none_or(|at| at.elapsed() >= DECLARING_CHECK)
            {
                l.declaring_checked = Some(Instant::now());
                there = self
                    .latest_def(t, c.object_id)
                    .await
                    .is_some_and(|d| has(&d));
            }
        }
        if there {
            match super::engine::confirm_declared(Arc::clone(&self.svc), t, vec![c.id]).await {
                Ok(()) => {
                    tracing::info!(tenant = %t, column = %c.column, embedding = c.id, "embedded column's declaration finished by the runner");
                    self.known.remove(&t.0);
                }
                Err(e) => {
                    tracing::debug!(tenant = %t, column = %c.column, error = %e, "declaring record not confirmed");
                }
            }
            return 1;
        }
        if now_ms().saturating_sub(c.from_ms) > super::engine::DECLARE_GIVE_UP_MS {
            match super::engine::remove_declared(Arc::clone(&self.svc), t, vec![c.id]).await {
                Ok(()) => {
                    tracing::info!(tenant = %t, column = %c.column, embedding = c.id, "embedded column's declaration never finished; its record removed");
                    self.known.remove(&t.0);
                    self.live.remove(&key);
                }
                Err(e) => {
                    tracing::debug!(tenant = %t, column = %c.column, error = %e, "declaring record not removed");
                }
            }
        }
        0
    }

    /// Removes the records of a column whose table is gone.
    async fn forget(&mut self, t: TenantId, c: &EngineColumn) {
        let r: Result<()> = async {
            let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
            EngineColumns.delete(&mut *tx, c.id).await?;
            tx.commit().await
        }
        .await;
        match r {
            Ok(()) => {
                tracing::info!(tenant = %t, column = %c.column, embedding = c.id, "embedded column's table is gone; its record removed");
                self.live.remove(&(t.0, c.id));
                self.known.remove(&t.0);
            }
            Err(e) => {
                tracing::debug!(tenant = %t, error = %e, "embedded column record not removed");
            }
        }
    }

    async fn set_failed(&mut self, t: TenantId, id: u64, why: &str) -> Result<()> {
        let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
        if let Some(mut c) = EngineColumns.get_for_update(&mut *tx, id).await? {
            c.state = State::Failed;
            c.last_error = Some(why.chars().take(1000).collect());
            EngineColumns.put(&mut *tx, &c).await?;
        }
        tx.commit().await
    }

    /// Switches column `c`, stored as `VARBINARY(4n)`, to `VECTOR(n)` in
    /// place, on a table of at most [`UPGRADE_MAX_ROWS`] rows. The engine
    /// checks every row (1292 in strict mode): a row whose bytes aren't a
    /// vector of `n` values gets `NULL` and no hash, so the runner embeds
    /// it again, and the switch runs once more; unless more than a tenth
    /// of the stored values aren't vectors, when no row is changed and the
    /// switch is refused ([`Upgrade::Refused`]).
    async fn upgrade(&mut self, t: TenantId, c: &EngineColumn, table: &Table) -> Result<Upgrade> {
        let key = (t.0, c.id);
        let user = c.created_by;
        self.session(t, key, user, table).await?;
        if self.rows_over(key, user, table).await? {
            return Ok(Upgrade::TooLarge);
        }
        let sql = format!(
            "ALTER TABLE {} {}",
            table.qualified(),
            super::engine::retype_spec(&c.column, c.model.dimensions)
        );
        match self.exec(key, user, &sql).await {
            Ok(_) => Ok(Upgrade::Switched),
            Err(e) if e.protocol().mysql_errno == 1292 => {
                let (checked, bad) = Box::pin(self.bad_vectors(key, table, c, false)).await?;
                if clear_refused(checked, bad) {
                    return Ok(Upgrade::Refused(format!(
                        "{} of the {checked} stored values of {} aren't vectors of {} values, so it wasn't switched to VECTOR({}) and none was set to NULL; fix or clear those values (UPDATE {} SET {} = NULL ...), or declare the column again with MODIFY COLUMN ... GENERATED BY EMBEDDING (a new generation, filled beside it), then the runner tries again within 30 minutes",
                        bad, c.column, c.model.dimensions, c.model.dimensions, table.name, c.column
                    )));
                }
                let (_, cleared) = Box::pin(self.bad_vectors(key, table, c, true)).await?;
                tracing::info!(tenant = %t, table = %table.name, column = %c.column, cleared, "embedded column: rows whose bytes weren't a vector set to NULL, to be embedded again");
                // The clear took a while: the table may have grown past the
                // switch's size meanwhile.
                if self.rows_over(key, user, table).await? {
                    return Ok(Upgrade::TooLarge);
                }
                self.exec(key, user, &sql).await.map(|_| Upgrade::Switched)
            }
            Err(e) => Err(e),
        }
    }

    /// Whether `table` has more than [`UPGRADE_MAX_ROWS`] rows.
    async fn rows_over(&mut self, key: (u64, u64), user: u32, table: &Table) -> Result<bool> {
        let rows = self
            .query(
                key,
                user,
                &format!(
                    "SELECT COUNT(*) FROM (SELECT 1 FROM {} LIMIT {}) AS x",
                    table.qualified(),
                    UPGRADE_MAX_ROWS + 1
                ),
            )
            .await?;
        let have: u64 = rows
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .and_then(|b| String::from_utf8_lossy(&b).parse().ok())
            .ok_or_else(|| SprigError::internal("the table's row count wasn't a number"))?;
        Ok(have > UPGRADE_MAX_ROWS)
    }

    /// The values of column `c` that a `VECTOR(n)` column wouldn't take
    /// (another length, a value that isn't finite), read in key order:
    /// `(stored values read, values that aren't vectors)`. With `clear`,
    /// each such value is set to `NULL` with its hash (no hash, so the
    /// runner embeds the row again) as the column's declarer, in the
    /// runner's write (no change event, trigger or timestamp), and only if
    /// the row still holds the bytes read: a value written meanwhile is
    /// left alone. The second number is then the rows cleared.
    async fn bad_vectors(
        &mut self,
        key: (u64, u64),
        table: &Table,
        c: &EngineColumn,
        clear: bool,
    ) -> Result<(u64, u64)> {
        let user = c.created_by;
        let dims = c.model.dimensions;
        let vec = quote(&c.column);
        let hash = embedcol::hash_column(&c.column, None);
        let n = table.key.len();
        let mut after: Option<Vec<String>> = None;
        let (mut checked, mut bad_or_cleared) = (0u64, 0u64);
        loop {
            let mut cond = format!("{vec} IS NOT NULL");
            if let Some(a) = &after {
                let _ = write!(cond, " AND {}", table.after(a));
            }
            let rows = self
                .query(
                    key,
                    user,
                    &format!(
                        "SELECT {}, {vec} FROM {} WHERE {cond} ORDER BY {} LIMIT {UPGRADE_PAGE}",
                        table.key_list(),
                        table.qualified(),
                        table.order()
                    ),
                )
                .await?;
            let full = rows.len() == UPGRADE_PAGE;
            let mut bad: Vec<(Vec<String>, Vec<u8>)> = Vec::new();
            for r in &rows {
                let Some(k) = table.literals(&r[..n.min(r.len())]) else {
                    continue;
                };
                checked += 1;
                let v = r.get(n).and_then(Option::as_deref);
                if let Some(b) = v.filter(|b| !sprig_exec::vector::valid_vector(b, dims)) {
                    bad.push((k.clone(), b.to_vec()));
                }
                after = Some(k);
            }
            if clear {
                for chunk in clear_chunks(&bad) {
                    let sql = format!(
                        "UPDATE {} SET {vec} = NULL, {} = NULL WHERE {}",
                        table.qualified(),
                        quote(&hash),
                        table.matching_value(chunk, &c.column)
                    );
                    let cols = vec![c.column.clone(), hash.clone()];
                    bad_or_cleared += super::write::scope(cols, self.exec(key, user, &sql)).await?;
                }
            } else {
                bad_or_cleared += u64::try_from(bad.len()).unwrap_or(u64::MAX);
            }
            if !full {
                return Ok((checked, bad_or_cleared));
            }
        }
    }

    /// `user`'s session for column `key`, opened on first use.
    async fn session(
        &mut self,
        t: TenantId,
        key: (u64, u64),
        user: u32,
        table: &Table,
    ) -> Result<()> {
        if self
            .live
            .get(&key)
            .is_some_and(|l| l.sessions.contains_key(&user))
        {
            return Ok(());
        }
        let name = crate::inherited::tenant_name(&self.svc, t).await?;
        let principal = crate::triggers::principal_of(&self.login, t.0, &name, user).await?;
        let sql = SqlSession::open(
            &self.engine.sessions,
            &self.engine.executor,
            &principal,
            "embedding",
            0,
            SocketAddr::from(([127, 0, 0, 1], 0)),
            None,
            64 << 20,
        )?;
        // The column holds every row's vector; readers' own policies apply
        // when they read it.
        let exempt = crate::tenant::rls::exempt_internal(
            sql.session_id(),
            t.0,
            "embedded column",
            &format!("{}.{}", table.db, table.name),
        );
        let l = self.live.entry(key).or_default();
        l.sessions.insert(
            user,
            Sess {
                sql,
                _exempt: exempt,
            },
        );
        Ok(())
    }

    fn sql_of(&mut self, key: (u64, u64), user: u32) -> Result<&mut SqlSession> {
        self.live
            .get_mut(&key)
            .and_then(|l| l.sessions.get_mut(&user).map(|s| &mut s.sql))
            .ok_or_else(|| SprigError::internal("the embedded column has no session"))
    }

    async fn query(
        &mut self,
        key: (u64, u64),
        user: u32,
        sql: &str,
    ) -> Result<sprig_doc::engine::Rows> {
        let s = self.sql_of(key, user)?;
        s.query(sql).await.map_err(|e| sql_error(&e))
    }

    async fn exec(&mut self, key: (u64, u64), user: u32, sql: &str) -> Result<u64> {
        let s = self.sql_of(key, user)?;
        s.exec(sql)
            .await
            .map(|d| d.affected)
            .map_err(|e| sql_error(&e))
    }

    /// The settings of `c`'s table and the throttle's allowance; `None`
    /// while the throttle holds the column back.
    #[allow(clippy::cast_precision_loss)] // rates far below 2^52
    fn limits(&mut self, key: (u64, u64), cat: &TenantCatalog, c: &EngineColumn) -> Option<Limits> {
        let (rows_per_s, backfill_per_s, batch, max_bytes) = {
            let sctx = cat.setting_ctx(&self.svc.dc).with_db(DbId(c.db_id));
            let get = |s: &'static sprig_settings::Setting<u64>| {
                self.svc.settings.get(s, &sctx, Some(&cat.settings))
            };
            (
                get(&embedding::ROWS_PER_S).max(1),
                get(&embedding::BACKFILL_ROWS_PER_S).max(1),
                usize::try_from(get(&embedding::BATCH_ROWS))
                    .unwrap_or(64)
                    .max(1),
                usize::try_from(get(&embedding::MAX_INPUT_BYTES)).unwrap_or(65_536),
            )
        };
        // The throttle: a bucket of `rows_per_s` a second. A round always
        // handles every key it read (its place moves past them), so the
        // bucket may go below zero; the next rounds wait until it refills.
        let rate = rows_per_s as f64;
        let l = self.live.entry(key).or_default();
        let (at, left) = l.allowance.unwrap_or((Instant::now(), rate));
        let left = (left + at.elapsed().as_secs_f64() * rate).min(rate);
        l.allowance = Some((Instant::now(), left));
        if left < 1.0 {
            return None;
        }
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // 1 ..= rows_per_s
        let budget = left as u64;
        Some(Limits {
            backfill_per_s,
            batch,
            max_bytes,
            budget,
        })
    }

    /// Step 1: the table's changes after the column's place.
    #[allow(clippy::many_single_char_names, clippy::too_many_lines)] // tenant, column, batch, key, vector; the read in order
    async fn changes(&mut self, t: TenantId, c: &EngineColumn, table: &Table) -> Result<Changes> {
        let key = (t.0, c.id);
        let mut out = Changes {
            keys: Vec::new(),
            token: c.token.clone(),
            restart: None,
            forced: HashSet::new(),
            full_check: false,
            caught_up: false,
        };
        let mut seen: HashSet<Vec<String>> = HashSet::new();
        let vec_col = c.column.clone();
        let hash_col = embedcol::hash_column(&c.column, None);
        let (Some(log), Ok(eng), Some(def)) = (
            crate::changelog::changes(),
            crate::engine::engine(),
            table.def.as_ref(),
        ) else {
            // No change log here: only the stale check finds changes.
            out.full_check = true;
            out.caught_up = true;
            return Ok(out);
        };
        let object = u32::try_from(c.object_id)
            .map_err(|_| SprigError::internal("an engine table's object id"))?;
        let tables: HashMap<u32, Watched> = std::iter::once((
            object,
            Watched {
                def: Arc::clone(def),
                db: table.db.clone(),
            },
        ))
        .collect();
        let consumer = format!("embedding:{}:{}", t.0, c.id);
        for page in 0..MAX_PAGES {
            let from_ms = if out.token.is_none() && page == 0 {
                c.from_ms.max(1)
            } else {
                0
            };
            match table_changes::read(
                eng,
                &log,
                t.0,
                &tables,
                out.token.as_deref(),
                from_ms,
                CHANGE_PAGE_BYTES,
                Duration::ZERO,
                &consumer,
            )
            .await
            {
                Ok(b) => {
                    for e in &b.events {
                        if e.op == "d" {
                            continue;
                        }
                        match table.literals_of_json(&e.key) {
                            Some(k) => {
                                let ours = self.live.get_mut(&key).and_then(|l| {
                                    let w = l.wrote.remove(&k)?;
                                    Some(after_vector(e, &vec_col) == Some(w))
                                });

                                if ours != Some(true) && user_wrote_vector(e, &vec_col, &hash_col) {
                                    out.forced.insert(k.clone());
                                }
                                if seen.insert(k.clone()) {
                                    out.keys.push(k);
                                }
                            }
                            None => out.full_check = true,
                        }
                    }
                    out.token = Some(b.next);
                    if b.at_end {
                        out.caught_up = true;
                        break;
                    }
                    if out.keys.len() >= MAX_KEYS {
                        break;
                    }
                }
                Err(e) if e.code() == Some(SprigCode::SinkSourceLost) => {
                    tracing::warn!(tenant = %t, column = %c.column, error = %e, "the embedded column's change-log place is gone; starting over with a full pass");
                    out.restart = Some(now_ms());
                    out.token = None;
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    /// One round (see the module docs); the keys still waiting. With
    /// `current_waits` (the current generation failed a moment ago) only a
    /// new generation is worked on.
    #[allow(clippy::too_many_lines)] // the round's steps in order
    async fn round(
        &mut self,
        t: TenantId,
        cat: &TenantCatalog,
        c: &EngineColumn,
        table: &Table,
        current_waits: bool,
    ) -> Result<u64> {
        let key = (t.0, c.id);
        let Some(lim) = self.limits(key, cat, c) else {
            return Ok(1);
        };
        // 1. Changes, for every generation.
        let ch = self.changes(t, c, table).await?;
        // 2.–4. The current generation. The column fills every row: its
        //    declarer must not be limited by the table's row-level security
        //    (policies added later included).
        // A cutover marked: its ALTER may have renamed the shadow into place
        // already, so the current generation's columns may be the new one's;
        // only the new generation's part runs (it finishes the cutover).
        let cutting = c.pending.as_ref().is_some_and(|p| p.cutover);
        // A local alias recorded with other dimensions than the bundled
        // model's (declared before aliases were checked): a `VECTOR(n)`
        // column refuses every vector the runner makes, so it fails saying
        // why; a `VARBINARY` one keeps being filled as before, and says why
        // it isn't switched.
        let mismatch = c.model.local_mismatch();
        let is_vector = table.def.as_deref().is_some_and(|d| {
            d.columns
                .iter()
                .any(|x| x.name.eq_ignore_ascii_case(&c.column) && x.vector.is_some())
        });
        let note = mismatch
            .as_ref()
            .filter(|_| !is_vector)
            .map(|why| format!("{why}; the column stays VARBINARY and isn't switched to VECTOR: declare it again with MODIFY COLUMN ... USING MODEL '{}' (a new generation)", embedding::LOCAL_ALIAS));
        let current: Option<Result<CurrentOut>> = if current_waits || cutting {
            None
        } else if let Some(why) = mismatch.as_ref().filter(|_| is_vector) {
            Some(Err(failed(format!(
                "embedded column {}: {why}; declare it again with MODIFY COLUMN ... USING MODEL '{}' (a new generation)",
                c.column,
                embedding::LOCAL_ALIAS
            ))))
        } else if super::engine::bound_by_rls(cat, c.created_by, c.object_id) {
            Some(Err(super::engine::rls_refused(&table.name)))
        } else {
            Some(Box::pin(self.current_part(t, c, table, &ch, lim)).await)
        };
        let current = match current {
            // A lock wait, a lost session: the whole round again.
            Some(Err(e)) if e.retryable => return Err(e),
            // Without a new generation, the column's failure as before.
            Some(Err(e)) if c.pending.is_none() => return Err(e),
            x => x,
        };
        // A new generation: filled, checked and cut over beside it.
        let used = current
            .as_ref()
            .map_or(0, |r| r.as_ref().map_or(0, |o| o.handled));
        let pending: Option<Result<PendingOut>> = match &c.pending {
            Some(p)
                if !(p.state == State::Failed
                    && self
                        .live
                        .get(&key)
                        .and_then(|l| l.pending_failed_at)
                        .is_some_and(|f| f.elapsed() < RETRY)) =>
            {
                let lim = Limits {
                    budget: lim.budget.saturating_sub(used as u64).max(1),
                    ..lim
                };
                Some(Box::pin(self.pending_part(t, cat, c, p, table, &ch, lim)).await)
            }
            _ => None,
        };
        let pending = match pending {
            Some(Err(e)) if e.retryable => return Err(e),
            x => x,
        };
        let handled = used
            + pending
                .as_ref()
                .map_or(0, |r| r.as_ref().map_or(0, |o| o.handled));
        #[allow(clippy::cast_precision_loss)] // at most a few thousand keys
        let spent = handled as f64;
        if handled > 0
            && let Some(l) = self.live.get_mut(&key)
            && let Some(a) = &mut l.allowance
        {
            a.1 -= spent;
        }
        let waiting = if ch.caught_up { 0 } else { handled as u64 };
        // 5. The place, after the writes, in one record transaction.
        let cut = pending
            .as_ref()
            .and_then(|r| r.as_ref().ok())
            .and_then(|o| o.cut_over.clone());
        let current_ok = matches!(current, Some(Ok(_)));
        let pending_changed = match (&pending, &c.pending) {
            (Some(Ok(o)), Some(p)) => {
                o.backfilled != p.backfilled
                    || o.backfill_after != p.backfill_after
                    || o.filled.embedded > 0
                    || o.filled.failures > 0
                    || p.state == State::Failed
                    || (o.filled.error.is_none() && p.last_error.is_some())
            }
            (Some(Err(_)), _) => true,
            _ => false,
        };
        let changed = cut.is_some()
            || pending_changed
            || match &current {
                Some(Ok(o)) => {
                    ch.token != c.token
                        || o.backfilled != c.backfilled
                        || o.backfill_after != c.backfill_after
                        || o.filled.embedded > 0
                        || o.filled.failures > 0
                        || c.state == State::Failed
                        || (o.backfilled && c.state != State::Ready)
                        || (o.filled.error.is_none() && c.last_error != note)
                }
                Some(Err(_)) => true,
                None => false,
            };
        if !changed {
            return Ok(waiting);
        }
        // A failed generation with a cutover mark: whether its shadow is
        // still there (the latest catalog), so the mark is a crash's left
        // before the ALTER.
        let shadow_there = match (&pending, &c.pending) {
            (Some(Err(_)), Some(p)) if p.cutover => self
                .latest_def(t, c.object_id)
                .await
                .is_some_and(|d| generation::has_shadow(&d, &c.column, p)),
            _ => false,
        };
        let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
        let Some(mut row) = EngineColumns.get_for_update(&mut *tx, c.id).await? else {
            tx.rollback().await?;
            return Ok(waiting);
        };
        if cut.is_some() {
            // Cut over in this round: the record is the new generation's;
            // only the change-log place is this round's.
            if current_ok {
                row.token.clone_from(&ch.token);
                if let Some(at) = ch.restart {
                    row.from_ms = at;
                }
            }
        } else {
            match &current {
                Some(Ok(o)) => {
                    row.token.clone_from(&ch.token);
                    if let Some(at) = ch.restart {
                        row.from_ms = at;
                    }
                    row.backfilled = o.backfilled;
                    row.backfill_after.clone_from(&o.backfill_after);
                    row.rows_embedded = row.rows_embedded.saturating_add(o.filled.embedded);
                    row.rows_failed = row.rows_failed.saturating_add(o.filled.failures);
                    row.state = if o.backfilled {
                        State::Ready
                    } else {
                        State::Backfilling
                    };
                    // The last row's error, or none once a round passes over
                    // no row (but why the column isn't switched, if so).
                    row.last_error = o
                        .filled
                        .error
                        .as_ref()
                        .map(|e| e.chars().take(1000).collect())
                        .or_else(|| note.clone());
                }
                Some(Err(e)) => {
                    tracing::warn!(tenant = %t, column = %c.column, error = %e, "embedded column failed; its new generation goes on");
                    row.state = State::Failed;
                    row.last_error = Some(e.to_string().chars().take(1000).collect());
                }
                None => {}
            }
            if let (Some(r), Some(p)) = (&pending, c.pending.as_ref())
                && let Some(q) = row.pending.as_mut()
                && q.generation == p.generation
            {
                match r {
                    Ok(o) => {
                        q.backfilled = o.backfilled;
                        q.backfill_after.clone_from(&o.backfill_after);
                        q.rows_embedded = q.rows_embedded.saturating_add(o.filled.embedded);
                        q.rows_failed = q.rows_failed.saturating_add(o.filled.failures);
                        q.state = State::Backfilling;
                        q.last_error = o
                            .filled
                            .error
                            .as_ref()
                            .map(|e| e.chars().take(1000).collect());
                    }
                    Err(e) => {
                        tracing::warn!(tenant = %t, column = %c.column, generation = p.generation, error = %e, "embedded column's new generation failed; the current one stays");
                        q.state = State::Failed;
                        q.last_error = Some(e.to_string().chars().take(1000).collect());
                        // A cutover mark a crash left before its ALTER (the
                        // shadow is still there): cleared, so declaring the
                        // generation again or giving it up isn't refused.
                        if q.cutover && shadow_there {
                            q.cutover = false;
                        }
                    }
                }
            }
        }
        EngineColumns.put(&mut *tx, &row).await?;
        tx.commit().await?;
        let row_id = row.id;
        if let Some(k) = self.known.get_mut(&t.0)
            && let Some(x) = k.2.iter_mut().find(|x| x.id == row_id)
        {
            *x = row;
        }
        if let Some(l) = self.live.get_mut(&key) {
            match &current {
                Some(Ok(_)) => l.failed_at = None,
                Some(Err(_)) => l.failed_at = Some(Instant::now()),
                None => {}
            }
            match &pending {
                Some(Ok(_)) => l.pending_failed_at = None,
                Some(Err(_)) => l.pending_failed_at = Some(Instant::now()),
                None => {}
            }
        }
        Ok(waiting)
    }

    /// Steps 2 to 4 for the current generation: its backfill, its stale
    /// check and the writes of every key the round found.
    #[allow(clippy::too_many_lines, clippy::many_single_char_names)] // the steps in order
    async fn current_part(
        &mut self,
        t: TenantId,
        c: &EngineColumn,
        table: &Table,
        ch: &Changes,
        lim: Limits,
    ) -> Result<CurrentOut> {
        let key = (t.0, c.id);
        let target = Target::current(c);
        let mut keys = ch.keys.clone();
        let mut seen: HashSet<Vec<String>> = keys.iter().cloned().collect();
        let mut push = |k: Vec<String>, keys: &mut Vec<Vec<String>>| {
            if seen.insert(k.clone()) {
                keys.push(k);
            }
        };
        // 2. Backfill.
        let mut backfilled = c.backfilled && ch.restart.is_none();
        let mut backfill_after = if ch.restart.is_some() {
            None
        } else {
            c.backfill_after.clone()
        };
        if !backfilled {
            self.session(t, key, target.user, table).await?;
            let room = usize::try_from(lim.budget.min(lim.backfill_per_s))
                .unwrap_or(lim.batch)
                .saturating_sub(keys.len())
                .clamp(1, MAX_KEYS);
            let mut sql = format!("SELECT {} FROM {}", table.key_list(), table.qualified());
            if let Some(a) = &backfill_after {
                sql.push_str(" WHERE ");
                sql.push_str(&table.after(a));
            }
            let _ = write!(sql, " ORDER BY {} LIMIT {room}", table.order());
            let rows = self.query(key, target.user, &sql).await?;
            if rows.len() < room {
                backfilled = true;
            }
            for r in &rows {
                if let Some(k) = table.literals(r) {
                    backfill_after = Some(k.clone());
                    push(k, &mut keys);
                }
            }
        }
        // 3. Stale check, once backfilled and caught up with the changes
        //    (a row whose change is still to be handled isn't missed).
        if backfilled && ch.caught_up && keys.is_empty() {
            let l = self.live.entry(key).or_default();
            let resting =
                l.stale_rest_from.is_some_and(|f| f.elapsed() < STALE_REST) && !ch.full_check;
            if !resting {
                let after = l.stale_after.clone();
                self.session(t, key, target.user, table).await?;
                let window = usize::try_from((lim.backfill_per_s / 10).max(1))
                    .unwrap_or(STALE_WINDOW)
                    .min(STALE_WINDOW);
                let mut sql = format!(
                    "SELECT {}, NOT ({} <=> UNHEX(MD5({}))) FROM {}",
                    table.key_list(),
                    quote(&target.hash),
                    quote(&target.src),
                    table.qualified()
                );
                if let Some(a) = &after {
                    sql.push_str(" WHERE ");
                    sql.push_str(&table.after(a));
                }
                let _ = write!(sql, " ORDER BY {} LIMIT {window}", table.order());
                let rows = self.query(key, target.user, &sql).await?;
                let n = table.key.len();
                let mut last = None;
                let mut repaired = 0u64;
                for r in &rows {
                    let Some(k) = table.literals(&r[..n.min(r.len())]) else {
                        continue;
                    };
                    last = Some(k.clone());
                    if r.get(n).and_then(Option::as_deref) == Some(&b"1"[..]) {
                        repaired += 1;
                        push(k, &mut keys);
                    }
                    if keys.len() >= MAX_KEYS {
                        break;
                    }
                }
                if repaired > 0 && c.state == State::Ready {
                    tracing::warn!(tenant = %t, column = %c.column, rows = repaired, "the stale-hash check found rows whose changes the embedded column had missed");
                }
                let l = self.live.entry(key).or_default();
                if rows.len() < window {
                    l.stale_after = None;
                    l.stale_rest_from = Some(Instant::now());
                } else {
                    l.stale_after = last;
                }
            }
        }
        // 4. Read again, embed, write: every key read, so the place kept
        //    covers them all.
        let filled = if keys.is_empty() {
            Filled::default()
        } else {
            self.session(t, key, target.user, table).await?;
            Box::pin(self.fill(t, key, c, table, &target, &keys, &ch.forced, lim)).await?
        };
        Ok(CurrentOut {
            backfilled,
            backfill_after,
            filled,
            handled: keys.len(),
        })
    }

    /// A new generation's part of a round: its backfill, the keys the
    /// changes named, and once every row was visited, a check of every
    /// row's shadow hash; none stale (but rows that failed): the cutover.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)] // the steps in order
    async fn pending_part(
        &mut self,
        t: TenantId,
        cat: &TenantCatalog,
        c: &EngineColumn,
        p: &EngineGeneration,
        table: &Table,
        ch: &Changes,
        lim: Limits,
    ) -> Result<PendingOut> {
        let key = (t.0, c.id);
        {
            let l = self.live.entry(key).or_default();
            if l.shadow_gen != p.generation {
                l.shadow_gen = p.generation;
                l.shadow_failed.clear();
                l.shadow_missing_since = None;
            }
        }
        // Its declarer must not be limited by the table's row policies.
        if super::engine::bound_by_rls(cat, p.created_by, c.object_id) {
            return Err(super::engine::rls_refused(&table.name));
        }
        // A local alias recorded with other dimensions: its shadow, and the
        // column after its cutover, would refuse the bundled model's
        // vectors.
        if let Some(why) = p.model.local_mismatch() {
            return Err(failed(format!(
                "the new generation {} of {}: {why}; declare it again with a local alias of {} dimensions",
                p.generation,
                c.column,
                embedding::LOCAL_DIMENSIONS
            )));
        }
        // Its shadow columns, in the latest catalog when this one lacks them.
        let mut def = table.def.clone();
        if !def
            .as_ref()
            .is_some_and(|d| generation::has_shadow(d, &c.column, p))
        {
            def = self.latest_def(t, c.object_id).await;
        }
        let Some(def) = def else {
            return Ok(PendingOut {
                backfilled: p.backfilled,
                backfill_after: p.backfill_after.clone(),
                ..PendingOut::default()
            });
        };
        if !generation::has_shadow(&def, &c.column, p) {
            if p.cutover {
                // The cutover's ALTER ran; its record wasn't finished.
                let row = self.finish_cutover(t, c, p.generation).await?;
                return Ok(PendingOut {
                    cut_over: row,
                    ..PendingOut::default()
                });
            }
            let l = self.live.entry(key).or_default();
            let since = *l.shadow_missing_since.get_or_insert_with(Instant::now);
            if since.elapsed() < GONE_AFTER {
                return Ok(PendingOut {
                    backfilled: p.backfilled,
                    backfill_after: p.backfill_after.clone(),
                    ..PendingOut::default()
                });
            }
            return Err(failed(format!(
                "the new generation {} of {}: its shadow columns are gone; declare it again with MODIFY COLUMN",
                p.generation, c.column
            )));
        }
        if let Some(l) = self.live.get_mut(&key) {
            l.shadow_missing_since = None;
        }
        let target = Target::of(c, p);
        self.session(t, key, target.user, table).await?;
        let mut keys = ch.keys.clone();
        let mut seen: HashSet<Vec<String>> = keys.iter().cloned().collect();
        let mut backfilled = p.backfilled && ch.restart.is_none();
        let mut backfill_after = if ch.restart.is_some() {
            None
        } else {
            p.backfill_after.clone()
        };
        let room = usize::try_from(lim.budget.min(lim.backfill_per_s))
            .unwrap_or(lim.batch)
            .saturating_sub(keys.len())
            .clamp(1, MAX_KEYS);
        let mut ready = false;
        if !backfilled {
            let mut sql = format!("SELECT {} FROM {}", table.key_list(), table.qualified());
            if let Some(a) = &backfill_after {
                sql.push_str(" WHERE ");
                sql.push_str(&table.after(a));
            }
            let _ = write!(sql, " ORDER BY {} LIMIT {room}", table.order());
            let rows = self.query(key, target.user, &sql).await?;
            if rows.len() < room {
                backfilled = true;
            }
            for r in &rows {
                if let Some(k) = table.literals(r) {
                    backfill_after = Some(k.clone());
                    if seen.insert(k.clone()) {
                        keys.push(k);
                    }
                }
            }
        } else if ch.caught_up && keys.is_empty() {
            // Every row visited and no change waiting: the rows whose
            // shadow hash isn't their source's. None (but rows that
            // failed): cut over.
            // A pass reads them in pages after the last key, so rows that
            // failed before don't hide the rest; ready when a whole pass
            // found none but those.
            let (after, clean) = self.live.get(&key).map_or((None, true), |l| {
                (
                    l.verify_after.clone(),
                    l.verify_after.is_none() || l.verify_clean,
                )
            });
            let mut sql = format!(
                "SELECT {} FROM {} WHERE NOT ({} <=> UNHEX(MD5({})))",
                table.key_list(),
                table.qualified(),
                quote(&target.hash),
                quote(&target.src),
            );
            if let Some(a) = &after {
                sql.push_str(" AND ");
                sql.push_str(&table.after(a));
            }
            let _ = write!(sql, " ORDER BY {} LIMIT {MAX_KEYS}", table.order());
            let rows = self.query(key, target.user, &sql).await?;
            let failed_before = self
                .live
                .get(&key)
                .map(|l| l.shadow_failed.clone())
                .unwrap_or_default();
            let mut last = None;
            for r in &rows {
                if let Some(k) = table.literals(r) {
                    last = Some(k.clone());
                    if failed_before.contains(&k) {
                        continue;
                    }
                    if seen.insert(k.clone()) {
                        keys.push(k);
                    }
                }
            }
            let clean = clean && keys.is_empty();
            let l = self.live.entry(key).or_default();
            if rows.len() < MAX_KEYS {
                // The pass ended.
                ready = clean;
                l.verify_after = None;
                l.verify_clean = true;
            } else {
                l.verify_after = last;
                l.verify_clean = clean;
            }
        }
        let filled = if keys.is_empty() {
            Filled::default()
        } else {
            let f =
                Box::pin(self.fill(t, key, c, table, &target, &keys, &HashSet::new(), lim)).await?;
            if let Some(l) = self.live.get_mut(&key) {
                l.shadow_failed.extend(f.failed_keys.iter().cloned());
            }
            f
        };
        let handled = keys.len();
        if ready {
            let row = Box::pin(self.cutover(t, c, p, table, &target)).await?;
            return Ok(PendingOut {
                backfilled,
                backfill_after,
                filled,
                handled,
                cut_over: row,
            });
        }
        Ok(PendingOut {
            backfilled,
            backfill_after,
            filled,
            handled,
            cut_over: None,
        })
    }

    /// The engine's definition of table `object` in the tenant's latest
    /// catalog.
    async fn latest_def(&mut self, t: TenantId, object: u64) -> Option<Arc<TableDef>> {
        latest_def_in(&self.svc, t, object).await
    }

    /// Generation `p`'s cutover: marked in the record (under its lock, so a
    /// `MODIFY` meanwhile is refused), the `ALTER TABLE` that renames the
    /// shadow into place, then the record. `None` when the record no
    /// longer has `p` (a `MODIFY` won the lock), or the table's latest
    /// definition doesn't have its shadow.
    ///
    /// The statement is made from the table's latest definition, read
    /// under the record's lock right before the mark commits, not from the
    /// catalog the round began with: a `CREATE VECTOR INDEX` or `DROP
    /// INDEX` on the column while the generation was checked is kept as
    /// the user left it (the `ALTER` drops the old column with whatever
    /// index it has, and declares again only the ones it names).
    async fn cutover(
        &mut self,
        t: TenantId,
        c: &EngineColumn,
        p: &EngineGeneration,
        table: &Table,
        target: &Target,
    ) -> Result<Option<EngineColumn>> {
        let key = (t.0, c.id);
        let sql = {
            let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
            let Some(mut row) = EngineColumns.get_for_update(&mut *tx, c.id).await? else {
                tx.rollback().await?;
                return Ok(None);
            };
            match row.pending.as_mut() {
                Some(q) if q.generation == p.generation && q.state != State::Failed => {
                    q.cutover = true;
                }
                _ => {
                    tx.rollback().await?;
                    return Ok(None);
                }
            }
            let svc = Arc::clone(&self.svc);
            let latest = latest_def_in(&svc, t, c.object_id)
                .await
                .filter(|d| generation::has_shadow(d, &c.column, p));
            let Some(def) = latest else {
                tx.rollback().await?;
                return Ok(None);
            };
            EngineColumns.put(&mut *tx, &row).await?;
            tx.commit().await?;
            cutover_statement(&def, &table.qualified(), &c.column, p)
        };
        let ran = self.exec(key, target.user, &sql).await;
        match ran {
            Ok(_) => {}
            Err(e) => {
                // It may have run all the same (a lost answer, another
                // process that led a moment ago): the table says.
                let gone = self
                    .latest_def(t, c.object_id)
                    .await
                    .is_some_and(|d| !generation::has_shadow(&d, &c.column, p));
                if !gone {
                    metrics::cutovers("failed");
                    let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
                    if let Some(mut row) = EngineColumns.get_for_update(&mut *tx, c.id).await?
                        && let Some(q) = row.pending.as_mut()
                        && q.generation == p.generation
                    {
                        q.cutover = false;
                        EngineColumns.put(&mut *tx, &row).await?;
                        tx.commit().await?;
                    } else {
                        tx.rollback().await?;
                    }
                    return Err(e);
                }
            }
        }
        self.finish_cutover(t, c, p.generation).await
    }

    /// The record after generation `g`'s cutover ran: the new generation
    /// current.
    async fn finish_cutover(
        &mut self,
        t: TenantId,
        c: &EngineColumn,
        g: u32,
    ) -> Result<Option<EngineColumn>> {
        let key = (t.0, c.id);
        let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
        let Some(row) = EngineColumns.get_for_update(&mut *tx, c.id).await? else {
            tx.rollback().await?;
            return Ok(None);
        };
        let Some(q) = row.pending.clone().filter(|q| q.generation == g) else {
            tx.rollback().await?;
            return Ok(None);
        };
        let new = row.cut_over(&q);
        EngineColumns.put(&mut *tx, &new).await?;
        tx.commit().await?;
        metrics::cutovers("done");
        tracing::info!(tenant = %t, column = %c.column, embedding = c.id, generation = g, model = %q.alias, "embedded column: new generation cut over");
        if let Some(l) = self.live.get_mut(&key) {
            l.wrote.clear();
            l.stale_after = None;
            l.stale_rest_from = None;
            l.shadow_failed.clear();
            l.failed_at = None;
            l.pending_failed_at = None;
        }
        Ok(Some(new))
    }

    /// Whether column `c`'s record still has `target`'s generation where
    /// this round found it: else a retryable error (the round ends, and
    /// the next one reads the record again).
    async fn fence(&mut self, t: TenantId, c: &EngineColumn, target: &Target) -> Result<()> {
        let mut tx = super::super::ai_fn::writers(&self.svc).begin(t).await?;
        let row = EngineColumns.get(&mut *tx, c.id).await;
        tx.rollback().await?;
        let ok = row?.is_some_and(|r| {
            if target.shadow {
                r.pending
                    .as_ref()
                    .is_some_and(|p| p.generation == target.generation)
            } else {
                r.generation == target.generation && r.pending.as_ref().is_none_or(|p| !p.cutover)
            }
        });
        if ok {
            return Ok(());
        }
        let mut e = SprigError::internal(format!(
            "embedded column {}: its generation {} changed during the round",
            c.column, target.generation
        ));
        e.retryable = true;
        Err(e)
    }

    /// Writes the vectors of `keys` into `target`, a batch at a time; a
    /// batch failing on one row's values is done row by row, the failing
    /// rows passed over.
    #[allow(clippy::too_many_arguments)] // the column, its target and the keys
    async fn fill(
        &mut self,
        t: TenantId,
        key: (u64, u64),
        c: &EngineColumn,
        table: &Table,
        target: &Target,
        keys: &[Vec<String>],
        forced: &HashSet<Vec<String>>,
        lim: Limits,
    ) -> Result<Filled> {
        let mut out = Filled::default();
        for chunk in keys.chunks(lim.batch) {
            // A round that read an older record (a leader change, a
            // cutover by another round) writes nothing more.
            self.fence(t, c, target).await?;
            match self
                .embed_rows(key, table, target, chunk, forced, lim.max_bytes)
                .await
            {
                Ok(n) => out.embedded += n,
                // A lock wait, a lost session: the whole round again.
                Err(e) if e.retryable => return Err(e),
                // The model, the declarer's rights, a lost column: the
                // generation's problem, whatever the batch's size; it
                // fails and its place stays.
                Err(e) if !is_row_error(&e) => return Err(e),
                // Something about one row (a constraint, a value that
                // doesn't fit): row by row, the failing rows passed over
                // and counted.
                Err(first) => {
                    let mut last = first;
                    let mut failed = 0u64;
                    for k in chunk {
                        match self
                            .embed_rows(
                                key,
                                table,
                                target,
                                std::slice::from_ref(k),
                                forced,
                                lim.max_bytes,
                            )
                            .await
                        {
                            Ok(n) => out.embedded += n,
                            Err(e) if e.retryable || !is_row_error(&e) => return Err(e),
                            Err(e) => {
                                failed += 1;
                                tracing::warn!(tenant = %t, column = %c.column, shadow = target.shadow, key = ?k, error = %e, "an embedded column's row failed and was passed over");
                                out.failed_keys.push(k.clone());
                                last = e;
                            }
                        }
                    }
                    out.failures += failed;
                    if failed > 0 {
                        out.error = Some(last.to_string());
                    }
                }
            }
        }
        Ok(out)
    }

    /// Embeds the rows of `keys` whose `target` vector isn't their
    /// source's; the rows written.
    #[allow(clippy::too_many_lines)] // read, embed, write
    async fn embed_rows(
        &mut self,
        key: (u64, u64),
        table: &Table,
        target: &Target,
        keys: &[Vec<String>],
        forced: &HashSet<Vec<String>>,
        max_bytes: usize,
    ) -> Result<u64> {
        let user = target.user;
        let src = quote(&target.src);
        let hash = quote(&target.hash);
        let vec = quote(&target.vec);
        let n = table.key.len();
        let sql = format!(
            "SELECT {}, {src}, MD5({src}), LOWER(HEX({hash})), {vec} IS NULL FROM {} WHERE {}",
            table.key_list(),
            table.qualified(),
            table.matching(keys)
        );
        let rows = self.query(key, user, &sql).await?;
        let model = target.model.as_str();
        let mut texts: Vec<String> = Vec::new();
        let mut todo: Vec<(Vec<String>, Option<String>, usize)> = Vec::new();
        let mut skipped = 0u64;
        for r in rows {
            let Some(k) = table.literals(&r[..n.min(r.len())]) else {
                continue;
            };
            let source = r.get(n).cloned().flatten();
            let md5 = r
                .get(n + 1)
                .cloned()
                .flatten()
                .map(|b| String::from_utf8_lossy(&b).into_owned());
            let have = r
                .get(n + 2)
                .cloned()
                .flatten()
                .map(|b| String::from_utf8_lossy(&b).into_owned());
            let vec_null = r.get(n + 3).and_then(Option::as_deref) == Some(&b"1"[..]);
            let blank = source
                .as_deref()
                .is_none_or(|s| String::from_utf8_lossy(s).trim().is_empty());
            if have == md5 && (!blank || vec_null) && !forced.contains(&k) {
                skipped += 1;
                continue;
            }
            if blank {
                todo.push((k, md5, usize::MAX));
                continue;
            }
            let s = String::from_utf8_lossy(source.as_deref().unwrap_or_default()).into_owned();
            let mut end = s.len().min(max_bytes);
            while !s.is_char_boundary(end) {
                end -= 1;
            }
            texts.push(s[..end].to_owned());
            todo.push((k, md5, texts.len() - 1));
        }
        metrics::rows(model, "skipped", skipped);
        if todo.is_empty() {
            return Ok(0);
        }
        let vectors = if texts.is_empty() {
            Vec::new()
        } else {
            let started = Instant::now();
            let v = embed_local(texts, target.max_tokens).await?;
            metrics::seconds(model, started.elapsed().as_secs_f64());
            v
        };
        let mut stmts = Vec::with_capacity(todo.len());
        let mut written_vecs: Vec<Option<String>> = Vec::with_capacity(todo.len());
        for (k, md5, i) in &todo {
            let guard = match md5 {
                Some(m) => format!("MD5({src}) = '{m}'"),
                None => format!("{src} IS NULL"),
            };
            let set_hash = match md5 {
                Some(m) => format!("UNHEX('{m}')"),
                None => "NULL".to_owned(),
            };
            let bytes = vectors
                .get(*i)
                .map(|v| sprig_ai::functions::vector_bytes(v));
            written_vecs.push(
                bytes
                    .as_ref()
                    .map(|b| base64::engine::general_purpose::STANDARD.encode(b)),
            );
            let value = bytes.as_deref().map_or_else(|| "NULL".to_owned(), hex_lit);
            stmts.push(format!(
                "UPDATE {} SET {vec} = {value}, {hash} = {set_hash} WHERE {} AND {guard}",
                table.qualified(),
                table.equal(k)
            ));
        }
        self.exec(key, user, "START TRANSACTION").await?;
        let mut written = 0u64;
        let mut cleared = 0u64;
        let mut ours: Vec<(Vec<String>, String)> = Vec::new();
        for ((s, (k, _, i)), w) in stmts.iter().zip(&todo).zip(&written_vecs) {
            // Only the vector and its hash, with no trigger, validation or
            // `ON UPDATE CURRENT_TIMESTAMP` (super::write).
            let cols = vec![target.vec.clone(), target.hash.clone()];
            match super::write::scope(cols, self.exec(key, user, s)).await {
                Ok(n) => {
                    if n > 0 {
                        if *i == usize::MAX {
                            cleared += 1;
                        } else {
                            written += 1;
                        }
                        // A hand-written vector replaced (the hash is the
                        // same): its change event reaches the runner, which
                        // must know it for its own. A fill that changes the
                        // hash has no event (the change feed leaves it out).
                        if let Some(w) = w
                            && forced.contains(k)
                        {
                            ours.push((k.clone(), w.clone()));
                        }
                    }
                }
                Err(e) => {
                    let _ = self.exec(key, user, "ROLLBACK").await;
                    return Err(e);
                }
            }
        }
        self.exec(key, user, "COMMIT").await?;
        // Only the column's own vector is followed for users' writes.
        if !target.shadow
            && let Some(l) = self.live.get_mut(&key)
        {
            if l.wrote.len() + ours.len() > WROTE_MAX {
                l.wrote.clear();
            }
            l.wrote.extend(ours);
        }
        let superseded = todo.len() as u64 - written - cleared;
        metrics::rows(model, "embedded", written);
        metrics::rows(model, "cleared", cleared);
        metrics::rows(model, "superseded", superseded);
        Ok(written + cleared)
    }
}

/// The engine's definition of table `object` in tenant `t`'s latest
/// catalog.
async fn latest_def_in(svc: &TenantServices, t: TenantId, object: u64) -> Option<Arc<TableDef>> {
    let cat = svc
        .cache
        .get(t, sprig_catalog::Freshness::Latest)
        .await
        .ok()?;
    table_by_object(&cat, object)
}

/// The cutover `ALTER TABLE` of generation `p` of `column` on `table`
/// (qualified), from the table's definition `def`: the vector keeps its
/// place (after the column before it, past the hidden ones the statement
/// drops), and the vector indexes `def` has on the column are declared
/// again.
fn cutover_statement(def: &TableDef, table: &str, column: &str, p: &EngineGeneration) -> String {
    let dropped = [
        column.to_owned(),
        embedcol::hash_column(column, None),
        embedcol::src_column(column, None),
    ];
    let at = def
        .columns
        .iter()
        .position(|x| x.name.eq_ignore_ascii_case(column));
    let after = at.and_then(|i| {
        def.columns[..i]
            .iter()
            .rev()
            .map(|x| x.name.clone())
            .find(|n| !dropped.iter().any(|d| d.eq_ignore_ascii_case(n)))
    });
    // A vector index on the column goes with the dropped column: the same
    // statement declares it again on the new one.
    let keys = generation::vector_key_adds(def, column);
    generation::cutover_sql(table, column, p, after.as_deref(), &keys)
}

/// What a switch of a `VARBINARY(4n)` column to `VECTOR(n)` did.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Upgrade {
    /// The column is `VECTOR(n)` now.
    Switched,
    /// The table has more than [`UPGRADE_MAX_ROWS`] rows: it waits for
    /// its user's `MODIFY` or its next generation's cutover.
    TooLarge,
    /// Too many of its values aren't vectors; none was changed.
    Refused(String),
}

/// Whether `bad` values that aren't vectors, of `checked` stored values,
/// are too many to set to `NULL` by the switch itself: more than
/// [`CLEAR_MAX_TENTHS`] tenths of them (so always when every one is bad).
fn clear_refused(checked: u64, bad: u64) -> bool {
    bad > 0 && bad.saturating_mul(10) > checked.saturating_mul(CLEAR_MAX_TENTHS)
}

/// `rows` (a key and its bytes) in groups whose literals stay near
/// [`CLEAR_STATEMENT_BYTES`], 64 rows at most.
fn clear_chunks(rows: &[(Vec<String>, Vec<u8>)]) -> Vec<&[(Vec<String>, Vec<u8>)]> {
    let mut out = Vec::new();
    let (mut from, mut bytes) = (0, 0usize);
    for (i, (k, v)) in rows.iter().enumerate() {
        let size = v.len() * 2 + k.iter().map(String::len).sum::<usize>();
        if i > from && (i - from >= 64 || bytes + size > CLEAR_STATEMENT_BYTES) {
            out.push(&rows[from..i]);
            from = i;
            bytes = 0;
        }
        bytes += size;
    }
    if from < rows.len() {
        out.push(&rows[from..]);
    }
    out
}

/// Whether embedded column `column` (of `dims` dimensions) of `def` is
/// still stored as `VARBINARY(4n)` (declared before the `VECTOR` type
/// existed): the runner switches it to `VECTOR(n)`.
fn needs_upgrade(def: &TableDef, column: &str, dims: u32) -> bool {
    let Some(col) = def
        .columns
        .iter()
        .find(|x| x.name.eq_ignore_ascii_case(column))
    else {
        return false;
    };
    let four_n = dims.saturating_mul(4);
    col.vector.is_none()
        && four_n > 0
        && matches!(col.ty, crate::engine::table::ColType::VarBinary { bytes } if bytes == four_n)
}

/// Whether change `e` is a write to the vector itself (the vector changed,
/// its hash didn't): the runner's own writes change both.
fn user_wrote_vector(e: &table_changes::Event, vec_col: &str, hash_col: &str) -> bool {
    let (Some(b), Some(a)) = (e.before.as_ref(), e.after.as_ref()) else {
        return false;
    };
    let get = |r: &serde_json::Value, n: &str| r.get(n).cloned().unwrap_or(serde_json::Value::Null);
    get(b, vec_col) != get(a, vec_col) && get(b, hash_col) == get(a, hash_col)
}

/// The vector in change `e`'s after-image, as the event shows it.
fn after_vector(e: &table_changes::Event, vec_col: &str) -> Option<String> {
    e.after.as_ref()?.get(vec_col)?.as_str().map(str::to_owned)
}

/// The bundled model's passages, cut to `max_tokens` when set.
async fn embed_local(texts: Vec<String>, max_tokens: Option<u32>) -> Result<Vec<Vec<f32>>> {
    let dir = crate::docs::service()
        .ok_or_else(|| {
            let mut e =
                embedding::failed("this gateway has no tenant logins, so no embedding model");
            e.retryable = true;
            e
        })?
        .model_dir();
    tokio::task::spawn_blocking(move || {
        let model = sprig_embed::local::shared(&dir)?;
        let refs: Vec<&str> = texts.iter().map(String::as_str).collect();
        let out = match max_tokens {
            Some(n) => model.embed_passages_truncated(&refs, usize::try_from(n).unwrap_or(512)),
            None => model.embed_passages(&refs),
        };
        out.map(|v| v.into_iter().map(|x| x.to_vec()).collect())
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| embedding::failed(format!("the embedding task stopped: {e}")))?
    .map_err(|why| embedding::failed(format!("the embedding model: {why}")))
}

/// A statement's error as a gateway error: lock waits, deadlocks and lost
/// connections are tried again; the rest fail the column.
fn sql_error(e: &sprig_doc::engine::SqlError) -> SprigError {
    let code = e.errno.unwrap_or(0);
    // The statement's own number, so a row's failure tells itself from the
    // column's ([`row_error`]).
    let mut out = SprigError::standard(
        code,
        *b"HY000",
        format!("embedded column: {} ({code})", e.message),
    );
    // 1146: the table is going (a DROP); its record goes after a while.
    out.retryable = matches!(code, 0 | 1146 | 1205 | 1213 | 2013 | 39070 | 39071);
    out
}

/// Errors one row's values cause (a constraint, a value that doesn't
/// fit): that row is passed over. Anything else (the model, the
/// declarer's rights, a column the source lost) is the column's.
const ROW_ERRNOS: &[u16] = &[
    1048, 1062, 1264, 1265, 1292, 1366, 1406, 1451, 1452, 3819, 4025,
];

/// Whether `e` is one row's failure ([`ROW_ERRNOS`]).
fn is_row_error(e: &SprigError) -> bool {
    !e.retryable && ROW_ERRNOS.contains(&e.protocol().mysql_errno)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(key: &[(&str, KeyKind)]) -> Table {
        Table {
            db: "d".into(),
            name: "t".into(),
            key: key.iter().map(|(n, k)| ((*n).to_owned(), *k)).collect(),
            columns: vec!["a".into(), "b".into()],
            def: None,
        }
    }

    #[test]
    fn keys_become_literals_and_conditions() {
        let tb = t(&[("a", KeyKind::Text), ("b", KeyKind::Binary)]);
        let k = tb
            .literals(&[Some(br"it's \ x".to_vec()), Some(vec![0, 255])])
            .unwrap();
        // No quote or backslash in what is written, whatever sql_mode says.
        assert_eq!(
            k,
            vec![
                "_utf8mb4 X'69742773205C2078'".to_owned(),
                "X'00FF'".to_owned()
            ]
        );
        assert_eq!(
            tb.equal(&k),
            "(`a` = _utf8mb4 X'69742773205C2078' AND `b` = X'00FF')"
        );
        assert_eq!(
            tb.after(&["1".into(), "2".into()]),
            "(`a` >= 1 AND ((`a` > 1) OR (`a` = 1 AND `b` > 2)))"
        );
        let j = serde_json::json!({"A": "q", "b": "AP8="});
        assert_eq!(
            tb.literals_of_json(&j).unwrap(),
            vec!["_utf8mb4 X'71'".to_owned(), "X'00FF'".to_owned()]
        );
        assert!(
            tb.literals_of_json(&serde_json::json!({"_key": "x"}))
                .is_none()
        );
        assert!(tb.literals(&[None, Some(vec![1])]).is_none());
        // Numbers stay numbers; text that isn't one is refused.
        let n = t(&[("id", KeyKind::Number)]);
        assert_eq!(n.literals(&[Some(b"-12.5".to_vec())]).unwrap(), ["-12.5"]);
        assert_eq!(
            n.literals_of_json(&serde_json::json!({"id": 9_007_199_254_740_993_u64}))
                .unwrap(),
            ["9007199254740993"]
        );
        assert!(n.literals(&[Some(b"1 OR 1".to_vec())]).is_none());
    }

    #[test]
    fn a_column_stored_as_binary_is_switched_once() {
        let def = |ty: &str| {
            let sql = format!(
                "CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  `emb` {ty} DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci"
            );
            crate::engine::table::parse(sprig_common::ids::ObjectId(3), 1, DbId(1), &sql).unwrap()
        };
        assert!(needs_upgrade(&def("varbinary(1536)"), "emb", 384));
        assert!(needs_upgrade(&def("varbinary(1536)"), "EMB", 384));
        // Already the type, another size, another column: nothing.
        assert!(!needs_upgrade(&def("vector(384)"), "emb", 384));
        assert!(!needs_upgrade(&def("varbinary(1532)"), "emb", 384));
        assert!(!needs_upgrade(&def("blob"), "emb", 384));
        assert!(!needs_upgrade(&def("varbinary(1536)"), "other", 384));
        assert!(!needs_upgrade(&def("varbinary(0)"), "emb", 0));
    }

    #[test]
    fn the_switch_clears_a_few_bad_values_but_never_most() {
        // At most a tenth of the stored values: cleared and embedded again.
        assert!(!clear_refused(1000, 0));
        assert!(!clear_refused(1000, 50));
        assert!(!clear_refused(1000, 100));
        assert!(!clear_refused(0, 0));
        // More, or every one (a model of other dimensions, say): none.
        assert!(clear_refused(1000, 101));
        assert!(clear_refused(1000, 1000));
        assert!(clear_refused(3, 3));
        assert!(clear_refused(9, 1));
    }

    #[test]
    fn the_clear_matches_the_bytes_it_read() {
        let tb = t(&[("id", KeyKind::Number)]);
        let rows = vec![
            (vec!["7".to_owned()], vec![1, 2, 3]),
            (vec!["8".to_owned()], vec![0xFF]),
        ];
        assert_eq!(
            tb.matching_value(&rows, "emb"),
            "(`id` = 7 AND `emb` = X'010203') OR (`id` = 8 AND `emb` = X'FF')"
        );
        let two = t(&[("a", KeyKind::Number), ("b", KeyKind::Number)]);
        assert_eq!(
            two.matching_value(&[(vec!["1".into(), "2".into()], vec![9])], "v"),
            "(`a` = 1 AND `b` = 2 AND `v` = X'09')"
        );
        // Statements stay near their size: 64 rows, or about 256 KiB of
        // literals, at most.
        let small: Vec<(Vec<String>, Vec<u8>)> = (0..130)
            .map(|i| (vec![i.to_string()], vec![0; 16]))
            .collect();
        let c = clear_chunks(&small);
        assert_eq!(c.iter().map(|x| x.len()).collect::<Vec<_>>(), [64, 64, 2]);
        let big: Vec<(Vec<String>, Vec<u8>)> = (0..10)
            .map(|i| (vec![i.to_string()], vec![0; 60_000]))
            .collect();
        let c = clear_chunks(&big);
        assert_eq!(c.iter().map(|x| x.len()).sum::<usize>(), 10);
        assert!(
            c.iter().all(|x| x.len() <= 2),
            "{:?}",
            c.iter().map(|x| x.len()).collect::<Vec<_>>()
        );
        assert!(clear_chunks(&[]).is_empty());
    }

    /// The engine's definition after `create` and each of `alters`.
    fn engine_def(create: &str, alters: &[&str]) -> Arc<TableDef> {
        use crate::engine::define::{self, Created, Ctx};
        let cx = Ctx {
            mysql: false,
            db_cs: ("utf8mb4".into(), "utf8mb4_uca1400_ai_ci".into()),
        };
        let Created::Def(mut d) = define::create(create, &cx).unwrap() else {
            panic!("not a definition");
        };
        for a in alters {
            *d = define::alter(&d, a, &cx).unwrap_or_else(|e| panic!("{a}: {e}"));
        }
        crate::engine::table::parse(
            sprig_common::ids::ObjectId(3),
            1,
            DbId(1),
            &define::render(&d),
        )
        .unwrap()
    }

    #[test]
    fn a_cutover_keeps_the_index_the_user_left() {
        use sprig_ai::embedding::ModelRef;
        let p = EngineGeneration {
            generation: 2,
            source: "body".into(),
            new_source: false,
            model: ModelRef::local(),
            alias: embedding::LOCAL_ALIAS.into(),
            max_input_tokens: None,
            created_by: 3,
            since_ms: 1,
            state: State::Backfilling,
            backfilled: true,
            backfill_after: None,
            rows_embedded: 0,
            rows_failed: 0,
            last_error: None,
            cutover: false,
        };
        let create = "CREATE TABLE t (id INT PRIMARY KEY, body TEXT, \
             emb VECTOR(384) NULL DEFAULT NULL, \
             `_sprig_emb_emb_src` MEDIUMTEXT GENERATED ALWAYS AS (body) VIRTUAL INVISIBLE, \
             `_sprig_emb_emb_hash` BINARY(16) NULL DEFAULT NULL INVISIBLE)";
        let shadow = format!(
            "ALTER TABLE t {}",
            super::generation::shadow_adds("emb", &p).join(", ")
        );
        let index = "ALTER TABLE t ADD VECTOR INDEX v (emb) DISTANCE=cosine";
        let vectors = |d: &TableDef| -> Vec<String> {
            d.vectors
                .iter()
                .map(|k| format!("{}:{}", k.name, d.columns[k.col].name))
                .collect()
        };
        // The round began without an index; the user created one while
        // the generation was checked. The latest definition keeps it.
        let began = engine_def(create, &[&shadow]);
        let latest = engine_def(create, &[&shadow, index]);
        let cut = cutover_statement(&latest, "t", "emb", &p);
        let after = engine_def(create, &[&shadow, index, &cut]);
        assert_eq!(vectors(&after), ["v:emb"], "{cut}");
        assert!(after.column("_sprig_emb_emb_g2").is_none());
        // (The definition the round began with would have lost it.)
        let stale = cutover_statement(&began, "t", "emb", &p);
        assert!(vectors(&engine_def(create, &[&shadow, index, &stale])).is_empty());
        // The mirror: the round saw the index, the user dropped it. It
        // stays dropped.
        let dropped = engine_def(create, &[index, &shadow, "ALTER TABLE t DROP INDEX v"]);
        let cut = cutover_statement(&dropped, "t", "emb", &p);
        assert!(!cut.contains("VECTOR INDEX"), "{cut}");
        let after = engine_def(
            create,
            &[index, &shadow, "ALTER TABLE t DROP INDEX v", &cut],
        );
        assert!(vectors(&after).is_empty());
        let stale = cutover_statement(&engine_def(create, &[index, &shadow]), "t", "emb", &p);
        assert_eq!(
            vectors(&engine_def(
                create,
                &[index, &shadow, "ALTER TABLE t DROP INDEX v", &stale]
            )),
            ["v:emb"]
        );
        // The vector keeps its place.
        let at = after.column("emb").unwrap();
        assert_eq!(after.columns[at - 1].name, "body");
    }

    #[test]
    fn statement_errors_say_whether_they_are_tried_again() {
        let e = |n| sprig_doc::engine::SqlError {
            errno: Some(n),
            message: "m".into(),
            mongo: None,
        };
        assert!(sql_error(&e(1205)).retryable);
        assert!(!sql_error(&e(1054)).retryable);
        assert_eq!(sql_error(&e(1054)).protocol().mysql_errno, 1054);
        // A constraint is one row's; a privilege or a lost column the column's.
        assert!(is_row_error(&sql_error(&e(4025))));
        assert!(is_row_error(&sql_error(&e(3819))));
        assert!(!is_row_error(&sql_error(&e(1142))));
        assert!(!is_row_error(&sql_error(&e(1054))));
        assert!(!is_row_error(&embedding::failed(
            "the embedding model: gone"
        )));
    }
}
