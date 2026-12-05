//! Engine tables' changes as change events, read from the node's change
//! log ([`sprig_streams::changes`]): what a `CHANGES OF t` sink reads
//! (through `SinkSql`'s `Changes` operation, [`serve`]).
//!
//! ```text
//! change log page ──► records of the watched tables' rows (key kind P,
//!                     the table's current row generation)
//!                 ──► before-image: the key's version just below the change
//!                 ──► op: c (no before), u (both), d (a delete)
//!                 ──► event {op, before, after, source, ts_ms}, key = the
//!                     primary key's JSON, token = resume token v2
//! ```
//!
//! The event is the change-topic envelope the change feed has always
//! written: `{"op": "c"|"u"|"d", "before": {...}|null, "after": {...}|null,
//! "source": {"tenant", "db", "object", "model": "table", "unit", "index",
//! "seq", "cts"}, "ts_ms"}`. Values are JSON numbers for integers, floats
//! and decimals a double holds exactly (other decimals as text), base64
//! for binary strings, the document for `JSON`, and their text for the
//! rest (temporal values as the server shows them, `TIMESTAMP` in UTC).
//!
//! A consumer's reader stays open on this gateway between its requests
//! (keyed by the consumer), so the MVCC versions its before-images need
//! stay held while it keeps reading; a reader idle for five minutes is
//! closed (a later request opens a new one at its token, and changes older
//! than the version GC's horizon then show no before-image).
//!
//! Rows a table rewrite copies into a new row generation (a definition
//! change that can't read old rows through) are not changes: only records
//! of the generation the table had when they were written become events.
//! A change committed before a rewrite and read after it (a trigger, sink
//! or feed behind the change) is read with its generation's last layout
//! (the layout record's versions, walked back) and shown in today's
//! columns with the values the row had then: a retyped column with its
//! type then, an added column with its missing value, a dropped one left
//! out ([`Then`]). Such a change was lost before (SE1780).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use serde_json::{Map, Value as J, json};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::kind;
use sprig_streams::changes::feed::{self as feed, FeedPage, FeedPos, FeedStart, TenantFeed};
use sprig_streams::changes::merge::MergeConfig;
use sprig_streams::changes::{Change, ChangeLog, Token};

use crate::engine::row::Datum;
use crate::engine::table::{Column, TableDef};

/// A page read from the change log at most.
pub(crate) const PAGE_BYTES: usize = 1 << 20;

/// A reader unused this long is closed.
const IDLE: Duration = Duration::from_secs(300);

/// Open readers per gateway at most (the oldest is closed beyond).
const MAX_READERS: usize = 4096;

/// One watched table.
#[derive(Debug, Clone)]
pub(crate) struct Watched {
    /// Its definition.
    pub def: Arc<TableDef>,
    /// Its database's name.
    pub db: String,
}

/// One change event.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Event {
    /// The resume token after it.
    pub token: String,
    /// The table.
    pub object: u64,
    /// `c`, `u` or `d`.
    pub op: &'static str,
    /// The primary key as a JSON object.
    pub key: J,
    /// The row before.
    pub before: Option<J>,
    /// The row after.
    pub after: Option<J>,
    /// The commit time, ms since the epoch.
    pub ts_ms: i64,
    /// The whole envelope.
    pub envelope: J,
    /// Its place in the tenant's feed (SE1686).
    pub place: FeedPos,
    /// Its offset, for a read at an offset ([`read_at_offset`]).
    pub offset: Option<i64>,
}

/// What one read gives.
#[derive(Debug, Default)]
pub(crate) struct Batch {
    /// Events in commit order.
    pub events: Vec<Event>,
    /// The token after everything read (past changes of other objects
    /// too).
    pub next: String,
    /// The place after everything read.
    pub place: FeedPos,
    /// The offset after everything read, for a read at an offset.
    pub next_offset: Option<i64>,
    /// It read to the end of what the log holds.
    pub at_end: bool,
}

/// Where a read starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadFrom {
    /// A place (or time) in the feed, holding versions from a timestamp.
    Feed(FeedStart, u64),
    /// An offset (Kafka change topics, triggers; SE1688).
    Offset(i64),
    /// The first change committed in this millisecond or later, numbered
    /// (`ListOffsets` by time).
    Ms(u64),
}

/// An open feed of one consumer.
struct Open {
    feed: TenantFeed,
    tenant: u64,
    used: Instant,
}

fn readers() -> &'static Mutex<HashMap<String, Open>> {
    static R: OnceLock<Mutex<HashMap<String, Open>>> = OnceLock::new();
    R.get_or_init(Mutex::default)
}

/// The commit time in ms of commit timestamp `cts` (ms << 16 | counter).
fn ms_of(cts: u64) -> i64 {
    i64::try_from(cts >> 16).unwrap_or(i64::MAX)
}

/// The first commit timestamp of millisecond `ms`.
fn cts_of_ms(ms: i64) -> u64 {
    u64::try_from(ms.max(0)).unwrap_or(0) << 16
}

/// Where a read starts: after `token` (a resume token v2 of `tenant`,
/// one-unit or merged), or, without one, at the first change at or after
/// `from_ms` (0: the oldest change the log holds); and the commit
/// timestamp versions are held from.
///
/// # Errors
/// A token that isn't one of `tenant`'s (39223).
fn start(tenant: u64, token: Option<&str>, from_ms: i64) -> Result<(FeedStart, u64)> {
    match token.filter(|t| !t.is_empty()) {
        Some(t) => {
            let tk = Token::from_hex(t).ok_or_else(|| {
                SprigError::new(
                    SprigCode::SinkSourceLost,
                    "the sink's change position isn't a change-log token",
                )
            })?;
            if tk.tenant != tenant {
                return Err(SprigError::new(
                    SprigCode::SinkSourceLost,
                    "the sink's change position is another tenant's",
                ));
            }
            Ok((FeedStart::After(FeedPos::of_token(&tk)), tk.cts.max(1)))
        }
        None if from_ms > 0 => {
            let cts = cts_of_ms(from_ms);
            Ok((FeedStart::At(cts), cts))
        }
        None => Ok((FeedStart::Oldest, 1)),
    }
}

/// Takes `consumer`'s open feed when it is at `start`, else opens one.
fn take_feed(log: &ChangeLog, tenant: u64, consumer: &str, from: ReadFrom) -> Result<TenantFeed> {
    let mut m = readers().lock().unwrap_or_else(PoisonError::into_inner);
    let now = Instant::now();
    m.retain(|_, o| now.duration_since(o.used) < IDLE);
    if let Some(o) = m.remove(consumer)
        && o.tenant == tenant
        && match from {
            ReadFrom::Feed(start, _) => {
                o.feed.next_offset().is_none() && FeedStart::After(o.feed.pos()) == start
            }
            ReadFrom::Offset(off) => o.feed.next_offset() == Some(off),
            ReadFrom::Ms(_) => false,
        }
    {
        return Ok(o.feed);
    }
    drop(m);
    let cfg = MergeConfig::default();
    match from {
        ReadFrom::Feed(start, hold) => TenantFeed::open(log, tenant, start, Some(hold), cfg),
        ReadFrom::Offset(off) => TenantFeed::open_at_offset(log, tenant, off, Some(1), cfg),
        ReadFrom::Ms(ms) => TenantFeed::open_at_ms(log, tenant, ms, cfg),
    }
    .map_err(|e| {
        if sprig_streams::changes::is_history_lost(&e) {
            SprigError::new(SprigCode::SinkSourceLost, e.message)
        } else {
            e
        }
    })
}

/// Puts `consumer`'s feed back for its next request.
fn put_feed(tenant: u64, consumer: &str, feed: TenantFeed) {
    if consumer.is_empty() {
        return;
    }
    let mut m = readers().lock().unwrap_or_else(PoisonError::into_inner);
    if m.len() >= MAX_READERS
        && let Some(oldest) = m.iter().min_by_key(|(_, o)| o.used).map(|(k, _)| k.clone())
    {
        m.remove(&oldest);
    }
    m.insert(
        consumer.to_owned(),
        Open {
            feed,
            tenant,
            used: Instant::now(),
        },
    );
}

/// Moves `from`'s open reader to `to` (a Kafka fetch's reader is found by
/// the offset the next fetch asks for).
pub(crate) fn rekey(from: &str, to: &str) {
    let mut m = readers().lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(o) = m.remove(from) {
        m.insert(to.to_owned(), o);
    }
}

/// Whether `consumer` has an open reader at `token` (its privileges were
/// checked when it opened).
pub(crate) fn is_open(consumer: &str, tenant: u64, token: Option<&str>) -> bool {
    let Some(pos) = token
        .and_then(Token::from_hex)
        .map(|t| FeedPos::of_token(&t))
    else {
        return false;
    };
    readers()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(consumer)
        .is_some_and(|o| o.tenant == tenant && o.feed.pos() == pos)
}

/// The own unit's log place of `p` (or a merged place's entry and seq),
/// for reports that show one.
pub(crate) fn unit_pos(p: &FeedPos) -> sprig_streams::changes::Pos {
    match *p {
        FeedPos::Unit { pos, .. } => pos,
        FeedPos::Merged(k) => sprig_streams::changes::Pos {
            index: k.txn,
            seq: k.seq,
        },
    }
}

/// A change of one of the watched tables, with its before-image.
pub(crate) struct Raw {
    /// The change (its key under shard 0 when a shard unit holds it).
    pub change: Change,
    /// The unit whose log holds it.
    pub unit: u64,
    /// Its place in the tenant's feed.
    pub place: FeedPos,
    /// Its offset, for a read at an offset.
    pub offset: Option<i64>,
    /// Its table.
    pub object: u32,
    /// The row just before it.
    pub before: Option<Vec<u8>>,
}

/// Reads the next changes of `tables` (by object number) of `tenant`
/// after `token` (or from `from_ms`, see [`start`]): one page of the log
/// of at most `max_bytes`, waiting up to `wait` for one when the log has
/// nothing new. Changes committed before `from_ms` are left out, and the
/// token after a read from `from_ms` is past every page of the log's
/// margin before it (a read resumed from the token never gives them).
/// `consumer` keys the reader kept open between requests (empty: none
/// kept).
///
/// # Errors
/// 39223 when the token is bad or the log no longer holds its place;
/// store and decoding failures.
#[allow(clippy::too_many_arguments)] // one read's inputs
pub(crate) async fn read(
    eng: &crate::engine::Engine,
    log: &ChangeLog,
    tenant: u64,
    tables: &HashMap<u32, Watched>,
    token: Option<&str>,
    from_ms: i64,
    max_bytes: usize,
    wait: Duration,
    consumer: &str,
) -> Result<Batch> {
    let (at, hold) = start(tenant, token, from_ms)?;
    let from_cts = cts_of_ms(from_ms);
    read_from(
        eng,
        log,
        tenant,
        tables,
        ReadFrom::Feed(at, hold),
        from_cts,
        max_bytes,
        wait,
        consumer,
    )
    .await
}

/// [`read`] from `from`, leaving out changes committed before `from_cts`.
/// A read at an offset gives each event's offset and the offset after the
/// batch.
///
/// # Errors
/// As [`read`].
#[allow(clippy::too_many_arguments)] // one read's inputs
pub(crate) async fn read_from(
    eng: &crate::engine::Engine,
    log: &ChangeLog,
    tenant: u64,
    tables: &HashMap<u32, Watched>,
    from: ReadFrom,
    from_cts: u64,
    max_bytes: usize,
    wait: Duration,
    consumer: &str,
) -> Result<Batch> {
    let mut reader = take_feed(log, tenant, consumer, from)?;
    let until = tokio::time::Instant::now() + wait;
    let objects: HashSet<u32> = tables.keys().copied().collect();
    let max_bytes = max_bytes.clamp(1024, PAGE_BYTES);
    loop {
        let mut watches = reader.watches();
        let lg = log.clone();
        let objs = objects.clone();
        let res = tokio::task::spawn_blocking(move || {
            let p = page(&lg, &mut reader, tenant, &objs, max_bytes);
            (reader, p)
        })
        .await
        .map_err(|e| SprigError::internal(format!("change log read: {e}")))?;
        reader = res.0;
        let (page, raws) = match res.1 {
            Ok(x) => x,
            Err(e) => {
                return Err(if sprig_streams::changes::is_history_lost(&e) {
                    SprigError::new(SprigCode::SinkSourceLost, e.message)
                } else {
                    e
                });
            }
        };
        let mut events = Vec::new();
        for r in raws {
            if r.change.cts < from_cts {
                continue;
            }
            let Some(w) = tables.get(&r.object) else {
                continue;
            };
            if let Some(ev) = event_in(eng, Some(log), tenant, w, &r).await? {
                events.push(ev);
            }
        }
        let next = page.pos.token(tenant, true).to_hex();
        // A start time places the read a segment or two before it
        // ([`ChangeLog::place_at`]); the token handed back carries no start
        // time, so a read resumed from it would give the rest of that
        // margin as changes. Pages still wholly before the start time are
        // read on until the first change at or after it, or the end.
        let before_start = from_cts > 0 && events.is_empty() && page.cts < from_cts;
        let done = !events.is_empty()
            || (!page.at_end && !before_start)
            || (page.at_end && tokio::time::Instant::now() >= until);
        if done {
            put_feed(tenant, consumer, reader);
            return Ok(Batch {
                events,
                next,
                place: page.pos,
                next_offset: page.next_offset,
                at_end: page.at_end,
            });
        }
        if !page.at_end {
            continue;
        }
        // Nothing new: wait for the next apply, or the deadline.
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        feed::wait_any(&mut watches, left).await;
        if tokio::time::Instant::now() >= until {
            put_feed(tenant, consumer, reader);
            return Ok(Batch {
                events,
                next,
                place: page.pos,
                next_offset: page.next_offset,
                at_end: true,
            });
        }
    }
}

/// One page of the log and the watched tables' row changes in it, with
/// their before-images (read while the reader holds their versions).
fn page(
    log: &ChangeLog,
    reader: &mut TenantFeed,
    tenant: u64,
    objects: &HashSet<u32>,
    max_bytes: usize,
) -> Result<(FeedPage, Vec<Raw>)> {
    let mut p = reader.read(max_bytes)?;
    let mut out = Vec::new();
    // Each table's row generation as of the change being looked at: read
    // as of the page's first change of the table (the reader holds those
    // versions), then followed through the layout records in the log. A
    // row written under another generation is a table rewrite's copy (or
    // its cleanup), not a change.
    let mut gens: HashMap<u32, u16> = HashMap::new();
    for fc in std::mem::take(&mut p.changes) {
        let c = &fc.change;
        let Some((pre, user)) = c.prefix() else {
            continue;
        };
        if pre.tenant != tenant || pre.shard != 0 || !objects.contains(&pre.object) {
            continue;
        }
        if pre.kind == kind::META {
            if user == b"layout"
                && let Some(l) = c
                    .value
                    .as_deref()
                    .and_then(crate::engine::layout::LayoutRecord::decode)
            {
                gens.insert(pre.object, l.row_gen);
            }
            continue;
        }
        if pre.kind != kind::PRIMARY {
            continue;
        }
        let g = if let Some(g) = gens.get(&pre.object) {
            *g
        } else {
            let g = gen_at(log, tenant, pre.object, c.cts.saturating_sub(1))?;
            gens.insert(pre.object, g);
            g
        };
        if pre.index != g {
            continue;
        }
        let before = feed::before_image(log, &fc)?;
        out.push(Raw {
            object: pre.object,
            unit: fc.key.unit,
            place: fc.place,
            offset: fc.offset,
            change: fc.change,
            before,
        });
    }
    Ok((p, out))
}

/// The row generation of table `object` as of commit timestamp `at`: its
/// layout record's (generation 0 without one).
pub(crate) fn gen_at(log: &ChangeLog, tenant: u64, object: u32, at: u64) -> Result<u16> {
    let key = crate::engine::keys::layout_key(tenant, object);
    let store = log.engine().store();
    let v = sprig_engine::txn::mvcc::read_at(store.as_ref(), &key, sprig_engine::Ts(at))?;
    Ok(v.and_then(|v| v.value)
        .and_then(|b| crate::engine::layout::LayoutRecord::decode(&b))
        .map_or(0, |l| l.row_gen))
}

/// The event of `r`, `None` when its row doesn't decode (logged): with the
/// table's current definition, or a row generation the table has since
/// rewritten with that generation's last layout ([`Then`]).
pub(crate) async fn event(
    eng: &crate::engine::Engine,
    tenant: u64,
    w: &Watched,
    r: &Raw,
) -> Result<Option<Event>> {
    let log = crate::changelog::changes();
    event_in(eng, log.as_ref(), tenant, w, r).await
}

/// [`event`] reading older layouts through `log`'s engine.
async fn event_in(
    eng: &crate::engine::Engine,
    log: Option<&ChangeLog>,
    tenant: u64,
    w: &Watched,
    r: &Raw,
) -> Result<Option<Event>> {
    let today = &w.def;
    let sp = eng.space(tenant, today).await?;
    let key = &r.change.key;
    // A row of a generation the table has since rewritten (a definition
    // change that copied every row) carries a column list today's layout
    // no longer has: read with the last layout of its own generation.
    let generation = r
        .change
        .prefix()
        .map_or(sp.layout.row_gen, |(p, _)| p.index);
    let then = if generation == sp.layout.row_gen {
        None
    } else {
        Then::of(log, tenant, today, &sp, generation)?
    };
    let def = then.as_ref().map_or(today, |t| &t.def);
    let row = |raw: &[u8]| -> Result<Vec<Datum>> {
        let raw = Bytes::copy_from_slice(raw);
        match &then {
            Some(t) => t.row(today, key, &raw),
            None => crate::engine::row::decode(today, &sp, key, &raw),
        }
    };
    // A row that doesn't decode (its generation's layout is gone) is left
    // out, not a failed read.
    let (before, after) = match (
        r.before.as_deref().map(row).transpose(),
        r.change.value.as_deref().map(row).transpose(),
    ) {
        (Ok(b), Ok(a)) => (b, a),
        (Err(e), _) | (_, Err(e)) => {
            tracing::warn!(table = %def.name, index = r.change.index, seq = r.change.seq, error = %e, "change of a row that no longer decodes left out");
            return Ok(None);
        }
    };
    let op = match (&before, &after) {
        (None, Some(_)) => "c",
        (Some(_), Some(_)) => "u",
        // A delete whose before-image the version GC already dropped (the
        // consumer was away longer than the engine keeps old versions):
        // still a delete, keyed from the row's key.
        (_, None) => "d",
    };
    // An embedded column's fill (only its vector and hidden columns
    // changed) isn't a change of the row's data: left out for every reader.
    if let (Some(b), Some(a)) = (&before, &after)
        && embedding_fill(def, b, a)
    {
        return Ok(None);
    }
    let key_of = match after.as_ref().or(before.as_ref()) {
        Some(v) => key_json(def, v),
        None => key_of_bytes(def, sp.first_format, key),
    };
    let before = before.map(|v| row_json(def, &v));
    let after = after.map(|v| row_json(def, &v));
    let ts_ms = ms_of(r.change.cts);
    let token = r.place.token(tenant, false).to_hex();
    let envelope = json!({
        "op": op,
        "before": before.clone().unwrap_or(J::Null),
        "after": after.clone().unwrap_or(J::Null),
        "source": {
            "tenant": tenant,
            "db": w.db,
            "object": def.name,
            "model": "table",
            "unit": r.unit,
            "index": r.change.index,
            "seq": r.change.seq,
            "cts": r.change.cts,
        },
        "ts_ms": ts_ms,
    });
    Ok(Some(Event {
        token,
        object: def.object.0,
        op,
        key: key_of,
        before,
        after,
        ts_ms,
        envelope,
        place: r.place,
        offset: r.offset,
    }))
}

/// The most versions of a layout record walked back to find a generation's
/// last one (each definition change writes two or three).
const LAYOUT_WALK: usize = 64;

/// How changes of an older row generation read: rows a later definition
/// change copied into a new generation, committed before the copy and read
/// after it (a trigger, sink or feed behind the change). Each shows today's
/// columns with the values the row had: a column kept with its type then
/// (a `BIGINT` that is a `DOUBLE` today still reads as the integer it was),
/// one added since with its missing value; one dropped since is left out.
#[derive(Debug)]
struct Then {
    /// The generation's last layout: its last column list and the older
    /// lists its rows carry.
    layout: crate::engine::layout::Layout,
    /// Per column of today's definition: its place in that last list
    /// (`None`: added since).
    from: Vec<Option<usize>>,
    /// Per column of today's definition: its missing value.
    missing: Vec<Datum>,
    /// Per column of today's definition: an `ENUM` or `SET` whose members
    /// changed since, so the value is shown by number.
    renumbered: Vec<bool>,
    /// Today's definition with each kept column's type, nullability and
    /// collation then.
    def: Arc<TableDef>,
}

/// The [`Then`]s worked out, by (tenant, object, generation, today's
/// definition version): a reader behind a rewrite meets many rows of it.
type ThenCache = HashMap<(u64, u32, u16, u64), Arc<Then>>;

fn thens() -> &'static Mutex<ThenCache> {
    static C: OnceLock<Mutex<ThenCache>> = OnceLock::new();
    C.get_or_init(Mutex::default)
}

impl Then {
    /// How table `today`'s rows of generation `generation` read; `None` when no
    /// layout of that generation is kept (its rows are then left out).
    ///
    /// # Errors
    /// The store's.
    fn of(
        log: Option<&ChangeLog>,
        tenant: u64,
        today: &TableDef,
        sp: &crate::engine::keys::Space,
        generation: u16,
    ) -> Result<Option<Arc<Self>>> {
        let Ok(object) = u32::try_from(today.object.0) else {
            return Ok(None);
        };
        let ck = (tenant, object, generation, today.version);
        if let Some(t) = thens()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&ck)
        {
            return Ok(Some(Arc::clone(t)));
        }
        let t = match log {
            Some(log) => layout_of_gen(log, tenant, object, generation)?
                .map(|rec| Self::from_record(&rec, today, sp))
                .transpose()?
                .map(Arc::new),
            None => None,
        };
        if let Some(t) = &t {
            let mut m = thens().lock().unwrap_or_else(PoisonError::into_inner);
            if m.len() >= 256 {
                m.clear();
            }
            m.insert(ck, Arc::clone(t));
        }
        Ok(t)
    }

    fn from_record(
        rec: &crate::engine::layout::LayoutRecord,
        today: &TableDef,
        sp: &crate::engine::keys::Space,
    ) -> Result<Self> {
        let cur = sp.layout.current.columns();
        let mut def = today.clone();
        let mut from = Vec::with_capacity(cur.len());
        let mut renumbered = Vec::with_capacity(cur.len());
        for (j, c) in cur.iter().enumerate() {
            let i = rec.current.cols.iter().position(|o| o.id == c.id);
            let mut re = false;
            if let (Some(i), Some(col)) = (i, def.columns.get_mut(j)) {
                let o = &rec.current.cols[i];
                re = o.members != crate::engine::layout::members_print(col);
                col.ty = o.ty;
                col.nullable = o.nullable;
                if let Some(coll) = o.ty.collation() {
                    col.collation = Some(coll);
                }
            }
            from.push(i);
            renumbered.push(re);
        }
        Ok(Self {
            layout: rec.layout(0)?,
            from,
            missing: cur.iter().map(|c| c.default.clone()).collect(),
            renumbered,
            def: Arc::new(def),
        })
    }

    /// A stored row of the generation as today's columns (see [`Then`]).
    ///
    /// # Errors
    /// The row doesn't decode with the generation's layout.
    fn row(&self, today: &TableDef, key: &[u8], raw: &Bytes) -> Result<Vec<Datum>> {
        let old = self.layout.decode(raw)?;
        let mut row = Vec::with_capacity(self.from.len() + 1);
        for (j, i) in self.from.iter().enumerate() {
            row.push(match i {
                Some(i) => match old.get(*i).cloned().unwrap_or(Datum::Null) {
                    Datum::Enum(n) if self.renumbered[j] => Datum::UInt(u64::from(n)),
                    Datum::Set(n) if self.renumbered[j] => Datum::UInt(n),
                    v => v,
                },
                None => self.missing.get(j).cloned().unwrap_or(Datum::Null),
            });
        }
        if today.hidden {
            row.push(crate::engine::row::hidden_of(key)?);
        }
        Ok(row)
    }
}

/// The last layout record of row generation `generation` of table `object`, from
/// the record's versions walked back from the newest: a rewrite first
/// writes the record with its pending change (still the old generation),
/// and switches the generation in a later write. `None` when no version of
/// that generation is kept.
///
/// # Errors
/// The store's.
fn layout_of_gen(
    log: &ChangeLog,
    tenant: u64,
    object: u32,
    generation: u16,
) -> Result<Option<crate::engine::layout::LayoutRecord>> {
    let key = crate::engine::keys::layout_key(tenant, object);
    let store = log.engine().store();
    let mut at = sprig_engine::Ts::MAX;
    for _ in 0..LAYOUT_WALK {
        let Some(v) = sprig_engine::txn::mvcc::read_at(store.as_ref(), &key, at)? else {
            return Ok(None);
        };
        if let Some(rec) = v
            .value
            .as_deref()
            .and_then(crate::engine::layout::LayoutRecord::decode)
            && rec.row_gen == generation
        {
            return Ok(Some(rec));
        }
        let Some(before) = v.ts.0.checked_sub(1) else {
            return Ok(None);
        };
        at = sprig_engine::Ts(before);
    }
    Ok(None)
}

/// A row as a JSON object of its columns, an embedded column's hidden
/// columns (`_sprig_emb_*`) left out.
fn row_json(def: &TableDef, row: &[Datum]) -> J {
    let mut m = Map::new();
    for (c, v) in def.columns.iter().zip(row) {
        if embedding_hidden(&c.name) {
            continue;
        }
        m.insert(c.name.clone(), value_json(c, v));
    }
    J::Object(m)
}

/// The prefix of an embedded column's hidden columns (its source, its hash
/// and each new generation's shadow columns).
const EMBEDDING_HIDDEN: &str = "_sprig_emb_";

/// Whether `name` is one of an embedded column's hidden columns.
fn embedding_hidden(name: &str) -> bool {
    name.len() >= EMBEDDING_HIDDEN.len()
        && name.as_bytes()[..EMBEDDING_HIDDEN.len()]
            .eq_ignore_ascii_case(EMBEDDING_HIDDEN.as_bytes())
}

/// Whether the update from `before` to `after` is an embedded column's
/// fill: it changed only embedded vectors (columns the table keeps a
/// `_sprig_emb_<c>_hash` for) and hidden `_sprig_emb_*` columns, a hidden
/// hash among them. Clients can't write the hidden columns, and the
/// filling write sets nothing else, so a client's write is never taken
/// for one.
fn embedding_fill(def: &TableDef, before: &[Datum], after: &[Datum]) -> bool {
    let is_vector = |name: &str| {
        let hash = format!("{EMBEDDING_HIDDEN}{name}_hash");
        def.columns
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(&hash))
    };
    let mut hash_changed = false;
    for (i, c) in def.columns.iter().enumerate() {
        if before.get(i) == after.get(i) {
            continue;
        }
        if embedding_hidden(&c.name) {
            let n = c.name.to_ascii_lowercase();
            hash_changed |= n.ends_with("_hash");
        } else if !is_vector(&c.name) {
            return false;
        }
    }
    hash_changed
}

/// The primary key of `row` as a JSON object (`_rowid` for a table keyed
/// by a hidden row number).
fn key_json(def: &TableDef, row: &[Datum]) -> J {
    let mut m = Map::new();
    for &i in &def.pk {
        let Some(v) = row.get(i) else { continue };
        match def.columns.get(i) {
            Some(c) => m.insert(c.name.clone(), value_json(c, v)),
            None => m.insert(
                "_rowid".to_owned(),
                match v {
                    Datum::UInt(n) => json!(n),
                    Datum::Int(n) => json!(n),
                    _ => J::Null,
                },
            ),
        };
    }
    J::Object(m)
}

/// The primary key from a row's key: integer and other non-string parts
/// decoded, else the key's bytes as `{"_key": base64}` (a string's key
/// part is its collation's sort key, not its text).
fn key_of_bytes(def: &TableDef, first_format: bool, key: &[u8]) -> J {
    let raw = || {
        let user = key
            .get(sprig_engine::keys::PREFIX_LEN..)
            .unwrap_or_default();
        json!({"_key": base64::engine::general_purpose::STANDARD.encode(user)})
    };
    if def.hidden {
        return match crate::engine::row::hidden_of(key) {
            Ok(Datum::UInt(n)) => json!({"_rowid": n}),
            Ok(Datum::Int(n)) => json!({"_rowid": n}),
            _ => raw(),
        };
    }
    let mut rest = key
        .get(sprig_engine::keys::PREFIX_LEN..)
        .unwrap_or_default();
    let mut m = Map::new();
    for (kc, &i) in def.pk_key(first_format).iter().zip(&def.pk) {
        let Some(c) = def.columns.get(i) else {
            return raw();
        };
        match sprig_engine::keys::typed::decode_column(rest, kc) {
            Ok((Some(v), r)) if !matches!(v, Datum::Str(_) | Datum::Bytes(_)) => {
                m.insert(c.name.clone(), value_json(c, &v));
                rest = r;
            }
            _ => return raw(),
        }
    }
    J::Object(m)
}

/// One value as JSON (see the module docs).
pub(crate) fn value_json(c: &Column, d: &Datum) -> J {
    match d {
        Datum::Null => J::Null,
        Datum::Int(v) => json!(v),
        Datum::UInt(v) | Datum::Bit(v) => json!(v),
        Datum::Float(v) => json!(f64::from(*v)),
        Datum::Double(v) => json!(v),
        Datum::Year(v) => json!(v),
        Datum::Decimal(v) => decimal(&v.to_string()),
        Datum::Bytes(b) => J::String(base64::engine::general_purpose::STANDARD.encode(b)),
        Datum::Json(b) => serde_json::from_slice(b)
            .unwrap_or_else(|_| J::String(String::from_utf8_lossy(b).into())),
        _ => crate::engine::meta::text(c, d).map_or(J::Null, |t| {
            J::String(String::from_utf8_lossy(&t).into_owned())
        }),
    }
}

/// A `DECIMAL` as a JSON number when a double holds it exactly, else its
/// text (a rounded number would tell the reader a value the row doesn't
/// have).
fn decimal(s: &str) -> J {
    let trimmed = if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.')
    } else {
        s
    };
    match s.parse::<f64>() {
        Ok(f) if f.is_finite() && (f.to_string() == trimmed || f.to_string() == s) => json!(f),
        _ => J::String(s.to_owned()),
    }
}

/// `SinkSql`'s `Changes`: the next changes of the sink's tables
/// `objects` for `caller`, one result of rows `(token, object, op, key,
/// before, after, ts_ms, value)` (JSON text in key, before, after and
/// value; value is the whole envelope) and the token after the read as
/// the reply's `next`. Opening a reader checks the caller's `SELECT` on
/// each table (`check`, run as the caller). The changes of a table under
/// row-level security are taken as the caller's `SELECT` policies show
/// them (`images`, run as the caller: [`crate::exec::rls_images`]): a
/// change whose row the caller can't see is left out, an update whose row
/// became visible is sent as an insert, one whose row became hidden as a
/// delete (as for after-commit triggers).
///
/// # Errors
/// 39223 for a table that is gone or not on the engine, a bad token or
/// lost history; the privilege check's error; the image check's; the
/// read's.
#[allow(clippy::too_many_arguments)] // the request's fields
pub(crate) async fn serve<F, Fut, G, GFut>(
    svc: &crate::tenant::TenantServices,
    tenant: u64,
    objects: &[u64],
    token: Option<&str>,
    from_ms: i64,
    max_bytes: u64,
    wait_ms: u64,
    consumer: &str,
    check: F,
    images: G,
) -> Result<(sprig_sinks::peer::SqlResult, String)>
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
    G: Fn(crate::exec::rls_images::ImagesRequest) -> GFut,
    GFut: std::future::Future<Output = Result<Vec<Vec<bool>>>>,
{
    let lost = |m: String| SprigError::new(SprigCode::SinkSourceLost, m);
    let Some(log) = crate::changelog::changes() else {
        return Err(lost(
            "engine tables' changes need the node's change log, which is not open \
             (SPRIGDB_ENGINE_CHANGELOG)"
                .into(),
        ));
    };
    let eng = crate::engine::engine()?;
    let cat = svc
        .cache
        .get(
            sprig_common::ids::TenantId(tenant),
            sprig_catalog::cache::Freshness::Latest,
        )
        .await?;
    let ecat = crate::engine::catalog::of(&cat);
    let rls = sprig_auth::authz::rls::RlsState::of(&cat);
    let mut tables = HashMap::new();
    let mut secured = HashSet::new();
    for &o in objects {
        let oid = sprig_common::ids::ObjectId(o);
        let def = ecat
            .and_then(|e| e.tables.get(&oid))
            .and_then(|p| p.as_ref().as_ref().ok())
            .cloned()
            .ok_or_else(|| {
                lost(format!(
                    "table object {o} is gone (or isn't an engine table)"
                ))
            })?;
        if rls.and_then(|s| s.security(oid)).is_some_and(|s| s.enabled) {
            secured.insert(o);
        }
        let db = cat
            .databases
            .get(def.db)
            .map(|d| d.name.clone())
            .unwrap_or_default();
        let object = u32::try_from(o).map_err(|_| lost(format!("table object {o}")))?;
        tables.insert(object, Watched { def, db });
    }
    if !is_open(consumer, tenant, token) {
        for w in tables.values() {
            check(format!(
                "SELECT 1 FROM `{}`.`{}` LIMIT 0",
                w.db.replace('`', "``"),
                w.def.name.replace('`', "``")
            ))
            .await?;
        }
    }
    let wait = Duration::from_millis(wait_ms.min(10_000));
    let max = usize::try_from(max_bytes).unwrap_or(PAGE_BYTES);
    let mut b = read(
        eng, &log, tenant, &tables, token, from_ms, max, wait, consumer,
    )
    .await?;
    if !secured.is_empty() {
        b.events = as_seen(b.events, &secured, &tables, &images).await?;
    }
    let mut res = sprig_sinks::peer::SqlResult {
        columns: [
            "token", "object", "op", "key", "before", "after", "ts_ms", "value",
        ]
        .map(str::to_owned)
        .to_vec(),
        ..Default::default()
    };
    let text = |v: &J| Some(v.to_string());
    for e in b.events {
        res.rows.push(
            [
                Some(e.token),
                Some(e.object.to_string()),
                Some(e.op.to_owned()),
                text(&e.key),
                e.before.as_ref().and_then(text),
                e.after.as_ref().and_then(text),
                Some(e.ts_ms.to_string()),
                text(&e.envelope),
            ]
            .into_iter()
            .map(|c| sprig_sinks::peer::SqlResult::cell(c.as_deref().map(str::as_bytes)))
            .collect(),
        );
    }
    Ok((res, b.next))
}

/// `events` as the caller's `SELECT` policies show them, for the tables
/// `secured` (see [`serve`]); one image check for the whole batch.
///
/// # Errors
/// The image check's.
async fn as_seen<G, GFut>(
    events: Vec<Event>,
    secured: &HashSet<u64>,
    tables: &HashMap<u32, Watched>,
    images: &G,
) -> Result<Vec<Event>>
where
    G: Fn(crate::exec::rls_images::ImagesRequest) -> GFut,
    GFut: std::future::Future<Output = Result<Vec<Vec<bool>>>>,
{
    let obj = |v: &Option<J>| match v {
        Some(J::Object(m)) => Some(m.clone()),
        _ => None,
    };
    // One table entry per checked event: its [before, after] images.
    let mut req = crate::exec::rls_images::ImagesRequest::default();
    let mut slot = Vec::with_capacity(events.len());
    for e in &events {
        let w = u32::try_from(e.object)
            .ok()
            .and_then(|o| tables.get(&o))
            .filter(|_| secured.contains(&e.object));
        let Some(w) = w else {
            slot.push(None);
            continue;
        };
        // A delete whose before-image the version GC dropped: its key
        // stands for the row.
        let before =
            obj(&e.before).or_else(|| (e.op == "d").then(|| obj(&Some(e.key.clone()))).flatten());
        slot.push(Some(req.tables.len()));
        req.tables.push(crate::exec::rls_images::TableImages {
            db: w.db.clone(),
            table: w.def.name.clone(),
            images: vec![before, obj(&e.after)],
        });
    }
    let seen = if req.tables.is_empty() {
        Vec::new()
    } else {
        images(req).await?
    };
    let shown = |t: usize, i: usize| seen.get(t).and_then(|x| x.get(i)).copied().unwrap_or(false);
    let mut out = Vec::with_capacity(events.len());
    for (mut e, at) in events.into_iter().zip(slot) {
        let Some(t) = at else {
            out.push(e);
            continue;
        };
        let has_before = e.before.is_some() || e.op == "d";
        let (b, a) = (has_before && shown(t, 0), e.after.is_some() && shown(t, 1));
        let op = match (e.op, b, a) {
            ("c", _, true) | ("d", true, _) | ("u", true, true) => e.op,
            ("u", true, false) => "d",
            ("u", false, true) => "c",
            _ => {
                metrics::counter!("sprig_rls_feed_events_filtered_total", "protocol" => "sink")
                    .increment(1);
                continue;
            }
        };
        if op != e.op {
            e.op = op;
            if op == "c" {
                e.before = None;
            } else {
                e.after = None;
            }
            e.envelope["op"] = J::String(op.to_owned());
            e.envelope["before"] = e.before.clone().unwrap_or(J::Null);
            e.envelope["after"] = e.after.clone().unwrap_or(J::Null);
        }
        out.push(e);
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
