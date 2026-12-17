//! Filter push-down on `UnitPeer.Scan` (N2 M13 step 5, slice 5a; SE2240):
//! a plain read of a table's rows through its primary key sends the
//! statement's `WHERE` with each page it reads on a shard led on another
//! node, and that node leaves out the rows the filter refuses.
//!
//! ```text
//! coordinator (exec::visit, a primary-key scan at the read view)
//!     the plan's filter: its AND-conjuncts this module encodes (columns,
//!       constants, parameters, comparisons with their collation and
//!       ENUM/SET members, AND/OR/XOR/NOT, IS NULL, IN, BETWEEN, + - *,
//!       unary minus, byte strings read as numbers); a conjunct with
//!       anything else (a function, CASE, COLLATE, the clock) is left out,
//!       which only lets more rows through
//!     encoded once per statement, and only when some of the range is read
//!       on a leader elsewhere (`Txn::reads_remotely`)
//!     Txn::scan_filtered -> each RemoteScan page carries the bytes
//!     every row that comes back goes through the whole filter again
//! serving node (unit_peer::serve_scan)
//!     the table's definition at the filter's version from this node's
//!       catalog and its cached keyspace (else: no filter, every row)
//!     Engine::read_at_scan as before (the uncertainty check sees every
//!       row of the page), then each row decoded and kept unless the filter
//!       is false or NULL for it; a row it can't decode or evaluate is kept
//!     `resume` stays the page's last key read: a page may hold no rows
//!       and still go on
//! ```
//!
//! Only plain snapshot reads get here: a locking read, any read of a
//! SERIALIZABLE transaction and the reads of `UPDATE` and `DELETE` go
//! through `exec::Current`, which takes its locks with the statement's own
//! filter on the coordinator, and a SERIALIZABLE transaction reads no unit
//! remotely at all. `replication.scan_pushdown` (on by default;
//! `SPRIGDB_ENGINE_SCAN_PUSHDOWN=on|off` overrides it) turns it off.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use sprig_catalog::Freshness;
use sprig_common::ids::{ObjectId, TenantId};
use sprig_engine::keys::collation::Collation;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::row::{Date, DateTime, Decimal, Time, Timestamp};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use super::assign::Env;
use super::expr::{self, Args, Arith, BytesAs, CExpr, Cmp, CmpCx};
use super::keys::Space;
use super::row::{self, Datum};
use super::table::TableDef;
use crate::tenant::TenantServices;

/// `replication.scan_pushdown` (SE2240).
pub(crate) static SCAN_PUSHDOWN: Setting<bool> = Setting {
    key: "replication.scan_pushdown",
    default: true,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "A plain read of a table's rows by its primary key sends its WHERE with each page it reads on a shard led on another node, which answers only the rows the filter keeps (off: every row comes back and is filtered here)",
};
sprig_settings::register!(SCAN_PUSHDOWN);

/// Overrides [`SCAN_PUSHDOWN`] when set to `on` or `off`.
pub(crate) const SCAN_PUSHDOWN_VAR: &str = "SPRIGDB_ENGINE_SCAN_PUSHDOWN";

/// The last applied [`SCAN_PUSHDOWN`].
static ON: AtomicBool = AtomicBool::new(true);

/// The node's tenant services, for the serving side's lookup of a table.
static SVC: OnceLock<Arc<TenantServices>> = OnceLock::new();

/// Sets the tenant services the serving side looks tables up with.
pub(crate) fn init(svc: &Arc<TenantServices>) {
    let _ = SVC.set(Arc::clone(svc));
}

/// Keeps the switch in step with the setting (`unit_peer::start`'s loop).
pub(crate) fn refresh() {
    let on = match std::env::var(SCAN_PUSHDOWN_VAR)
        .ok()
        .as_deref()
        .map(str::trim)
    {
        Some(v) if v.eq_ignore_ascii_case("on") || v == "1" || v.eq_ignore_ascii_case("true") => {
            true
        }
        Some(v) if v.eq_ignore_ascii_case("off") || v == "0" || v.eq_ignore_ascii_case("false") => {
            false
        }
        _ => crate::ops::setting(&SCAN_PUSHDOWN),
    };
    if ON.swap(on, Ordering::AcqRel) != on {
        tracing::info!(on, "replication.scan_pushdown");
    }
}

/// Whether statements send their filters.
pub(crate) fn on() -> bool {
    ON.load(Ordering::Relaxed)
}

/// The encoding's version: a node that reads another answers every row.
const FORMAT: u8 = 1;

/// The largest filter sent (it rides on every page).
const MAX_BYTES: usize = 64 << 10;

/// The deepest expression sent (and read).
const MAX_DEPTH: usize = 200;

// ----- the coordinator's side ---------------------------------------------

/// The filter for a scan of `def`'s rows under `filter` with the
/// statement's `a`: the AND-conjuncts of `filter` that can be sent, or
/// `None` when none can.
pub(crate) fn encode(filter: &CExpr, def: &TableDef, sp: &Space, a: &Args<'_>) -> Option<Bytes> {
    let mut parts = Vec::new();
    conjuncts(filter, &mut parts);
    let sent: Vec<&CExpr> = parts.into_iter().filter(|c| sendable(c, def, 0)).collect();
    if sent.is_empty() {
        return None;
    }
    let params = sent
        .iter()
        .filter_map(|c| max_param(c))
        .max()
        .map_or(0, |m| m + 1);
    if params > a.params.len() {
        return None;
    }
    let mut w = W(Vec::with_capacity(64));
    w.u8(FORMAT);
    w.u64(u64::from(sp.object));
    w.u64(def.version);
    put_env(&mut w, &a.env);
    w.u64(params as u64);
    for p in &a.params[..params] {
        put_datum(&mut w, p);
    }
    let pb = a.param_bytes.len().min(params);
    w.u64(pb as u64);
    for b in &a.param_bytes[..pb] {
        w.u8(bytes_as_tag(*b));
    }
    // AND of the sent conjuncts, left to right.
    w.u64(sent.len() as u64);
    for c in sent {
        put_expr(&mut w, c);
    }
    (w.0.len() <= MAX_BYTES).then(|| Bytes::from(w.0))
}

/// Whether [`encode`] would send part of `filter` (some conjunct of it is
/// made only of what this module sends): `EXPLAIN`'s `pushed_down`
/// (SE2465). A filter past [`MAX_BYTES`] or naming parameters it lacks is
/// still counted.
pub(crate) fn sends(filter: &CExpr, def: &TableDef) -> bool {
    let mut parts = Vec::new();
    conjuncts(filter, &mut parts);
    parts.into_iter().any(|c| sendable(c, def, 0))
}

fn conjuncts<'e>(e: &'e CExpr, out: &mut Vec<&'e CExpr>) {
    if let CExpr::And(a, b) = e {
        conjuncts(a, out);
        conjuncts(b, out);
    } else {
        out.push(e);
    }
}

/// Whether `e` is made only of what this module sends.
fn sendable(e: &CExpr, def: &TableDef, depth: usize) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    let s = |x: &CExpr| sendable(x, def, depth + 1);
    match e {
        CExpr::Col(i) => *i <= def.columns.len(),
        CExpr::Param(_) | CExpr::Lit(_) => true,
        CExpr::Cmp(_, a, b, cx) => s(a) && s(b) && cx_sendable(cx),
        CExpr::And(a, b) | CExpr::Or(a, b) | CExpr::Xor(a, b) | CExpr::Arith(_, a, b) => {
            s(a) && s(b)
        }
        CExpr::Not(a) | CExpr::IsNull(a, _) | CExpr::Neg(a) | CExpr::Binary(a, _) => s(a),
        CExpr::In(a, l, _, cx) => s(a) && l.iter().all(s) && cx_sendable(cx),
        CExpr::Between(a, lo, hi, _, cx) => s(a) && s(lo) && s(hi) && cx_sendable(cx),
        CExpr::Exec(_) | CExpr::Now { .. } => false,
    }
}

fn cx_sendable(cx: &CmpCx) -> bool {
    cx.collation
        .is_none_or(|c| collation_of(c.name()) == Some(c))
}

fn max_param(e: &CExpr) -> Option<usize> {
    match e {
        CExpr::Param(i) => Some(*i),
        CExpr::Col(_) | CExpr::Lit(_) | CExpr::Exec(_) | CExpr::Now { .. } => None,
        CExpr::Cmp(_, a, b, _)
        | CExpr::And(a, b)
        | CExpr::Or(a, b)
        | CExpr::Xor(a, b)
        | CExpr::Arith(_, a, b) => max_param(a).max(max_param(b)),
        CExpr::Not(a) | CExpr::IsNull(a, _) | CExpr::Neg(a) | CExpr::Binary(a, _) => max_param(a),
        CExpr::In(a, l, _, _) => l.iter().map(max_param).fold(max_param(a), Option::max),
        CExpr::Between(a, lo, hi, _, _) => max_param(a).max(max_param(lo)).max(max_param(hi)),
    }
}

/// Counts a scan that sent its filter.
pub(crate) fn note_sent() {
    metrics::counter!("sprig_snapshot_scan_filters_sent_total").increment(1);
}

// ----- the serving side -----------------------------------------------------

/// A filter ready to apply to a page of `def`'s rows.
pub(crate) struct Ready {
    def: Arc<TableDef>,
    sp: Space,
    env: Env,
    params: Vec<Datum>,
    param_bytes: Vec<BytesAs>,
    expr: CExpr,
}

/// What became of a page's filter.
fn count(outcome: &'static str) {
    metrics::counter!("sprig_unit_peer_scan_filters_total", "outcome" => outcome).increment(1);
}

/// `filter` for a page of `tenant`'s rows: `None` (every row answered)
/// when it doesn't decode, names a table this node's catalog doesn't
/// have at the filter's definition version, or the table's keyspace isn't
/// worked out here yet (it is worked out in the background for the next
/// page; a read never waits for it).
pub(crate) async fn ready(tenant: u64, filter: &[u8]) -> Option<Ready> {
    let Some((object, version, env, params, param_bytes, expr)) = decode(filter) else {
        count("undecodable");
        return None;
    };
    let svc = SVC.get()?;
    let cat = svc.cache.get(TenantId(tenant), Freshness::ANY).await.ok()?;
    let def = super::catalog::of(&cat)
        .and_then(|c| c.tables.get(&ObjectId(u64::from(object))))
        .and_then(|p| p.as_ref().as_ref().ok())
        .filter(|d| d.version == version)
        .cloned();
    let Some(def) = def else {
        count("stale_definition");
        return None;
    };
    if expr_cols(&expr).any(|i| i > def.columns.len()) {
        count("undecodable");
        return None;
    }
    let eng = super::engine().ok()?;
    let Some(sp) = eng.cached_space(tenant, &def) else {
        count("no_keyspace");
        let d = Arc::clone(&def);
        tokio::spawn(async move {
            if let Ok(e) = super::engine() {
                let _ = e.space(tenant, &d).await;
            }
        });
        return None;
    };
    Some(Ready {
        def,
        sp,
        env,
        params,
        param_bytes,
        expr,
    })
}

impl Ready {
    /// Leaves out of `rows` (a page of `tenant`'s keys) those the filter
    /// is false or NULL for. A row of another table or row generation, or
    /// one that doesn't decode or evaluate, is kept: the coordinator
    /// filters every row again.
    pub(crate) fn apply(&self, tenant: u64, rows: &mut Vec<(Bytes, Bytes)>) {
        let a = Args {
            params: &self.params,
            param_bytes: &self.param_bytes,
            env: self.env,
            now: OnceLock::new(),
            conds: expr::Conds::default(),
        };
        let row_gen = self.sp.layout.row_gen;
        rows.retain(|(k, v)| {
            let ours = KeyPrefix::decode(k).is_some_and(|(p, _)| {
                p.tenant == tenant
                    && p.object == self.sp.object
                    && p.kind == kind::PRIMARY
                    && p.index == row_gen
            });
            if !ours {
                return true;
            }
            let Ok(r) = row::decode(&self.def, &self.sp, k, v) else {
                return true;
            };
            match expr::eval(&self.expr, &r, &a) {
                Ok(d) => row::truth(&d) == Some(true),
                Err(_) => true,
            }
        });
        count("applied");
    }
}

/// The column numbers `e` reads.
fn expr_cols(e: &CExpr) -> impl Iterator<Item = usize> + '_ {
    let mut out = Vec::new();
    walk_cols(e, &mut out);
    out.into_iter()
}

fn walk_cols(e: &CExpr, out: &mut Vec<usize>) {
    match e {
        CExpr::Col(i) => out.push(*i),
        CExpr::Param(_) | CExpr::Lit(_) | CExpr::Exec(_) | CExpr::Now { .. } => {}
        CExpr::Cmp(_, a, b, _)
        | CExpr::And(a, b)
        | CExpr::Or(a, b)
        | CExpr::Xor(a, b)
        | CExpr::Arith(_, a, b) => {
            walk_cols(a, out);
            walk_cols(b, out);
        }
        CExpr::Not(a) | CExpr::IsNull(a, _) | CExpr::Neg(a) | CExpr::Binary(a, _) => {
            walk_cols(a, out);
        }
        CExpr::In(a, l, _, _) => {
            walk_cols(a, out);
            for x in l {
                walk_cols(x, out);
            }
        }
        CExpr::Between(a, lo, hi, _, _) => {
            walk_cols(a, out);
            walk_cols(lo, out);
            walk_cols(hi, out);
        }
    }
}

/// Counts a served page: rows read, rows answered.
pub(crate) fn note_page(scanned: usize, returned: usize) {
    metrics::counter!("sprig_unit_peer_scan_rows_scanned_total").increment(scanned as u64);
    metrics::counter!("sprig_unit_peer_scan_rows_returned_total").increment(returned as u64);
}

// ----- the encoding -----------------------------------------------------------

struct W(Vec<u8>);

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // varints, zigzag
impl W {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u64(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }
    fn i64(&mut self, v: i64) {
        self.u64(((v << 1) ^ (v >> 63)) as u64);
    }
    fn bytes(&mut self, b: &[u8]) {
        self.u64(b.len() as u64);
        self.0.extend_from_slice(b);
    }
}

struct R<'a>(&'a [u8]);

#[allow(clippy::cast_possible_wrap)] // zigzag
impl R<'_> {
    fn u8(&mut self) -> Option<u8> {
        let (&b, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(b)
    }
    fn u64(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            v |= u64::from(b & 0x7f).checked_shl(shift)?;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }
    fn i64(&mut self) -> Option<i64> {
        let u = self.u64()?;
        Some(((u >> 1) as i64) ^ -((u & 1) as i64))
    }
    fn len(&mut self) -> Option<usize> {
        let n = usize::try_from(self.u64()?).ok()?;
        (n <= self.0.len()).then_some(n)
    }
    fn bytes(&mut self) -> Option<&[u8]> {
        let n = self.len()?;
        let (b, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(b)
    }
    fn u32(&mut self) -> Option<u32> {
        u32::try_from(self.u64()?).ok()
    }
    fn u16(&mut self) -> Option<u16> {
        u16::try_from(self.u64()?).ok()
    }
    fn small(&mut self) -> Option<u8> {
        u8::try_from(self.u64()?).ok()
    }
}

type Decoded = (u32, u64, Env, Vec<Datum>, Vec<BytesAs>, CExpr);

fn decode(b: &[u8]) -> Option<Decoded> {
    let mut r = R(b);
    if r.u8()? != FORMAT {
        return None;
    }
    let object = r.u32()?;
    let version = r.u64()?;
    let env = get_env(&mut r)?;
    let n = r.len()?;
    let mut params = Vec::with_capacity(n);
    for _ in 0..n {
        params.push(get_datum(&mut r)?);
    }
    let n = r.len()?;
    let mut param_bytes = Vec::with_capacity(n);
    for _ in 0..n {
        param_bytes.push(bytes_as_of(r.u8()?)?);
    }
    let n = r.len()?;
    let mut e: Option<CExpr> = None;
    for _ in 0..n {
        let c = get_expr(&mut r, 0)?;
        e = Some(match e {
            None => c,
            Some(p) => CExpr::And(Box::new(p), Box::new(c)),
        });
    }
    if !r.0.is_empty() {
        return None;
    }
    Some((object, version, env, params, param_bytes, e?))
}

fn put_env(w: &mut W, e: &Env) {
    let flags = [
        e.strict,
        e.mysql,
        e.no_zero_date,
        e.no_zero_in_date,
        e.allow_invalid_dates,
        e.round_fraction,
        e.no_auto_value_on_zero,
        e.no_fk_checks,
        e.conn_latin1,
        e.tz.is_some(),
    ];
    let bits = flags
        .iter()
        .enumerate()
        .fold(0u64, |acc, (i, f)| acc | (u64::from(*f) << i));
    w.u64(bits);
    w.i64(i64::from(e.tz.unwrap_or(0)));
    w.u64(e.last_insert_id);
    w.u64(e.conn);
    w.u64(u64::from(e.auto_inc.0));
    w.u64(u64::from(e.auto_inc.1));
}

fn get_env(r: &mut R<'_>) -> Option<Env> {
    let bits = r.u64()?;
    let f = |i: u32| bits & (1 << i) != 0;
    let tz = i32::try_from(r.i64()?).ok()?;
    Some(Env {
        strict: f(0),
        mysql: f(1),
        no_zero_date: f(2),
        no_zero_in_date: f(3),
        allow_invalid_dates: f(4),
        round_fraction: f(5),
        no_auto_value_on_zero: f(6),
        no_fk_checks: f(7),
        conn_latin1: f(8),
        tz: f(9).then_some(tz),
        last_insert_id: r.u64()?,
        conn: r.u64()?,
        auto_inc: (r.u16()?, r.u16()?),
    })
}

fn put_datum(w: &mut W, d: &Datum) {
    match d {
        Datum::Null => w.u8(0),
        Datum::Int(v) => {
            w.u8(1);
            w.i64(*v);
        }
        Datum::UInt(v) => {
            w.u8(2);
            w.u64(*v);
        }
        Datum::Bit(v) => {
            w.u8(3);
            w.u64(*v);
        }
        Datum::Decimal(x) => {
            w.u8(4);
            w.u8(u8::from(x.is_negative()));
            w.bytes(x.int_digits());
            w.bytes(x.frac_digits());
        }
        Datum::Float(v) => {
            w.u8(5);
            w.u64(u64::from(v.to_bits()));
        }
        Datum::Double(v) => {
            w.u8(6);
            w.u64(v.to_bits());
        }
        Datum::Date(x) => {
            w.u8(7);
            put_date(w, *x);
        }
        Datum::Time(x) => {
            w.u8(8);
            w.i64(x.micros());
        }
        Datum::DateTime(x) => {
            w.u8(9);
            put_date(w, x.date);
            w.u64(u64::from(x.hour));
            w.u64(u64::from(x.minute));
            w.u64(u64::from(x.second));
            w.u64(u64::from(x.micros));
        }
        Datum::Timestamp(x) => {
            w.u8(10);
            w.u64(u64::from(x.seconds));
            w.u64(u64::from(x.micros));
        }
        Datum::Year(v) => {
            w.u8(11);
            w.u64(u64::from(*v));
        }
        Datum::Str(b) => {
            w.u8(12);
            w.bytes(b);
        }
        Datum::Bytes(b) => {
            w.u8(13);
            w.bytes(b);
        }
        Datum::Enum(v) => {
            w.u8(14);
            w.u64(u64::from(*v));
        }
        Datum::Set(v) => {
            w.u8(15);
            w.u64(*v);
        }
        Datum::Json(b) => {
            w.u8(16);
            w.bytes(b);
        }
    }
}

fn put_date(w: &mut W, d: Date) {
    w.u64(u64::from(d.year));
    w.u64(u64::from(d.month));
    w.u64(u64::from(d.day));
}

fn get_date(r: &mut R<'_>) -> Option<Date> {
    Some(Date::new(r.u16()?, r.small()?, r.small()?))
}

fn get_datum(r: &mut R<'_>) -> Option<Datum> {
    let b = |r: &mut R<'_>| r.bytes().map(Bytes::copy_from_slice);
    Some(match r.u8()? {
        0 => Datum::Null,
        1 => Datum::Int(r.i64()?),
        2 => Datum::UInt(r.u64()?),
        3 => Datum::Bit(r.u64()?),
        4 => {
            let neg = r.u8()? != 0;
            let int = r.bytes()?.to_vec();
            let frac = r.bytes()?.to_vec();
            Datum::Decimal(Decimal::from_parts(neg, &int, &frac)?)
        }
        5 => Datum::Float(f32::from_bits(r.u32()?)),
        6 => Datum::Double(f64::from_bits(r.u64()?)),
        7 => Datum::Date(get_date(r)?),
        8 => Datum::Time(Time::from_micros(r.i64()?)?),
        9 => {
            let date = get_date(r)?;
            Datum::DateTime(DateTime::new(
                date,
                r.small()?,
                r.small()?,
                r.small()?,
                r.u32()?,
            ))
        }
        10 => Datum::Timestamp(Timestamp::new(r.u32()?, r.u32()?)),
        11 => Datum::Year(r.u16()?),
        12 => Datum::Str(b(r)?),
        13 => Datum::Bytes(b(r)?),
        14 => Datum::Enum(r.u16()?),
        15 => Datum::Set(r.u64()?),
        16 => Datum::Json(b(r)?),
        _ => return None,
    })
}

fn bytes_as_tag(b: BytesAs) -> u8 {
    match b {
        BytesAs::Number => 0,
        BytesAs::Text => 1,
        BytesAs::QuotedHex => 2,
        BytesAs::MariaNumber => 3,
    }
}

fn bytes_as_of(t: u8) -> Option<BytesAs> {
    Some(match t {
        0 => BytesAs::Number,
        1 => BytesAs::Text,
        2 => BytesAs::QuotedHex,
        3 => BytesAs::MariaNumber,
        _ => return None,
    })
}

fn collation_of(name: &str) -> Option<Collation> {
    Collation::all().iter().copied().find(|c| c.name() == name)
}

fn put_cx(w: &mut W, cx: &CmpCx) {
    match cx.collation {
        Some(c) => {
            w.u8(1);
            w.bytes(c.name().as_bytes());
        }
        None => w.u8(0),
    }
    match &cx.members {
        Some(m) => {
            w.u8(1);
            w.u64(m.len() as u64);
            for x in m.iter() {
                w.bytes(x);
            }
        }
        None => w.u8(0),
    }
    let bits = u8::from(cx.mb3) | (u8::from(cx.text_left) << 1) | (u8::from(cx.text_right) << 2);
    w.u8(bits);
    match cx.float_decimals {
        Some(d) => {
            w.u8(1);
            w.u8(d);
        }
        None => w.u8(0),
    }
    w.u8(bytes_as_tag(cx.bytes_left));
    w.u8(bytes_as_tag(cx.bytes_right));
}

fn get_cx(r: &mut R<'_>) -> Option<CmpCx> {
    let collation = match r.u8()? {
        0 => None,
        1 => Some(collation_of(std::str::from_utf8(r.bytes()?).ok()?)?),
        _ => return None,
    };
    let members = match r.u8()? {
        0 => None,
        1 => {
            let n = r.len()?;
            let mut m = Vec::with_capacity(n);
            for _ in 0..n {
                m.push(Bytes::copy_from_slice(r.bytes()?));
            }
            Some(Arc::from(m))
        }
        _ => return None,
    };
    let bits = r.u8()?;
    let float_decimals = match r.u8()? {
        0 => None,
        1 => Some(r.u8()?),
        _ => return None,
    };
    Some(CmpCx {
        collation,
        members,
        mb3: bits & 1 != 0,
        text_left: bits & 2 != 0,
        text_right: bits & 4 != 0,
        float_decimals,
        bytes_left: bytes_as_of(r.u8()?)?,
        bytes_right: bytes_as_of(r.u8()?)?,
    })
}

fn cmp_tag(c: Cmp) -> u8 {
    match c {
        Cmp::Eq => 0,
        Cmp::NullSafeEq => 1,
        Cmp::Ne => 2,
        Cmp::Lt => 3,
        Cmp::Le => 4,
        Cmp::Gt => 5,
        Cmp::Ge => 6,
    }
}

fn cmp_of(t: u8) -> Option<Cmp> {
    Some(match t {
        0 => Cmp::Eq,
        1 => Cmp::NullSafeEq,
        2 => Cmp::Ne,
        3 => Cmp::Lt,
        4 => Cmp::Le,
        5 => Cmp::Gt,
        6 => Cmp::Ge,
        _ => return None,
    })
}

fn put_expr(w: &mut W, e: &CExpr) {
    let two = |w: &mut W, tag: u8, a: &CExpr, b: &CExpr| {
        w.u8(tag);
        put_expr(w, a);
        put_expr(w, b);
    };
    match e {
        CExpr::Col(i) => {
            w.u8(0);
            w.u64(*i as u64);
        }
        CExpr::Param(i) => {
            w.u8(1);
            w.u64(*i as u64);
        }
        CExpr::Lit(d) => {
            w.u8(2);
            put_datum(w, d);
        }
        CExpr::Cmp(op, a, b, cx) => {
            w.u8(3);
            w.u8(cmp_tag(*op));
            put_expr(w, a);
            put_expr(w, b);
            put_cx(w, cx);
        }
        CExpr::And(a, b) => two(w, 4, a, b),
        CExpr::Or(a, b) => two(w, 5, a, b),
        CExpr::Xor(a, b) => two(w, 6, a, b),
        CExpr::Not(a) => {
            w.u8(7);
            put_expr(w, a);
        }
        CExpr::IsNull(a, want) => {
            w.u8(8);
            w.u8(u8::from(*want));
            put_expr(w, a);
        }
        CExpr::In(a, l, neg, cx) => {
            w.u8(9);
            w.u8(u8::from(*neg));
            put_expr(w, a);
            w.u64(l.len() as u64);
            for x in l {
                put_expr(w, x);
            }
            put_cx(w, cx);
        }
        CExpr::Between(a, lo, hi, neg, cx) => {
            w.u8(10);
            w.u8(u8::from(*neg));
            put_expr(w, a);
            put_expr(w, lo);
            put_expr(w, hi);
            put_cx(w, cx);
        }
        CExpr::Arith(op, a, b) => {
            w.u8(11);
            w.u8(match op {
                Arith::Add => 0,
                Arith::Sub => 1,
                Arith::Mul => 2,
            });
            put_expr(w, a);
            put_expr(w, b);
        }
        CExpr::Neg(a) => {
            w.u8(12);
            put_expr(w, a);
        }
        CExpr::Binary(a, how) => {
            w.u8(13);
            w.u8(bytes_as_tag(*how));
            put_expr(w, a);
        }
        // Never sent (`sendable`).
        CExpr::Exec(_) | CExpr::Now { .. } => w.u8(255),
    }
}

fn get_expr(r: &mut R<'_>, depth: usize) -> Option<CExpr> {
    if depth > MAX_DEPTH {
        return None;
    }
    let sub = |r: &mut R<'_>| get_expr(r, depth + 1).map(Box::new);
    Some(match r.u8()? {
        0 => CExpr::Col(usize::try_from(r.u64()?).ok()?),
        1 => CExpr::Param(usize::try_from(r.u64()?).ok()?),
        2 => CExpr::Lit(get_datum(r)?),
        3 => {
            let op = cmp_of(r.u8()?)?;
            let a = sub(r)?;
            let b = sub(r)?;
            CExpr::Cmp(op, a, b, get_cx(r)?)
        }
        4 => CExpr::And(sub(r)?, sub(r)?),
        5 => CExpr::Or(sub(r)?, sub(r)?),
        6 => CExpr::Xor(sub(r)?, sub(r)?),
        7 => CExpr::Not(sub(r)?),
        8 => {
            let want = r.u8()? != 0;
            CExpr::IsNull(sub(r)?, want)
        }
        9 => {
            let neg = r.u8()? != 0;
            let a = sub(r)?;
            let n = r.len()?;
            let mut l = Vec::with_capacity(n);
            for _ in 0..n {
                l.push(get_expr(r, depth + 1)?);
            }
            CExpr::In(a, l, neg, get_cx(r)?)
        }
        10 => {
            let neg = r.u8()? != 0;
            let a = sub(r)?;
            let lo = sub(r)?;
            let hi = sub(r)?;
            CExpr::Between(a, lo, hi, neg, get_cx(r)?)
        }
        11 => {
            let op = match r.u8()? {
                0 => Arith::Add,
                1 => Arith::Sub,
                2 => Arith::Mul,
                _ => return None,
            };
            CExpr::Arith(op, sub(r)?, sub(r)?)
        }
        12 => CExpr::Neg(sub(r)?),
        13 => {
            let how = bytes_as_of(r.u8()?)?;
            CExpr::Binary(sub(r)?, how)
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests;
