//! A MongoDB collection under the planner's storage
//! ([`crate::engine::collection`]): its documents read at the statement's
//! read view, in the same engine transaction as the tables.
//!
//! ```text
//! full scan (KeyId::Primary)   the documents in stored _id order, in batches
//! the _id key (KeyId::Index(0))
//!   one value                  the candidate keys and classes of its text,
//!                              each document checked against the text
//!   any other range            every document, those in range, in _id order
//! ```
//!
//! A condition on an indexed field (`collection::PathIndex`, keys
//! `KeyId::Index(1)` on) reads the index's entries. Per bound field, the
//! entries whose value could compare so:
//!
//! ```text
//! number bounds  the numbers in the range, widened by a relative 1e-9 (SQL
//!                compares them as doubles), and every entry that is no
//!                number (SQL turns a string, a date's text or a boolean
//!                into a number too)
//! string bounds  the strings in the range under PAD SPACE (`'a'` reads
//!                `'a'`, `'a  '`, `'a\x01'`), and every entry that is no
//!                string; for one value only those whose text can be it
//!                (`'7'`: the numbers 7, `'true'`: true, an ObjectId's hex,
//!                a date's ISO text) and the rare classes whole
//! ```
//!
//! The first field's spans are the byte ranges scanned (complemented for a
//! descending field); each entry read is split into its fields' keys and
//! kept when every bound field's key lies in its spans. A multikey index
//! (an array's text converts to 0) is read whole. Each document is read
//! once and the planner checks the condition again.
//!
//! A locking read (`FOR UPDATE`, `LOCK IN SHARE MODE`, any read of a
//! SERIALIZABLE transaction, the `SELECT` half of an SQL write) reads each
//! document as it is now and locks its key, as the store's own writers lock
//! it: a candidate key of `_id` equality is locked even when no document has
//! it (its place, at REPEATABLE READ), a scanned range locks every document
//! read and the stretch between them. `SKIP LOCKED` skips a locked document.

use std::collections::VecDeque;
use std::ops::Bound as RangeBound;
use std::sync::{Arc, OnceLock, PoisonError};
use std::time::Instant;

use bytes::Bytes;
use sprig_doc::docstore::layout::{self as doclayout, Space as DocSpace};
use sprig_doc::keyenc::{self, class};
use sprig_exec::SqlError;
use sprig_exec::ops::Row;
use sprig_plan::access::{Counters, KeyRange, RowCursor};
use sprig_plan::catalog::KeyId;

use super::{Bound, COUNT_CAP, Inner, LARGE_TABLE, SCAN_BATCH, STATS_TTL, internal, stats};
use crate::engine::collection::{self, CollTable, ID, row_id};
use crate::engine::row::Datum;

/// One collection a statement reads.
pub(in crate::engine::general) struct CollBound {
    pub(super) table: Arc<CollTable>,
    /// Its keyspace, read from its record at the statement's view on first
    /// use (`None`: the collection is gone).
    space: OnceLock<Option<DocSpace>>,
}

impl CollBound {
    pub(super) fn new(table: Arc<CollTable>) -> Self {
        Self {
            table,
            space: OnceLock::new(),
        }
    }
}

/// The collection's keyspace; `None` when it no longer exists or storage
/// holds no rows.
fn space(inner: &Inner, c: &CollBound) -> Result<Option<DocSpace>, SqlError> {
    if let Some(s) = c.space.get() {
        return Ok(*s);
    }
    let got = inner.with(|tx| collection::space_of(&c.table, |k| tx.get(k)))?;
    let s = got.flatten();
    let _ = c.space.set(s);
    Ok(s)
}

/// Up to `want` documents of `[lo, hi)` from `lo` (or back from `hi`):
/// plain reads at the read view, or, for a locking read, locked and read as
/// they are now.
fn read_batch(
    inner: &Inner,
    b: &Bound,
    lo: &[u8],
    hi: &[u8],
    reverse: bool,
    want: usize,
) -> Result<Option<Vec<(Bytes, Bytes)>>, SqlError> {
    let lock = b.lock;
    inner.with(|tx| match lock {
        Some((mode, how)) => tx.scan_lock_blocking(lo, hi, reverse, want, mode, how, true),
        None => tx.scan(lo, hi, reverse, want),
    })
}

/// The documents the collection holds, counted up to a cap and kept a
/// short while.
pub(super) fn table_rows(inner: &Inner, b: &Bound, c: &CollBound) -> u64 {
    let Ok(Some(sp)) = space(inner, c) else {
        return 0;
    };
    let key = (sp.tenant, sp.object, u16::MAX);
    let now = Instant::now();
    if let Some((n, at)) = stats()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .rows
        .get(&key)
        && now.duration_since(*at) < STATS_TTL
    {
        return *n;
    }
    let p = sp.docs();
    let n = inner.count(&p, &doclayout::after_prefix(&p), COUNT_CAP);
    let n = if n >= COUNT_CAP {
        LARGE_TABLE
    } else {
        n as u64
    };
    let _ = b;
    stats()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .rows
        .insert(key, (n, now));
    n
}

/// Entries of `key` in `range`: one per value of `_id`; for a field's
/// index, the entries its first field's spans read (counted up to a cap).
pub(super) fn rows_in_range(
    inner: &Inner,
    b: &Bound,
    c: &CollBound,
    key: KeyId,
    range: &KeyRange,
) -> u64 {
    if let Some(p) = path_of(c, key) {
        let Ok(Some(sp)) = space(inner, c) else {
            return 0;
        };
        let multikey = is_multikey(inner, &sp, p);
        return path_plan(&sp, p, std::slice::from_ref(range), multikey)
            .scans
            .iter()
            .map(|(lo, hi)| inner.count(lo, hi, COUNT_CAP / 10) as u64)
            .sum();
    }
    match key {
        KeyId::Index(_) if range.is_point(1) => 1,
        KeyId::Index(_) => (table_rows(inner, b, c) / 3).max(1),
        KeyId::Primary => table_rows(inner, b, c),
    }
}

/// Rows per value of the `_id` key: one (a field's index: unknown).
pub(super) fn rows_per_key(key: KeyId) -> Option<f64> {
    match key {
        KeyId::Index(0) => Some(1.0),
        KeyId::Index(_) | KeyId::Primary => None,
    }
}

/// The field index planner key `key` stands for, if it is one.
fn path_of(c: &CollBound, key: KeyId) -> Option<&collection::PathIndex> {
    match key {
        KeyId::Index(i) if i > 0 => c.table.paths.get(i - 1),
        _ => None,
    }
}

/// Whether the index has seen an array (its multikey fact, at the read
/// view).
fn is_multikey(inner: &Inner, sp: &DocSpace, p: &collection::PathIndex) -> bool {
    !matches!(inner.with(|tx| tx.get(&sp.multikey(p.id))), Ok(Some(None)))
}

/// A bound's number (`NULL`: below every number).
fn bound_number(v: &Datum) -> Option<f64> {
    #[allow(clippy::cast_precision_loss)] // a bound, widened anyway
    match v {
        Datum::Double(f) => Some(*f),
        Datum::Float(f) => Some(f64::from(*f)),
        Datum::Int(i) => Some(*i as f64),
        Datum::UInt(u) => Some(*u as f64),
        Datum::Null => Some(f64::NEG_INFINITY),
        _ => None,
    }
}

/// A run of one indexed value's keys (`keyenc`, not complemented):
/// `[lo, hi)`, `hi` `None` for no end.
type Span = (Vec<u8>, Option<Vec<u8>>);

/// The smallest byte string after every string starting with `k`; `None`
/// when there is none.
fn succ(k: &[u8]) -> Option<Vec<u8>> {
    let mut e = k.to_vec();
    while let Some(last) = e.last_mut() {
        if *last == 0xFF {
            e.pop();
        } else {
            *last += 1;
            return Some(e);
        }
    }
    None
}

/// The span of exactly the value whose (complete) key is `k`.
fn exact(k: Vec<u8>) -> Span {
    let hi = succ(&k);
    (k, hi)
}

/// The whole of classes `[from, to)` (`to` `None`: to the end).
fn classes(from: u8, to: Option<u8>) -> Span {
    (vec![from], to.map(|t| vec![t]))
}

/// What one planner range bounds of each of the key's `n` parts: `(lo,
/// hi)`, `None` for no bound on that side; `None` for a part it doesn't
/// bound. Bounds are taken inclusive (storage may return more).
fn part_bounds(r: &KeyRange, n: usize) -> Vec<Option<(Option<&Datum>, Option<&Datum>)>> {
    let s: &[Datum] = match &r.start {
        RangeBound::Included(v) | RangeBound::Excluded(v) => v,
        RangeBound::Unbounded => &[],
    };
    let e: &[Datum] = match &r.end {
        RangeBound::Included(v) | RangeBound::Excluded(v) => v,
        RangeBound::Unbounded => &[],
    };
    let mut out = vec![None; n];
    for (i, slot) in out.iter_mut().enumerate() {
        let (a, z) = (s.get(i), e.get(i));
        if a.is_none() && z.is_none() {
            break;
        }
        *slot = Some((a, z));
        // Past the first part that isn't one value, the range bounds only
        // its edges: the later parts are taken as unbounded.
        if a.is_none() || a != z {
            break;
        }
    }
    out
}

/// The spans of a number part's `[lo, hi]`; `None`: unusable bounds (read
/// every entry).
fn number_spans(lo: Option<&Datum>, hi: Option<&Datum>) -> Option<Vec<Span>> {
    use bson::Bson;
    let num = class::NUMBER;
    let lo = lo.map_or(Some(f64::NEG_INFINITY), bound_number)?;
    let hi = hi.map_or(Some(f64::INFINITY), bound_number)?;
    if lo.is_nan() || hi.is_nan() {
        return None;
    }
    // Everything that is no number, then the range's numbers.
    let mut out = vec![classes(0, Some(num)), classes(num + 1, None)];
    let widen = |x: f64| x.abs() * 1e-9 + f64::MIN_POSITIVE;
    let start = if lo.is_finite() {
        keyenc::key(&Bson::Double(lo - widen(lo)))
    } else {
        vec![num]
    };
    let stop = if hi.is_finite() {
        succ(&keyenc::key(&Bson::Double(hi + widen(hi))))
    } else if hi == f64::NEG_INFINITY {
        // Only `NULL`: no number.
        return Some(out);
    } else {
        Some(vec![num + 1])
    };
    if stop.as_ref().is_none_or(|z| start < *z) {
        out.push((start, stop));
    }
    Some(out)
}

/// A bound's text: `Some(None)` for `NULL`, `None` for a bound that is no
/// string.
#[allow(clippy::option_option)] // no bound / `NULL` / a text
fn path_bound_text(v: &Datum) -> Option<Option<&[u8]>> {
    match v {
        Datum::Str(s) | Datum::Bytes(s) => Some(Some(s)),
        Datum::Null => Some(None),
        _ => None,
    }
}

/// `keyenc`'s escaping of a string's bytes, without the end mark.
fn escaped(s: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len() + 2);
    out.push(class::STRING);
    for &x in s {
        out.push(x);
        if x == 0 {
            out.push(0xFF);
        }
    }
    out
}

/// The strings `x` with `lo <= x <= hi` under PAD SPACE, as a span of
/// string keys (more is fine): from `lo` cut before its first byte below a
/// space (a string that is a prefix of `lo` followed by such a byte is
/// above it), to `hi` without its trailing spaces followed by anything
/// that starts with a space or a lower byte. `None` when no string is in.
#[allow(clippy::option_option)] // no bound / `NULL` / a text
fn string_span(lo: Option<Option<&[u8]>>, hi: Option<Option<&[u8]>>) -> Option<Span> {
    let s = class::STRING;
    let start = match lo {
        None | Some(None) => vec![s],
        Some(Some(t)) => {
            // Trailing spaces don't count (PAD SPACE: `'a '` is `'a'`).
            let keep = t.iter().rposition(|&x| x != b' ').map_or(0, |i| i + 1);
            let cut = t[..keep].iter().position(|&x| x < b' ').unwrap_or(keep);
            escaped(&t[..cut])
        }
    };
    let stop = match hi {
        None => vec![s + 1],
        // `NULL` above: no string.
        Some(None) => return None,
        Some(Some(t)) => {
            let keep = t.iter().rposition(|&x| x != b' ').map_or(0, |i| i + 1);
            let mut k = escaped(&t[..keep]);
            k.push(b' ' + 1);
            k
        }
    };
    (start < stop).then_some((start, Some(stop)))
}

/// The spans of a string part's `[lo, hi]`; `None`: unusable bounds.
fn text_spans(lo: Option<&Datum>, hi: Option<&Datum>) -> Option<Vec<Span>> {
    let lo_t = match lo {
        Some(v) => Some(path_bound_text(v)?),
        None => None,
    };
    let hi_t = match hi {
        Some(v) => Some(path_bound_text(v)?),
        None => None,
    };
    let mut out = Vec::new();
    if let (Some(Some(a)), Some(Some(z))) = (lo_t, hi_t)
        && a == z
    {
        // One value: the strings equal to it, and the values of the other
        // classes whose text can be it.
        out.extend(string_span(lo_t, hi_t));
        let keep = a.iter().rposition(|&x| x != b' ').map_or(0, |i| i + 1);
        if let Ok(t) = std::str::from_utf8(&a[..keep]) {
            let (keys, _) = collection::id_candidates(t);
            out.extend(
                keys.into_iter()
                    .filter(|k| k.first() != Some(&class::STRING))
                    .map(exact),
            );
            if t.starts_with(['{', '[']) {
                out.push(classes(class::OBJECT, Some(class::BINARY)));
                out.push(classes(class::DATE, Some(class::TIMESTAMP)));
            }
        } else {
            out.push(classes(0, Some(class::STRING)));
            out.push(classes(class::STRING + 1, None));
            return Some(out);
        }
        // The rare classes whole: MinKey, undefined, binary data, and
        // Timestamp on (regex, DBPointer, code, MaxKey).
        out.push(classes(0, Some(class::NULL)));
        out.push(classes(class::BINARY, Some(class::OBJECT_ID)));
        out.push(classes(class::TIMESTAMP, None));
        return Some(out);
    }
    out.push(classes(0, Some(class::STRING)));
    out.push(classes(class::STRING + 1, None));
    out.extend(string_span(lo_t, hi_t));
    Some(out)
}

/// The spans a part of `p` allows for one planner range's bounds of it;
/// `None`: any value.
fn spans_of(
    p: &collection::PathIndex,
    lo: Option<&Datum>,
    hi: Option<&Datum>,
) -> Option<Vec<Span>> {
    if p.text {
        text_spans(lo, hi)
    } else {
        number_spans(lo, hi)
    }
}

/// A span of a field's keys as the stored bytes of a descending field
/// (complemented): `[succ(!hi), succ(!lo))`, exactly the complements of
/// the span's complete keys (they are prefix-free, so none is a proper
/// prefix of `hi`; a key starting with `hi` is past the span).
fn complemented(sp: &Span) -> Span {
    let lo = match &sp.1 {
        None => Vec::new(),
        Some(h) => {
            let mut c = h.clone();
            keyenc::complement(&mut c);
            // An end of all zero bytes: nothing is below it.
            succ(&c).unwrap_or_else(|| vec![0xFF; c.len() + 1])
        }
    };
    let mut hi = sp.0.clone();
    keyenc::complement(&mut hi);
    let hi = if sp.0.is_empty() { None } else { succ(&hi) };
    (lo, hi)
}

/// Whether key `k` lies in one of `spans`.
fn in_spans(k: &[u8], spans: &[Span]) -> bool {
    spans
        .iter()
        .any(|(lo, hi)| k >= lo.as_slice() && hi.as_ref().is_none_or(|h| k < h.as_slice()))
}

/// How a field index is read for a statement's ranges.
struct PathPlan {
    /// The index's byte ranges to scan, `[start, end)`, merged.
    scans: Vec<(Vec<u8>, Vec<u8>)>,
    /// Per planner range, per bound field, its spans: an entry is kept
    /// when, for some range, every bound field's key lies in its spans.
    /// Empty: keep every entry read.
    filters: Vec<Vec<Option<Vec<Span>>>>,
}

/// The reads of index `p` for `ranges` (see the module notes).
fn path_plan(
    sp: &DocSpace,
    p: &collection::PathIndex,
    ranges: &[KeyRange],
    multikey: bool,
) -> PathPlan {
    let base = sp.index(p.id, p.unique);
    let end = doclayout::after_prefix(&base);
    let whole = || PathPlan {
        scans: vec![(base.clone(), end.clone())],
        filters: Vec::new(),
    };
    if multikey {
        return whole();
    }
    let n = p.fields.len();
    let mut filters = Vec::with_capacity(ranges.len());
    let mut scans: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for r in ranges {
        let per_part: Vec<Option<Vec<Span>>> = part_bounds(r, n)
            .into_iter()
            .map(|b| b.and_then(|(lo, hi)| spans_of(p, lo, hi)))
            .collect();
        let Some(first) = per_part.first().cloned().flatten() else {
            return whole();
        };
        for s in &first {
            let s = if p.fields[0].1 {
                complemented(s)
            } else {
                s.clone()
            };
            let mut lo = base.clone();
            lo.extend(&s.0);
            let hi = match s.1 {
                Some(h) => {
                    let mut k = base.clone();
                    k.extend(h);
                    k
                }
                None => end.clone(),
            };
            if lo < hi {
                scans.push((lo, hi));
            }
        }
        filters.push(per_part);
    }
    scans.sort();
    let mut merged: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(scans.len());
    for (lo, hi) in scans {
        match merged.last_mut() {
            Some(last) if lo <= last.1 => {
                if hi > last.1 {
                    last.1 = hi;
                }
            }
            _ => merged.push((lo, hi)),
        }
    }
    PathPlan {
        scans: merged,
        filters,
    }
}

/// Whether an index entry (`rest`: its key after the index prefix) passes
/// one of `filters`.
fn entry_passes(
    p: &collection::PathIndex,
    rest: &[u8],
    filters: &[Vec<Option<Vec<Span>>>],
) -> bool {
    if filters.is_empty() {
        return true;
    }
    let mut keys: Vec<Vec<u8>> = Vec::with_capacity(p.fields.len());
    let mut at = 0;
    for (_, desc) in &p.fields {
        let Some(len) = key_len(&rest[at..], *desc) else {
            // Not readable: keep it (the planner checks the row).
            return true;
        };
        let mut k = rest[at..at + len].to_vec();
        if *desc {
            keyenc::complement(&mut k);
        }
        keys.push(k);
        at += len;
    }
    filters.iter().any(|f| {
        f.iter()
            .zip(&keys)
            .all(|(spans, k)| spans.as_ref().is_none_or(|s| in_spans(k, s)))
    })
}

/// The length of the one value key `b` starts with (complemented bytes
/// for a descending field); `None` when it doesn't parse.
fn key_len(b: &[u8], desc: bool) -> Option<usize> {
    let mut c = KeyCursor { b, desc, i: 0 };
    c.key()?;
    Some(c.i)
}

/// A reader of `keyenc` keys (see sprig-doc's `keyenc`).
struct KeyCursor<'a> {
    b: &'a [u8],
    desc: bool,
    i: usize,
}

impl KeyCursor<'_> {
    fn peek(&self) -> Option<u8> {
        let x = *self.b.get(self.i)?;
        Some(if self.desc { !x } else { x })
    }

    fn byte(&mut self) -> Option<u8> {
        let x = self.peek()?;
        self.i += 1;
        Some(x)
    }

    fn skip(&mut self, n: usize) -> Option<()> {
        let to = self.i.checked_add(n)?;
        (to <= self.b.len()).then(|| self.i = to)
    }

    /// An escaped string and its `00 00` end.
    fn text(&mut self) -> Option<()> {
        loop {
            if self.byte()? == 0 {
                match self.byte()? {
                    0 => return Some(()),
                    0xFF => {}
                    _ => return None,
                }
            }
        }
    }

    fn key(&mut self) -> Option<()> {
        match self.byte()? {
            class::MIN_KEY | class::MAX_KEY | class::NULL | class::UNDEFINED => Some(()),
            class::NUMBER => match self.byte()? {
                0 | 1 | 3 | 5 => Some(()),
                t @ (2 | 4) => {
                    self.skip(2)?;
                    loop {
                        let mut x = self.byte()?;
                        if t == 2 {
                            x = !x;
                        }
                        if x >> 4 == 0 || x.trailing_zeros() >= 4 {
                            return Some(());
                        }
                    }
                }
                _ => None,
            },
            class::STRING | class::DB_POINTER | class::JAVASCRIPT => self.text(),
            class::OBJECT => loop {
                if self.byte()? == 0 {
                    return Some(());
                }
                self.text()?;
                self.key()?;
            },
            class::ARRAY => loop {
                if self.peek()? == 0 {
                    self.i += 1;
                    return Some(());
                }
                self.key()?;
            },
            class::BINARY => {
                let mut n = [0u8; 4];
                for x in &mut n {
                    *x = self.byte()?;
                }
                self.skip(1 + usize::try_from(u32::from_be_bytes(n)).ok()?)
            }
            class::OBJECT_ID => self.skip(12),
            class::BOOL => self.skip(1),
            class::DATE | class::TIMESTAMP => self.skip(8),
            class::REGEX => {
                self.text()?;
                self.text()
            }
            class::JAVASCRIPT_SCOPE => {
                self.text()?;
                self.key()
            }
            _ => None,
        }
    }
}

/// The documents a field index's ranges name, each once.
fn path_scan(
    inner: &Inner,
    b: &Bound,
    sp: &DocSpace,
    p: &collection::PathIndex,
    ranges: &[KeyRange],
    counters: &Counters,
) -> Result<VecDeque<Row>, SqlError> {
    let multikey = is_multikey(inner, sp, p);
    let plan = path_plan(sp, p, ranges, multikey);
    let base_len = sp.index(p.id, p.unique).len();
    let mut ids: Vec<Vec<u8>> = Vec::new();
    for (lo, hi) in plan.scans {
        counters.add_seek();
        let mut from = lo;
        loop {
            inner.check_time()?;
            let batch = inner
                .with(|tx| tx.scan(&from, &hi, false, SCAN_BATCH))?
                .unwrap_or_default();
            let full = batch.len() == SCAN_BATCH;
            for (k, id) in &batch {
                counters.add_entry();
                if entry_passes(p, k.get(base_len..).unwrap_or_default(), &plan.filters) {
                    ids.push(id.to_vec());
                }
            }
            match batch.last() {
                Some((k, _)) if full => from = crate::engine::keys::prefix_end(k),
                _ => break,
            }
        }
    }
    ids.sort();
    ids.dedup();
    let mut out = VecDeque::new();
    for id in ids {
        let key = sp.doc(&id);
        let lock = b.lock;
        let got = inner.with(|tx| match lock {
            Some((mode, wait)) => Ok(tx
                .lock_read_blocking(&Bytes::from(key.clone()), mode, wait)?
                .flatten()),
            None => tx.get(&key),
        })?;
        if let Some(Some(v)) = got {
            let mut r = id_and_rest(inner, b, &v)?;
            b.mask(&mut r);
            counters.add_row();
            out.push_back(r);
        }
    }
    Ok(out)
}

/// The row of a stored document, as the statement may read it.
fn doc_row(inner: &Inner, b: &Bound, value: &[u8]) -> Result<Row, SqlError> {
    let mut r = collection::row(value, &b.read).map_err(|e| {
        inner.fail(sprig_common::SprigError::internal(format!(
            "engine: MongoDB collection: {e}"
        )))
    })?;
    b.mask(&mut r);
    Ok(r)
}

/// A cursor over `key`'s `ranges` of the collection.
pub(super) fn scan(
    inner: &Arc<Inner>,
    at: usize,
    key: KeyId,
    ranges: &[KeyRange],
    reverse: bool,
    counters: Arc<Counters>,
) -> Result<Box<dyn RowCursor>, SqlError> {
    let b = &inner.tables[at];
    let Some(c) = b.coll.as_ref() else {
        return Err(internal("not a collection"));
    };
    let Some(sp) = space(inner, c)? else {
        return Ok(Box::new(Rows(VecDeque::new())));
    };
    if let Some(p) = path_of(c, key) {
        let rows = path_scan(inner, b, &sp, p, ranges, &counters)?;
        return Ok(Box::new(Rows(rows)));
    }
    if key == KeyId::Primary {
        let lo = sp.docs();
        let hi = doclayout::after_prefix(&lo);
        counters.add_seek();
        return Ok(Box::new(Docs {
            inner: Arc::clone(inner),
            table: at,
            lo,
            hi,
            reverse,
            buf: VecDeque::new(),
            more: true,
            batch: 8,
            counters,
            pulled: 0,
        }));
    }
    // The `_id` key: each range's rows in `_id` order, the ranges in the
    // order given (reversed already for a reverse scan).
    let mut out: VecDeque<Row> = VecDeque::new();
    let mut whole: Option<Vec<Row>> = None;
    for r in ranges {
        inner.check_time()?;
        let mut rows = if let Some(text) = point_text(r) {
            by_id(inner, b, &sp, &text, &counters)?
        } else {
            if whole.is_none() {
                whole = Some(all_rows(inner, b, &sp, &counters)?);
            }
            whole
                .as_ref()
                .map(|w| {
                    w.iter()
                        .filter(|x| in_range(row_id(x), r))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        };
        rows.sort_by(|x, y| row_id(x).cmp(row_id(y)));
        if reverse {
            rows.reverse();
        }
        for x in &mut rows {
            b.mask(x);
        }
        out.extend(rows);
    }
    for _ in &out {
        counters.add_row();
    }
    Ok(Box::new(Rows(out)))
}

/// The text of a one-value range of the `_id` key.
fn point_text(r: &KeyRange) -> Option<Vec<u8>> {
    if !r.is_point(1) {
        return None;
    }
    match &r.start {
        RangeBound::Included(v) => match v.first() {
            Some(Datum::Str(s) | Datum::Bytes(s)) => Some(s.to_vec()),
            _ => None,
        },
        _ => None,
    }
}

/// The bound's text, when it is one.
fn bound_text(v: &[Datum]) -> Option<&[u8]> {
    match v.first() {
        Some(Datum::Str(s) | Datum::Bytes(s)) => Some(s),
        _ => None,
    }
}

/// Whether `id` lies in `r` (bytes, as the NO PAD binary collation
/// orders them).
fn in_range(id: &[u8], r: &KeyRange) -> bool {
    let lo = match &r.start {
        RangeBound::Unbounded => true,
        RangeBound::Included(v) => bound_text(v).is_some_and(|t| id >= t),
        RangeBound::Excluded(v) => bound_text(v).is_some_and(|t| id > t),
    };
    let hi = match &r.end {
        RangeBound::Unbounded => true,
        RangeBound::Included(v) => bound_text(v).is_some_and(|t| id <= t),
        RangeBound::Excluded(v) => bound_text(v).is_some_and(|t| id < t),
    };
    lo && hi
}

/// Every document of the collection, as rows with their `_id` (the whole
/// row when the statement reads more).
fn all_rows(
    inner: &Inner,
    b: &Bound,
    sp: &DocSpace,
    counters: &Counters,
) -> Result<Vec<Row>, SqlError> {
    let lo = sp.docs();
    let hi = doclayout::after_prefix(&lo);
    read_range(inner, b, lo, &hi, counters, |_| true)
}

/// The documents of `[lo, hi)` whose row `keep` accepts.
fn read_range(
    inner: &Inner,
    b: &Bound,
    mut lo: Vec<u8>,
    hi: &[u8],
    counters: &Counters,
    keep: impl Fn(&Row) -> bool,
) -> Result<Vec<Row>, SqlError> {
    counters.add_seek();
    let mut out = Vec::new();
    loop {
        inner.check_time()?;
        let Some(batch) = read_batch(inner, b, &lo, hi, false, SCAN_BATCH)? else {
            return Ok(out);
        };
        let full = batch.len() == SCAN_BATCH;
        for (_, v) in &batch {
            let r = id_and_rest(inner, b, v)?;
            if keep(&r) {
                out.push(r);
            }
        }
        match batch.last() {
            Some((k, _)) if full => lo = crate::engine::keys::prefix_end(k),
            _ => return Ok(out),
        }
    }
}

/// A document's row with its `_id` computed even when the statement
/// doesn't read the column (the key's checks need it); masked otherwise.
fn id_and_rest(inner: &Inner, b: &Bound, value: &[u8]) -> Result<Row, SqlError> {
    let mut read = b.read.clone();
    if let Some(x) = read.get_mut(ID) {
        *x = true;
    }
    collection::row(value, &read).map_err(|e| {
        inner.fail(sprig_common::SprigError::internal(format!(
            "engine: MongoDB collection: {e}"
        )))
    })
}

/// The documents whose `_id` prints as `text`.
fn by_id(
    inner: &Inner,
    b: &Bound,
    sp: &DocSpace,
    text: &[u8],
    counters: &Counters,
) -> Result<Vec<Row>, SqlError> {
    let Ok(s) = std::str::from_utf8(text) else {
        return Ok(Vec::new());
    };
    let (keys, classes) = collection::id_candidates(s);
    let mut found: Vec<(Vec<u8>, Row)> = Vec::new();
    for k in keys {
        counters.add_seek();
        let key = sp.doc(&k);
        let lock = b.lock;
        let got = inner.with(|tx| match lock {
            // Locked even when missing: its place, so an insert of that
            // `_id` waits (REPEATABLE READ and SERIALIZABLE).
            Some((mode, wait)) => Ok(tx
                .lock_read_blocking(&Bytes::from(key.clone()), mode, wait)?
                .flatten()),
            None => tx.get(&key),
        })?;
        let Some(Some(v)) = got else {
            continue;
        };
        let r = id_and_rest(inner, b, &v)?;
        if row_id(&r) == text {
            found.push((key, r));
        }
    }
    let docs = sp.docs();
    for cl in classes {
        let mut lo = docs.clone();
        lo.push(cl);
        let mut hi = docs.clone();
        hi.push(cl + 1);
        let rows = read_range(inner, b, lo, &hi, counters, |r| row_id(r) == text)?;
        found.extend(rows.into_iter().map(|r| (Vec::new(), r)));
    }
    // A key found twice (two candidate values with one key) is one row.
    found.sort_by(|x, y| x.0.cmp(&y.0));
    found.dedup_by(|x, y| !x.0.is_empty() && x.0 == y.0);
    Ok(found.into_iter().map(|(_, r)| r).collect())
}

/// Rows already read.
struct Rows(VecDeque<Row>);

impl RowCursor for Rows {
    fn next(&mut self) -> Result<Option<Row>, SqlError> {
        Ok(self.0.pop_front())
    }
}

/// The documents of a collection in stored order, read in batches.
struct Docs {
    inner: Arc<Inner>,
    table: usize,
    lo: Vec<u8>,
    hi: Vec<u8>,
    reverse: bool,
    buf: VecDeque<(Bytes, Bytes)>,
    more: bool,
    batch: usize,
    counters: Arc<Counters>,
    pulled: u32,
}

impl RowCursor for Docs {
    fn next(&mut self) -> Result<Option<Row>, SqlError> {
        loop {
            self.pulled = self.pulled.wrapping_add(1);
            if self.pulled % 64 == 1 {
                self.inner.check_time()?;
            }
            if let Some((_, v)) = self.buf.pop_front() {
                let b = &self.inner.tables[self.table];
                let r = doc_row(&self.inner, b, &v)?;
                self.counters.add_row();
                return Ok(Some(r));
            }
            if !self.more || self.lo >= self.hi {
                return Ok(None);
            }
            let want = self.batch;
            let b = &self.inner.tables[self.table];
            let Some(batch) = read_batch(&self.inner, b, &self.lo, &self.hi, self.reverse, want)?
            else {
                return Ok(None);
            };
            self.more = batch.len() == want;
            self.batch = (self.batch * 4).min(SCAN_BATCH);
            if let Some((k, _)) = batch.last() {
                if self.reverse {
                    self.hi = k.to_vec();
                } else {
                    self.lo = crate::engine::keys::prefix_end(k);
                }
            }
            self.buf.extend(batch);
        }
    }
}

#[cfg(test)]
mod path_tests {
    use bson::{Bson, doc};

    use super::*;

    fn values() -> Vec<Bson> {
        vec![
            Bson::MinKey,
            Bson::Null,
            Bson::Int32(7),
            Bson::Int64(-12_345),
            Bson::Double(0.1),
            Bson::Double(-2.5e-7),
            Bson::Double(f64::INFINITY),
            Bson::Decimal128("1.00".parse().unwrap()),
            Bson::String(String::new()),
            Bson::String("v1".into()),
            Bson::String("v1 ".into()),
            Bson::String("v1\u{1}".into()),
            Bson::String("V1".into()),
            Bson::String("v10".into()),
            Bson::String("a\0b".into()),
            Bson::String("7".into()),
            Bson::String("true".into()),
            Bson::Document(doc! {"x": 1, "y": ["a", 2]}),
            Bson::Array(vec![Bson::Int32(1), Bson::String("z".into())]),
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![0, 1, 2],
            }),
            Bson::ObjectId(bson::oid::ObjectId::parse_str("650000000000000000000001").unwrap()),
            Bson::Boolean(true),
            Bson::DateTime(bson::DateTime::from_millis(1_700_000_000_000)),
            Bson::Timestamp(bson::Timestamp {
                time: 5,
                increment: 6,
            }),
            Bson::RegularExpression(bson::Regex {
                pattern: "a.*".into(),
                options: "i".into(),
            }),
            Bson::JavaScriptCode("f()".into()),
            Bson::MaxKey,
        ]
    }

    #[test]
    fn entries_split_into_their_fields_keys_both_ways() {
        let vals = values();
        for (i, a) in vals.iter().enumerate() {
            let b = &vals[(i * 7 + 3) % vals.len()];
            for (da, db) in [(false, false), (true, false), (false, true), (true, true)] {
                let mut ka = keyenc::key(a);
                let mut kb = keyenc::key(b);
                if da {
                    keyenc::complement(&mut ka);
                }
                if db {
                    keyenc::complement(&mut kb);
                }
                let mut entry = ka.clone();
                entry.extend(&kb);
                entry.extend(keyenc::key(&Bson::Int32(9)));
                assert_eq!(key_len(&entry, da), Some(ka.len()), "{a:?}");
                assert_eq!(key_len(&entry[ka.len()..], db), Some(kb.len()), "{b:?}");
            }
        }
    }

    /// PAD SPACE `=` / `<=` of two texts.
    fn pad_cmp(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
        let n = a.len().max(b.len());
        let pad = |s: &[u8]| {
            let mut v = s.to_vec();
            v.resize(n, b' ');
            v
        };
        pad(a).cmp(&pad(b))
    }

    #[test]
    fn string_spans_hold_every_value_whose_text_compares_so() {
        let vals = values();
        let texts: Vec<Option<String>> = vals.iter().map(collection::id_text).collect();
        let consts = ["v1", "v1  ", "V1", "", "7", "true", "v1\u{1}", "a", "zz"];
        for lo in consts {
            for hi in consts {
                let spans = text_spans(Some(&Datum::str(lo)), Some(&Datum::str(hi))).unwrap();
                for (v, t) in vals.iter().zip(&texts) {
                    let Some(t) = t else { continue };
                    let inside = pad_cmp(t.as_bytes(), lo.as_bytes()).is_ge()
                        && pad_cmp(t.as_bytes(), hi.as_bytes()).is_le();
                    if inside {
                        let k = keyenc::key(v);
                        assert!(in_spans(&k, &spans), "{v:?} in ['{lo}', '{hi}']");
                        // And as a descending field's bytes.
                        let mut c = k.clone();
                        keyenc::complement(&mut c);
                        let stored: Vec<Span> = spans.iter().map(complemented).collect();
                        assert!(in_spans(&c, &stored), "{v:?} desc in ['{lo}', '{hi}']");
                    }
                }
            }
        }
        // An equality reads neither longer strings nor other cases.
        let spans = text_spans(Some(&Datum::str("v1")), Some(&Datum::str("v1"))).unwrap();
        for out in ["v10", "V1", "v2"] {
            assert!(
                !in_spans(&keyenc::key(&Bson::String(out.into())), &spans),
                "{out}"
            );
        }
        assert!(!in_spans(&keyenc::key(&Bson::Int32(1)), &spans));
    }

    #[test]
    fn number_spans_hold_their_numbers_both_ways() {
        let spans = number_spans(Some(&Datum::Int(-3)), Some(&Datum::Double(0.1))).unwrap();
        for v in [
            Bson::Int32(-3),
            Bson::Double(0.1),
            Bson::Decimal128("0.1".parse().unwrap()),
            Bson::Int64(0),
        ] {
            let k = keyenc::key(&v);
            assert!(in_spans(&k, &spans), "{v:?}");
            let mut c = k.clone();
            keyenc::complement(&mut c);
            let stored: Vec<Span> = spans.iter().map(complemented).collect();
            assert!(in_spans(&c, &stored), "{v:?} desc");
        }
        let stored: Vec<Span> = spans.iter().map(complemented).collect();
        for v in [Bson::Int32(-4), Bson::Int32(1)] {
            assert!(!in_spans(&keyenc::key(&v), &spans), "{v:?}");
            // Nor as a descending field's bytes.
            let mut c = keyenc::key(&v);
            keyenc::complement(&mut c);
            assert!(!in_spans(&c, &stored), "{v:?} desc");
        }
        // Strings stay in (SQL reads `'5'` as a number).
        assert!(in_spans(&keyenc::key(&Bson::String("5".into())), &spans));
    }

    #[test]
    fn ranges_bound_the_parts_up_to_the_first_that_isnt_one_value() {
        let r = KeyRange {
            start: RangeBound::Excluded(vec![Datum::Int(2), Datum::Int(3)]),
            end: RangeBound::Included(vec![Datum::Int(2)]),
        };
        let b = part_bounds(&r, 3);
        assert_eq!(b[0], Some((Some(&Datum::Int(2)), Some(&Datum::Int(2)))));
        assert_eq!(b[1], Some((Some(&Datum::Int(3)), None)));
        assert_eq!(b[2], None);
        let r = KeyRange {
            start: RangeBound::Included(vec![Datum::Int(1)]),
            end: RangeBound::Included(vec![Datum::Int(4), Datum::Int(0)]),
        };
        let b = part_bounds(&r, 2);
        assert_eq!(b[0], Some((Some(&Datum::Int(1)), Some(&Datum::Int(4)))));
        assert_eq!(b[1], None);
    }
}
